"""
WCM Insert Class
Inserts WCM daily extract to DAE SQL Server
Called by Flask REST API implemented in api_controller.py
"""

import os
import glob
import re
import time
import logging
import datetime

import numpy as np
import pandas as pd
import paramiko
from sqlalchemy import create_engine


class WCMInsert:
    def __init__(self, batch_id, params):
        self.batch_id = batch_id
        self.params = params
        logging.getLogger().setLevel(logging.INFO)
        self.error_status = False

        # Keep these as attributes so they are easy to mock in unit tests later
        self.sftp_host = "ctmsftpp.ntrs.com"
        self.sftp_user = "SFTP-DAE-P"
        self.sftp_pass = "YOUR_PASSWORD_HERE"   # replace for local testing only
        self.remote_dir = "/DAE/WCM"
        self.table_name = "##wcm"

    # -----------------------------
    # DB helper
    # -----------------------------
    def _get_engine(self):
        return create_engine(
            'mssql+pyodbc:///?odbc_connect=%s' % self.params,
            fast_executemany=True
        )

    # -----------------------------
    # Batch logging
    # -----------------------------
    def batch_log_success(self):
        engine = self._get_engine()

        exec_string = """
        DECLARE @curDate datetime2(7)
        SET @curDate = CURRENT_TIMESTAMP

        UPDATE [daedbo].[dae_fabi_batch_log]
        SET s_batch_end_date = @curDate
        WHERE i_batch_id = ?

        UPDATE [daedbo].[dae_fabi_batch_log]
        SET t_batch_status = 'SUCCESS'
        WHERE i_batch_id = ?
        """

        connection = None
        try:
            connection = engine.raw_connection()
            cursor = connection.cursor()
            cursor.execute(exec_string, (str(self.batch_id), str(self.batch_id)))
            cursor.commit()
        except Exception:
            logging.exception('Exception on batch log success update')
        finally:
            if connection:
                connection.close()

    def batch_log_error(self, error_summary):
        engine = self._get_engine()
        self.error_status = True

        exec_string = """
        DECLARE @curDate datetime2(7)
        SET @curDate = CURRENT_TIMESTAMP

        UPDATE [daedbo].[dae_fabi_batch_log]
        SET s_batch_end_date = @curDate
        WHERE i_batch_id = ?

        UPDATE [daedbo].[dae_fabi_batch_log]
        SET t_batch_status = 'ERROR'
        WHERE i_batch_id = ?

        UPDATE [daedbo].[dae_fabi_batch_log]
        SET t_batch_error_msg = ?
        WHERE i_batch_id = ?
        """

        connection = None
        try:
            connection = engine.raw_connection()
            cursor = connection.cursor()
            cursor.execute(
                exec_string,
                (str(self.batch_id), str(self.batch_id), error_summary, str(self.batch_id))
            )
            cursor.commit()
        except Exception:
            logging.exception('Exception on batch log error update')
        finally:
            if connection:
                connection.close()

    # -----------------------------
    # Local file cleanup
    # -----------------------------
    def delete_files(self):
        files = []
        try:
            files_path = os.path.join(os.getcwd(), 'WCM*')
            files = sorted(glob.iglob(files_path), key=os.path.getctime, reverse=True)
        except Exception:
            logging.exception('Exception on pulling WCM files for deletion')
            return

        try:
            for file_path in files:
                os.remove(file_path)
            logging.info('Successfully deleted WCM files')
        except Exception:
            logging.exception('Exception on deleting WCM files')

    # -----------------------------
    # SFTP helpers
    # -----------------------------
    def _connect_sftp(self):
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(
            self.sftp_host,
            port=22,
            username=self.sftp_user,
            password=self.sftp_pass,
            timeout=30,
            banner_timeout=30,
            auth_timeout=30,
            look_for_keys=False,
            allow_agent=False,
        )

        transport = ssh.get_transport()
        if transport:
            transport.set_keepalive(10)

        sftp = ssh.open_sftp()
        sftp.chdir(self.remote_dir)
        return ssh, sftp

    def _extract_file_date(self, filename, date_pattern):
        match = date_pattern.search(filename)
        if not match:
            return None

        try:
            return datetime.datetime.strptime(match.group(1), '%d-%m-%Y')
        except Exception:
            return None

    def _get_candidate_files(self, sftp):
        """
        Returns list of tuples:
        [(file_dt, filename), ...]
        sorted newest first
        """
        date_pattern = re.compile(r'_(\d{2}-\d{2}-\d{4})\b')
        current_year = str(datetime.datetime.today().year)
        candidates = []

        for attr in sftp.listdir_attr():
            filename = attr.filename

            if ('WCM' not in filename) or (current_year not in filename):
                continue

            file_dt = self._extract_file_date(filename, date_pattern)
            if file_dt is None:
                continue

            candidates.append((file_dt, filename))

        candidates.sort(key=lambda x: x[0], reverse=True)
        return candidates

    def _download_latest_files(self, sftp, limit=3):
        """
        Downloads latest files based on filename date.
        Returns downloaded local file paths sorted newest first.
        """
        candidates = self._get_candidate_files(sftp)

        if not candidates:
            logging.info('No WCM files found in SFTP location')
            return []

        latest_files = candidates[:limit]
        downloaded_local_files = []

        for _, fname in latest_files:
            sftp.get(fname, fname)
            downloaded_local_files.append(fname)

        # rebuild local path list sorted by embedded filename date
        date_pattern = re.compile(r'_(\d{2}-\d{2}-\d{4})\b')
        local_with_dates = []

        for fname in downloaded_local_files:
            file_dt = self._extract_file_date(fname, date_pattern)
            if file_dt is not None:
                local_with_dates.append((file_dt, os.path.join(os.getcwd(), fname)))

        local_with_dates.sort(key=lambda x: x[0], reverse=True)
        return [path for _, path in local_with_dates]

    # -----------------------------
    # File parsing / cleaning
    # -----------------------------
    def _read_single_file(self, file_path):
        """
        Reads one WCM file and returns cleaned dataframe for that file.
        Returns empty dataframe if file has no usable rows.
        """
        temp_file = pd.read_html(file_path)[0]

        if temp_file.empty:
            return pd.DataFrame()

        # Existing behavior from your current script
        if temp_file.iloc[0, 0] == 'no rows selected':
            return pd.DataFrame()

        new_header = temp_file.iloc[0]
        temp_file = temp_file[1:]
        temp_file.columns = new_header

        # existing logic drops last row
        if len(temp_file) > 0:
            temp_file = temp_file[0:len(temp_file) - 1]

        return temp_file

    def _clean_wcm_dataframe(self, wcm_file):
        """
        Keep your existing cleaning logic.
        Only small safety additions added.
        """
        if wcm_file is None or wcm_file.empty:
            return pd.DataFrame()

        # IMPORTANT:
        # Keep your exact existing column list here from the current script.
        columns_to_clean = [
            'Profile',
            'Profile Name',
            'Client ID',
            'Profile Protection',
            'Settlement Date',
            'Create Date',
            'Approver ID1',
            'Approver ID2',
            'Approval Date1',
            'Approval Date2',
            'PayeeId is setup at Northern'
        ]

        existing_columns = [col for col in columns_to_clean if col in wcm_file.columns]

        if existing_columns:
            wcm_file[existing_columns] = wcm_file[existing_columns].replace(np.nan, '')
            wcm_file[existing_columns] = wcm_file[existing_columns].astype(str)

        return wcm_file

    def get_data(self):
        """
        Downloads WCM files from SFTP location.
        Creates df with last 3 days if on Monday else just use today's/latest file.
        """
        ssh = None
        sftp = None

        try:
            logging.info('Started WCM download data process')

            ssh, sftp = self._connect_sftp()
            files = self._download_latest_files(sftp, limit=3)

            logging.info('Completed WCM download data process')

        except Exception as e:
            self.batch_log_error(str(e))
            logging.exception('Exception occurred on WCM data download process')
            return None

        finally:
            try:
                if sftp:
                    sftp.close()
            except Exception:
                pass

            try:
                if ssh:
                    ssh.close()
            except Exception:
                pass

        if self.error_status:
            return None

        try:
            if not files:
                logging.info('No WCM files available to process')
                return pd.DataFrame()

            wcm_file = pd.DataFrame()
            weekday = datetime.datetime.today().weekday()

            # Monday -> last 3 files, else latest 1 file
            if weekday == 0:
                selected_files = files[0:3]
                logging.info(
                    'Monday process for WCM'
                )
                logging.info(
                    'WCM files selected for processing (newest->oldest): %s',
                    ', '.join([os.path.basename(x) for x in selected_files])
                )
            else:
                selected_files = files[0:1]
                logging.info(
                    'WCM file selected for processing: %s',
                    os.path.basename(selected_files[0])
                )

            for file_path in selected_files:
                temp_df = self._read_single_file(file_path)
                if not temp_df.empty:
                    wcm_file = pd.concat([wcm_file, temp_df], ignore_index=True)

            wcm_file = self._clean_wcm_dataframe(wcm_file)

            if wcm_file.empty:
                logging.info('WCM file is empty after reading/cleaning. Skipping insert.')
            else:
                logging.info('Pulled and cleaned latest WCM files')

            return wcm_file

        except Exception as e:
            self.batch_log_error(str(e))
            logging.exception('Exception on cleaning WCM file')
            return None

    # -----------------------------
    # Insert
    # -----------------------------
    def insert_data(self, wcm_file):
        """
        Inserts data only when dataframe has rows.
        Empty dataframe -> skip DB insert and do not treat as error.
        """
        try:
            # New safety check requested by you
            if wcm_file is None:
                logging.info('No WCM dataframe returned. Skipping insert process.')
                return

            if not isinstance(wcm_file, pd.DataFrame):
                logging.info('Invalid WCM data object. Skipping insert process.')
                return

            if wcm_file.empty:
                logging.info('WCM dataframe is empty. Skipping DB insert process.')
                return

            logging.info('Started WCM insert process')

            engine = self._get_engine()

            wcm_file.to_sql(self.table_name, engine, if_exists='replace', chunksize=None)

            connection = None
            try:
                connection = engine.raw_connection()
                cursor = connection.cursor()
                cursor.execute("CALL [daeproc].[dae_custbi_insert_wcm_trans]")
                cursor.execute(
                    "IF OBJECT_ID('tempdb..##wcm') IS NOT NULL DROP TABLE ##wcm"
                )
                cursor.commit()
            finally:
                if connection:
                    connection.close()

            logging.info('Inserted WCM data successfully')

        except Exception as e:
            self.batch_log_error(str(e))
            logging.exception('Exception occurred on WCM insert process')

    # -----------------------------
    # Main flow
    # -----------------------------
    def main(self):
        self.delete_files()

        wcm_data = self.get_data()

        if self.error_status is False:
            self.insert_data(wcm_data)

        if self.error_status is False:
            self.batch_log_success()

        self.delete_files()
        return
