from pandas.tseries.offsets import BDay
from datetime import datetime
import os
import pandas as pd
import base64
import time
import pytz
import pandas as pd
import requests
import re
import json
from functools import partial, wraps
from copy import deepcopy
import xml.etree.ElementTree as ET
from io import StringIO, BytesIO
import hashlib
import math
import uuid
import traceback
from googleapiclient.http import MediaIoBaseUpload

from src.utils.connectors.drive import GoogleDrive
from src.utils.connectors.flex_query_api import getFlexQuery
from src.utils.connectors.ibkr_trading_api import IBKRTradingAPI
from src.utils.exception import ServiceError, handle_exception
from src.components.tools.public.reporting import get_bond_report
from src.utils.logger import logger
from src.utils.lazy_client import LazyClient
from src.utils.ibkr_compliance import build_compliance_report
from src.utils.dependency_recovery import capture_recoveries, execute_drive_publication
from src.utils.error_diagnostics import safe_upstream_details


class MarketExtractionFailure(RuntimeError):
    pass


class ClientsTaskExtractionFailure(RuntimeError):
    pass


class ClientsDetailsExtractionFailure(RuntimeError):
    pass


class TaskSnapshotUnavailable(ValueError):
    pass


class MarketSnapshotUnavailable(ValueError):
    pass

logger.announcement('Initializing Reporting Service', type='info')
Drive = LazyClient(GoogleDrive)
ibkr_trading_api = LazyClient(IBKRTradingAPI)


def _with_ibkr_market_data_session(func, *, credential=None):
    """Wrap one market-data extract in the complete IBKR session lifecycle."""
    @wraps(func)
    def wrapped(*args, **kwargs):
        session_options = {'credential': credential} if credential is not None else {}
        with ibkr_trading_api.market_data_session(**session_options):
            try:
                return func(*args, **kwargs)
            finally:
                config = args[0] if args else kwargs.get('config')
                context = getattr(ibkr_trading_api, '_market_data_context', None)
                if isinstance(config, dict) and isinstance(context, dict) and context.get('recoveries'):
                    config['_session_recoveries'] = deepcopy(context['recoveries'])
                if isinstance(config, dict) and isinstance(context, dict) and context.get('failures'):
                    config['_session_failures'] = deepcopy(context['failures'])
    return wrapped

batch_folder_id = os.getenv('ETL_BATCH_FOLDER_ID', '1N3LwrG7IossvCrrrFufWMb26VOcRxhi8')
resources_folder_id = '18Gtm0jl1HRfb1B_3iGidp9uPvM5ZYhOF'

# Get the current time in CST
cst = pytz.timezone('America/Costa_Rica')
cst_time = datetime.now(cst)
today_date = cst_time.strftime('%Y%m%d%H%M')
yesterday_date = (cst_time - BDay(1)).strftime('%Y%m%d')
first_date = cst_time.replace(day=1).strftime('%Y%m%d')

logger.announcement('Initialized Reporting Service', type='success')

ratings = {
    # S&P Ratings
    "AAA": {"Short-term": "A-1+", "NAIC": 1, "Class1": "Prime", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 1, "S&P Equivalent": "AAA", "Source": "S&P"},
    "AA+": {"Short-term": "A-1+", "NAIC": 1, "Class1": "High grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 2, "S&P Equivalent": "AA+", "Source": "S&P"},
    "AA": {"Short-term": "A-1+", "NAIC": 1, "Class1": "High grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 3, "S&P Equivalent": "AA", "Source": "S&P"},
    "AA-": {"Short-term": "A-1+", "NAIC": 1, "Class1": "High grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 4, "S&P Equivalent": "AA-", "Source": "S&P"},
    "A+": {"Short-term": "A-1", "NAIC": 1, "Class1": "Upper medium grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 5, "S&P Equivalent": "A+", "Source": "S&P"},
    "A": {"Short-term": "A-1", "NAIC": 1, "Class1": "Upper medium grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 6, "S&P Equivalent": "A", "Source": "S&P"},
    "A-": {"Short-term": "A-2", "NAIC": 1, "Class1": "Upper medium grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 7, "S&P Equivalent": "A-", "Source": "S&P"},
    "BBB+": {"Short-term": "A-2", "NAIC": 2, "Class1": "Lower medium grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 8, "S&P Equivalent": "BBB+", "Source": "S&P"},
    "BBB": {"Short-term": "A-3", "NAIC": 2, "Class1": "Lower medium grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 9, "S&P Equivalent": "BBB", "Source": "S&P"},
    "BBB-": {"Short-term": "B", "NAIC": 3, "Class1": "Lower medium grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 10, "S&P Equivalent": "BBB-", "Source": "S&P"},
    "BB+": {"Short-term": "B", "NAIC": 3, "Class1": "Non-investment grade", "Class2": "Non-investment grade", "Class3": "Non-investment grade", "Level": 11, "S&P Equivalent": "BB+", "Source": "S&P"},
    "BB": {"Short-term": "B", "NAIC": 3, "Class1": "Speculative", "Class2": "AKA high-yield bonds", "Class3": "Non-investment grade", "Level": 12, "S&P Equivalent": "BB", "Source": "S&P"},
    "BB-": {"Short-term": "B", "NAIC": 3, "Class1": "Speculative", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 13, "S&P Equivalent": "BB-", "Source": "S&P"},
    "B+": {"Short-term": "B", "NAIC": 4, "Class1": "Highly speculative", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 14, "S&P Equivalent": "B+", "Source": "S&P"},
    "B": {"Short-term": "B", "NAIC": 4, "Class1": "Highly speculative", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 15, "S&P Equivalent": "B", "Source": "S&P"},
    "B-": {"Short-term": "B", "NAIC": 4, "Class1": "Highly speculative", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 16, "S&P Equivalent": "B-", "Source": "S&P"},
    "CCC+": {"Short-term": "C", "NAIC": 5, "Class1": "Substantial risks", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 17, "S&P Equivalent": "CCC+", "Source": "S&P"},
    "CCC": {"Short-term": "C", "NAIC": 5, "Class1": "Extremely speculative", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 18, "S&P Equivalent": "CCC", "Source": "S&P"},
    "CCC-": {"Short-term": "C", "NAIC": 5, "Class1": "Default imminent with little prospect for recovery", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 19, "S&P Equivalent": "CCC-", "Source": "S&P"},
    "CC": {"Short-term": "C", "NAIC": 6, "Class1": "Default imminent with little prospect for recovery", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 20, "S&P Equivalent": "CC", "Source": "S&P"},
    "C": {"Short-term": "C", "NAIC": 6, "Class1": "In default", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 21, "S&P Equivalent": "C", "Source": "S&P"},
    "D": {"Short-term": "/", "NAIC": 6, "Class1": "In default", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 22, "S&P Equivalent": "D", "Source": "S&P"},

    # Moody's Ratings
    "Aaa": {"Short-term": "P-1", "NAIC": 1, "Class1": "Prime", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 1, "S&P Equivalent": "AAA", "Source": "Moody's"},
    "Aa1": {"Short-term": "P-1", "NAIC": 1, "Class1": "High grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 2, "S&P Equivalent": "AA+", "Source": "Moody's"},
    "Aa2": {"Short-term": "P-1", "NAIC": 1, "Class1": "High grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 3, "S&P Equivalent": "AA", "Source": "Moody's"},
    "Aa3": {"Short-term": "P-1", "NAIC": 1, "Class1": "High grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 4, "S&P Equivalent": "AA-", "Source": "Moody's"},
    "A1": {"Short-term": "P-1", "NAIC": 1, "Class1": "Upper medium grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 5, "S&P Equivalent": "A+", "Source": "Moody's"},
    "A2": {"Short-term": "P-1", "NAIC": 1, "Class1": "Upper medium grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 6, "S&P Equivalent": "A", "Source": "Moody's"},
    "A3": {"Short-term": "P-2", "NAIC": 1, "Class1": "Upper medium grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 7, "S&P Equivalent": "A-", "Source": "Moody's"},
    "Baa1": {"Short-term": "P-2", "NAIC": 2, "Class1": "Lower medium grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 8, "S&P Equivalent": "BBB+", "Source": "Moody's"},
    "Baa2": {"Short-term": "P-3", "NAIC": 2, "Class1": "Lower medium grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 9, "S&P Equivalent": "BBB", "Source": "Moody's"},
    "Baa3": {"Short-term": "P-3", "NAIC": 3, "Class1": "Lower medium grade", "Class2": "Investment-grade", "Class3": "Investment grade", "Level": 10, "S&P Equivalent": "BBB-", "Source": "Moody's"},
    "Ba1": {"Short-term": "Not prime", "NAIC": 3, "Class1": "Non-investment grade", "Class2": "Non-investment grade", "Class3": "Non-investment grade", "Level": 11, "S&P Equivalent": "BB+", "Source": "Moody's"},
    "Ba2": {"Short-term": "Not prime", "NAIC": 3, "Class1": "Speculative", "Class2": "AKA high-yield bonds", "Class3": "Non-investment grade", "Level": 12, "S&P Equivalent": "BB", "Source": "Moody's"},
    "Ba3": {"Short-term": "Not prime", "NAIC": 4, "Class1": "Speculative", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 13, "S&P Equivalent": "BB-", "Source": "Moody's"},
    "B1": {"Short-term": "Not prime", "NAIC": 4, "Class1": "Highly speculative", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 14, "S&P Equivalent": "B+", "Source": "Moody's"},
    "B2": {"Short-term": "Not prime", "NAIC": 4, "Class1": "Highly speculative", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 15, "S&P Equivalent": "B", "Source": "Moody's"},
    "B3": {"Short-term": "Not prime", "NAIC": 4, "Class1": "Highly speculative", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 16, "S&P Equivalent": "B-", "Source": "Moody's"},
    "Caa1": {"Short-term": "Not prime", "NAIC": 5, "Class1": "Substantial risks", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 17, "S&P Equivalent": "CCC+", "Source": "Moody's"},
    "Caa2": {"Short-term": "Not prime", "NAIC": 5, "Class1": "Extremely speculative", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 18, "S&P Equivalent": "CCC", "Source": "Moody's"},
    "Caa3": {"Short-term": "Not prime", "NAIC": 5, "Class1": "Default imminent with little prospect for recovery", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 19, "S&P Equivalent": "CCC-", "Source": "Moody's"},
    "Ca": {"Short-term": "Not prime", "NAIC": 6, "Class1": "Default imminent with little prospect for recovery", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 20, "S&P Equivalent": "CC", "Source": "Moody's"},
    "C": {"Short-term": "Not prime", "NAIC": 6, "Class1": "In default", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 21, "S&P Equivalent": "C", "Source": "Moody's"},
    "D": {"Short-term": "Not prime", "NAIC": 6, "Class1": "In default", "Class2": "AKA junk bonds", "Class3": "Non-investment grade", "Level": 22, "S&P Equivalent": "D", "Source": "Moody's"},
}

"""
ETL PIPELINE
"""
@handle_exception
def run_pipeline(pipeline_name_or_config):
    etl_config = pipeline_name_or_config
    if isinstance(pipeline_name_or_config, str):
        etl_config = _get_etl_config_by_name(pipeline_name_or_config)
        if etl_config is None:
            raise ValueError(f"Pipeline '{pipeline_name_or_config}' not found.")
    else:
        # Callers may pass one of the module-level configs. Clone and refresh
        # it so date-stamped filenames are evaluated for this run.
        etl_config = _runtime_etl_config(etl_config)

    return _run_steps([
        {'name': 'extract', 'fn': lambda: extract_data(etl_config)},
        {'name': 'backup', 'fn': lambda: backup_data(etl_config)},
        {'name': 'transform', 'fn': lambda: transform_data(etl_config)},
    ])

"""
EXTRACT
"""
def extract_data(etl_config) -> dict:
    logger.announcement('Extracting information for reports.', type='info')

    steps = []
    task_exclusions = {}
    # Manual sources are placed in the batch folder before the ETL starts.
    # Their extraction status reflects that initial snapshot: present means
    # successful input, absent means skipped (not an extraction failure).
    initial_batch_files = set()
    initial_batch_names = []
    if any(file_config.get('extract_func') is None for file_config in etl_config.get('files', [])):
        try:
            initial_batch_names = [
                file.get('name')
                for file in (Drive.get_files_in_folder(batch_folder_id) or [])
                if file.get('name')
            ]
            initial_batch_files = set(initial_batch_names)
        except Exception as e:
            logger.error(f'Unable to inspect initial batch files: {e}')

    for file_config in etl_config.get('files', []):
        step_name = file_config.get('name', 'unknown')
        extract_func = file_config.get('extract_func')
        if extract_func is None:
            batch_name = file_config.get('batch_name')
            if step_name == 'compliance_tasks' and initial_batch_names.count(batch_name) > 1:
                file_config['_manual_input_error'] = 'Duplicate compliance_tasks.csv inputs; keep one complete export'
                steps.append({'name': step_name, 'status': 'failed', 'error': file_config['_manual_input_error']})
                continue
            present = batch_name in initial_batch_files if batch_name else any(
                file_name.startswith(f'{step_name}.') for file_name in initial_batch_files
            )
            steps.append({
                'name': step_name,
                'status': 'success' if present else 'skipped'
            })
            continue
        try:
            with capture_recoveries() as recoveries:
                if file_config.get('task_type') in ('pending', 'registration'):
                    result = extract_func(file_config, excluded_accounts=task_exclusions)
                else:
                    result = extract_func(file_config)
            if step_name == 'account_details' and isinstance(result, dict):
                task_exclusions = {
                    row['account_id']: row['reason'] for row in result.get('outcomes', [])
                    if row['status'] == 'skipped'
                    and row.get('reason') in ('account_delinked', 'dual_credential_denied')
                }
            # DataFrames are data, never boolean execution metadata.
            if isinstance(result, pd.DataFrame):
                outcome = {'status': 'success', 'row_count': len(result)}
                if 'historical_yields' in result.attrs:
                    outcome['historical_yields'] = result.attrs['historical_yields']
            elif isinstance(result, dict):
                outcome = dict(result)
                outcome.setdefault('status', 'success')
            elif result is None:
                outcome = {'status': 'success'}
            else:
                raise TypeError('Unsupported extractor result type')
            if file_config.get('pipeline') == 'market_data':
                source = file_config.get('_extracted_source')
                if not isinstance(source, dict) or not source.get('id'):
                    raise ValueError('Market extract did not record its uploaded source')
                outcome['source_file_id'] = source['id']
                outcome['source_file'] = source['name']
            steps.append(dict(outcome, name=step_name))
            if recoveries:
                steps[-1]['dependency_recoveries'] = recoveries
        except Exception as e:
            logger.error(f'Error during {step_name}: {e}')
            outcome = {'name': step_name, 'status': 'failed', 'error': str(e)}
            outcome.update(error_type=type(e).__name__, error_code=getattr(e, 'code', None),
                           diagnostics=safe_upstream_details(getattr(e, 'details', {})))
            if file_config.get('pipeline') == 'clients' and file_config.get('task_type'):
                outcome['task_extract_stage'] = file_config.get('_task_extract_stage')
                outcome['error_type'] = type(e).__name__
            if file_config.get('pipeline') == 'clients' and step_name == 'account_details':
                frames = traceback.extract_tb(e.__traceback__)
                locations = [f'{frame.filename.rsplit("/", 1)[-1]}:{frame.lineno}:{frame.name}'
                             for frame in frames[-8:]]
                logger.error(f'CLIENTS_ACCOUNT_DETAILS_FAILURE error_type={type(e).__name__} '
                             f'locations={locations}')
                # Report a bounded, recognizable exception without exposing the
                # provider exception message or interrupting the remaining stages.
                try:
                    raise ClientsDetailsExtractionFailure('Clients ETL account details extraction failed') from None
                except ClientsDetailsExtractionFailure:
                    logger.exception('Account details refresh failed; review the Clients ETL outcome')
            if file_config.get('pipeline') == 'market_data':
                frames = traceback.extract_tb(e.__traceback__)
                locations = [f'{frame.filename.rsplit("/", 1)[-1]}:{frame.lineno}:{frame.name}'
                             for frame in frames[-8:]]
                logger.error(f'MARKET_EXTRACT_FAILURE source={step_name} '
                             f'error_type={type(e).__name__} code={getattr(e, "code", None)} '
                             f'locations={locations}')
            failure_type = (MarketExtractionFailure if file_config.get('pipeline') == 'market_data'
                            else ClientsTaskExtractionFailure if file_config.get('task_type') else None)
            if failure_type:
                diagnostic = json.dumps(outcome['diagnostics'], sort_keys=True)
                try:
                    raise failure_type(
                        f"Extract {step_name} failed: type={outcome['error_type']} "
                        f"code={outcome['error_code']} upstream={diagnostic}"
                    ) from None
                except failure_type:
                    logger.exception(f"Final {file_config.get('pipeline')} extraction failure: {step_name}")
            if recoveries:
                outcome['dependency_recoveries'] = recoveries
            file_config['_extract_failure'] = deepcopy(outcome)
            steps.append(outcome)
        if file_config.get('_session_recoveries'):
            steps[-1]['session_recoveries'] = deepcopy(file_config['_session_recoveries'])
        if file_config.get('_session_failures'):
            steps[-1]['session_failures'] = deepcopy(file_config['_session_failures'])

    failed_steps = [step for step in steps if step.get('status') not in ('success', 'skipped')]
    overall_status = 'success' if not failed_steps else 'partial'

    logger.announcement('Information successfully extracted for reports.', type='success')
    return {
        'status': overall_status,
        'summary': {
            'total': len(steps),
            'successful': len([s for s in steps if s.get('status') == 'success']),
            'skipped': len([s for s in steps if s.get('status') == 'skipped']),
            'failed': len(failed_steps)
        },
        'steps': steps
    }

# Clients
def extract_flex_query(config):
    """
    Extract a single flex query.
    
    :return: JSON overview with flex query fetch/upload status
    """
    query_id = config['name']
    logger.announcement(f'Fetching Flex Query {query_id}.', type='info')
    max_attempts = 5
    retry_sleep_seconds = 5
    attempt = 1
    while attempt <= max_attempts:
        try:
            flex_query_data = getFlexQuery(query_id)
            break
        except Exception as e:
            if attempt == max_attempts:
                logger.error(f'Error fetching Flex Query for {query_id} after {max_attempts} attempts')
                raise
            logger.warning(
                f'Error fetching Flex Query for {query_id}. '
                f'Retrying in {retry_sleep_seconds}s ({attempt}/{max_attempts})'
            )
            time.sleep(retry_sleep_seconds)
            attempt += 1

    logger.announcement(f'Uploading Flex Query {query_id} to batch folder.', type='info')
    Drive.upload_file(
        file_name=config['backup_name'],
        mime_type='text/csv',
        file_data=(
            flex_query_data.to_dict(orient='records')
            if isinstance(flex_query_data, pd.DataFrame)
            else flex_query_data
        ),
        parent_folder_id=batch_folder_id
    )
    logger.announcement(f'Flex Query {query_id} uploaded.', type='success')
    time.sleep(2)

    return {'name': query_id, 'status': 'success'}

def extract_ofac_sdn_list(config=None):
    logger.announcement('Extracting OFAC SDN list.', type='info')
    sdn_url = 'https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/SDN.CSV'
    consolidated_url = 'https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/CONS_PRIM.CSV'

    sdn_data = requests.get(sdn_url).content
    consolidated_data = requests.get(consolidated_url).content
    csv_data = b'entity_number,name,type,program,title,call_sign,vessel_type,tonnage,gross_registered_tonnage,vessel_flag,vessel_owner,more_info\n' + sdn_data + consolidated_data

    df = pd.read_csv(StringIO(csv_data.decode('utf-8')), low_memory=False)
    df['name'] = df['name'].astype(str)

    # If the column 1 is Individual or individual, then change the name to be 
    for index, row in df.iterrows():
        if row['type'] == 'Individual' or row['type'] == 'individual':
            df.at[index, 'name'] = row['name'].split(',')[1] + ' ' + row['name'].split(',')[0]
    
    Drive.upload_file(file_name='ofac_sdn_list.csv', mime_type='text/csv', file_data=df.to_dict(orient='records'), parent_folder_id=batch_folder_id)
    logger.announcement('OFAC SDN list extracted and uploaded to batch folder.', type='success')

def extract_uk_sanctions_list(config=None):
    logger.announcement('Extracting UK sanctions list.', type='info')
    uk_sanctions_url = 'https://sanctionslist.fcdo.gov.uk/docs/UK-Sanctions-List.csv'

    uk_sanctions_data = requests.get(uk_sanctions_url)
    uk_sanctions_data.raise_for_status()
    raw_text = uk_sanctions_data.content.decode('utf-8-sig')
    lines = raw_text.splitlines()

    header_idx = None
    for i, line in enumerate(lines):
        if line.startswith('Last Updated,Unique ID,'):
            header_idx = i
            break

    if header_idx is None:
        logger.error('Could not find UK sanctions CSV header row.')
        raise Exception('Could not find UK sanctions CSV header row.')

    csv_text = '\n'.join(lines[header_idx:])
    df = pd.read_csv(
        StringIO(csv_text), dtype=str, keep_default_na=False, low_memory=False
    )
    df = df.fillna('')

    Drive.upload_file(
        file_name='uk_sanctions_list.csv',
        mime_type='text/csv',
        file_data=df.to_dict(orient='records'),
        parent_folder_id=batch_folder_id
    )
    logger.announcement('UK sanctions list extracted and uploaded to batch folder.', type='success')

def extract_un_sanctions_list(config=None):
    logger.announcement('Extracting UN sanctions list.', type='info')

    un_sanctions_response = requests.get('https://scsanctions.un.org/resources/xml/en/name/consolidated.xml?_gl=1*b6x5x9*_ga*MTM1Mzg4ODEzNS4xNzc3NjU0MjY4*_ga_TK9BQL5X7Z*czE3Nzc2NTQyNjgkbzEkZzEkdDE3Nzc2NTU1NzEkajYwJGwwJGgw')
    un_sanctions_response.raise_for_status()
    root = ET.fromstring(un_sanctions_response.content)

    def _clean_text(value):
        if value is None:
            return ''
        return str(value).strip()

    def _join_name_parts(element, parts):
        values = [_clean_text(element.findtext(part)) for part in parts]
        return ' '.join([value for value in values if value != ''])

    un_rows = []

    for individual in root.findall('./INDIVIDUALS/INDIVIDUAL'):
        primary_name = _join_name_parts(individual, ['FIRST_NAME', 'SECOND_NAME', 'THIRD_NAME', 'FOURTH_NAME'])
        if primary_name == '':
            primary_name = _clean_text(individual.findtext('NAME_ORIGINAL_SCRIPT'))

        aliases = []
        for alias in individual.findall('INDIVIDUAL_ALIAS'):
            alias_name = _clean_text(alias.findtext('ALIAS_NAME'))
            if alias_name != '':
                aliases.append(alias_name)

        un_rows.append({
            'name': primary_name,
            'entity_number': _clean_text(individual.findtext('REFERENCE_NUMBER')),
            'type': 'Individual',
            'program': _clean_text(individual.findtext('UN_LIST_TYPE')),
            'title': _clean_text(individual.findtext('DESIGNATION/VALUE')),
            'similarity': '',
            'call_sign': '',
            'vessel_type': '',
            'tonnage': '',
            'gross_registered_tonnage': '',
            'vessel_flag': '',
            'vessel_owner': '',
            'more_info': _clean_text(individual.findtext('COMMENTS1')),
            'aliases': '|'.join(aliases),
            'source': 'UN'
        })

    for entity in root.findall('./ENTITIES/ENTITY'):
        primary_name = _join_name_parts(entity, ['FIRST_NAME', 'SECOND_NAME', 'THIRD_NAME', 'FOURTH_NAME'])
        aliases = []
        for alias in entity.findall('ENTITY_ALIAS'):
            alias_name = _clean_text(alias.findtext('ALIAS_NAME'))
            if alias_name != '':
                aliases.append(alias_name)

        un_rows.append({
            'name': primary_name,
            'entity_number': _clean_text(entity.findtext('REFERENCE_NUMBER')),
            'type': 'Entity',
            'program': _clean_text(entity.findtext('UN_LIST_TYPE')),
            'title': '',
            'similarity': '',
            'call_sign': '',
            'vessel_type': '',
            'tonnage': '',
            'gross_registered_tonnage': '',
            'vessel_flag': '',
            'vessel_owner': '',
            'more_info': _clean_text(entity.findtext('COMMENTS1')),
            'aliases': '|'.join(aliases),
            'source': 'UN'
        })

    df = pd.DataFrame(un_rows).fillna('')
    un_timestamp = datetime.now(cst).strftime('%Y%m%d%H%M')

    Drive.upload_file(
        file_name=f'un_sanctions_list_{un_timestamp}.csv',
        mime_type='text/csv',
        file_data=df.to_dict(orient='records'),
        parent_folder_id=batch_folder_id
    )
    logger.announcement('UN sanctions list extracted and uploaded to batch folder.', type='success')
    return {'status': 'success'}

def extract_account_details_backup(config=None):
    from src.components.clients.accounts import read_accounts
    from src.components.tools.private.ibkr_details_refresh import refresh_details
    from pathlib import Path

    config = config or _get_file_config('account_details', [_get_etl_config_by_name('clients')])
    if config is None:
        raise ValueError('Account details config missing')
    folder = config['backup_folder_id']
    details, report = refresh_details(read_accounts({}), [],
        limit=config.get('refresh_limit', 0),
        progress=lambda outcome: logger.info(
            f"IBKR refresh {outcome['account_id']}: {outcome['status']}"))
    if config.get('local_output_dir'):
        output = Path(config['local_output_dir'])
        output.mkdir(parents=True, exist_ok=True, mode=0o700)
        for name, value in [('account_details.json', details), ('refresh_report.json', report)]:
            with os.fdopen(os.open(output / name, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), 'w') as stream:
                json.dump(value, stream, indent=2, default=str)
        return report
    if report['sampled']:
        raise ValueError('Sampled account details cannot be published')
    if not report['summary']['successful']:
        raise ValueError('No account details refreshed; previous report preserved')
    # Upload first. A failed upload must not delete the previous good backup.
    uploaded = Drive.upload_file(file_name=config['backup_name'], mime_type='application/json',
        file_data=base64.b64encode(json.dumps(details, default=str).encode()).decode(), parent_folder_id=folder)
    report['saved_file'] = config['backup_name']
    report_name = config['backup_name'].replace('.json', '.refresh.json')
    Drive.upload_file(file_name=report_name, mime_type='application/json',
        file_data=base64.b64encode(json.dumps(report, default=str).encode()).decode(), parent_folder_id=folder)
    if not uploaded.get('id'):
        raise ValueError('Account details upload did not return a source ID')
    config['_details_extracted_source'] = {'id': uploaded['id'], 'name': config['backup_name']}
    return report


def extract_task_backup(config, progress=None, *, excluded_accounts=None):
    """Collect one API task feed; publish only a fully encoded/verified snapshot."""
    from src.components.clients.accounts import read_accounts
    from src.components.tools.private.ibkr_task_refresh import decode_snapshot, encode_snapshot, refresh_tasks

    config['_task_extract_stage'] = 'load_previous_snapshot'
    source = config['task_type']
    folder = config['backup_folder_id']
    pattern = rf'{source}_tasks_\d+\.csv'
    files = [file for file in Drive.get_files_in_folder(folder) if re.fullmatch(pattern, file.get('name', ''))]
    if files:
        previous_file = Drive.get_most_recent_file(files)
        previous = decode_snapshot(Drive.download_file(file_id=previous_file['id'], parse=False), source)
    else:
        previous = []
    config['_task_extract_stage'] = 'load_account_population'
    accounts = read_accounts({}, view='list')
    details_config = _get_file_config('account_details', [_get_etl_config_by_name('clients')])
    detail_files = [file for file in Drive.get_files_in_folder(details_config['backup_folder_id'])
                    if re.fullmatch(r'account_details_\d+\.json', file.get('name', ''))]
    details_source = Drive.get_most_recent_file(detail_files) if detail_files else None
    if details_source:
        details = Drive.download_file(file_id=details_source['id'], parse=True)
        accounts = task_account_population(accounts, details)
    config['_task_extract_stage'] = 'refresh_ibkr_tasks'
    rows, report = refresh_tasks(accounts, previous, source, progress=progress,
                                 excluded_accounts=excluded_accounts)
    config['_task_extract_stage'] = 'encode_and_publish_snapshot'
    raw = encode_snapshot(rows)
    # Reuse the same byte/MD5-verified publication path for dated backups.
    uploaded = _publish_report(config['backup_name'], 'text/csv', base64.b64encode(raw).decode('ascii'), folder_id=folder)
    config['_task_extracted_source'] = {'id': uploaded['id'], 'name': config['backup_name']}
    return {**report, 'saved_file': config['backup_name'], 'source_file_id': uploaded['id'],
            'details_population_source': details_source['name'] if details_source else None}


def task_account_population(accounts, details):
    """Use the same prior-details routing evidence as the daily details refresh."""
    if not isinstance(details, list) or any(not isinstance(item, dict) or not isinstance(item.get('account'), dict) for item in details):
        raise ValueError('Invalid account details population')
    by_id = {}
    for detail in details:
        account = detail['account']
        key = str(account.get('accountId') or '').strip().upper()
        if not key or key in by_id:
            raise ValueError('Missing or duplicate details account identity')
        by_id[key] = account
    selected = []
    seen = set()
    for row in accounts:
        row = dict(row)
        key = str(row.get('ibkr_account_number') or '').strip().upper()
        seen.add(key)
        if key in by_id:
            if not str(row.get('master_account') or '').strip():
                row['master_account'] = by_id[key].get('masterAccountId')
            if not str(row.get('title') or '').strip():
                row['title'] = by_id[key].get('accountTitle')
        selected.append(row)
    for key, account in by_id.items():
        if key not in seen:
            selected.append({'ibkr_account_number': key, 'master_account': account.get('masterAccountId'),
                             'title': account.get('accountTitle')})
    return selected

# Market data
# Existing client holdings requested for the bond snapshot. Inclusion in the
# data feed does not override proposal eligibility or credit-rating controls.
HELD_BOND_CONIDS = ('584713211', '46953070', '68209141', '786582601',
                    '44472022', '508663842', '350002280', '367233110')

def _extract_watchlist_bond_snapshot(config=None):
    """
    Extract the bond snapshot.
    
    :return: Response object with bond snapshot or error message
    """
    try:
        retry_count = 0
        conids = []

        while retry_count < 5:
            watchlist_information = ibkr_trading_api.get_watchlist_information('100')

            for watchlist_item in watchlist_information['instruments']:
                if 'assetClass' in watchlist_item.keys() and watchlist_item['assetClass'] == 'BOND':
                    conids.append(str(watchlist_item['conid']))

            if len(conids) > 500:
                break
                
            retry_count += 1
            time.sleep(2)

        # Preserve watchlist order and request every identifier exactly once.
        conids = list(dict.fromkeys([*conids, *HELD_BOND_CONIDS]))
        snapshots = []
        for offset in range(0, len(conids), 100):
            snapshots.extend(ibkr_trading_api.get_market_data_snapshot(','.join(conids[offset:offset + 100])))
        df = pd.DataFrame(snapshots)
        df.columns = df.columns.str.capitalize()

        df['Financial Instrument'] = df['Symbol'] + ' ' + df['Contract_description_2']
        df['Symbol'] = 'IBCID' + df['Conidex']

        df = df.dropna(subset=['Financial Instrument'])

        from src.components.tools.public.trade_tickets import extract_bond_details
        for index, row in df.iterrows():
            bond_details = extract_bond_details(row['Financial Instrument'])
            df.at[index, 'Coupon'] = float(bond_details['coupon']) if bond_details['coupon'] != '' else 0.0
            df.at[index, 'Maturity'] = bond_details['maturity']
            df.at[index, 'ISIN'] = bond_details['isin']
        
        # 
        df['Next Option Date'] = ''
        df['Payment Frequency'] = ''
        df['Trading Currency'] = 'USD'
        df['Sector'] = ''

        # Parse the last price robustly: try float, then int, discard zeros/invalids
        def _parse_last_price(value):
            """Return price as float or int; None if it cannot be parsed or equals zero."""
            if value is None:
                return None
            # Extract numeric characters (including decimal point)
            numeric_match = re.findall(r"[\d\.]+", str(value))
            if not numeric_match:
                return None
            numeric_str = numeric_match[0]

            # Attempt float conversion first
            try:
                price_val = float(numeric_str)
                if price_val != 0:
                    return price_val
            except (ValueError, TypeError):
                pass

            # Fallback to int conversion
            try:
                price_val = int(numeric_str)
                if price_val != 0:
                    return price_val
            except (ValueError, TypeError):
                pass

            return None  # Could not parse or value is zero

        df['Last'] = df['Last_price'].apply(_parse_last_price)
        df['Last'] = pd.to_numeric(df['Last'], errors='coerce')
        df = df[df['Last'].notnull()]

        df['Current Yield'] = ((100 * df['Coupon'].astype(float)) / df['Last'].astype(float))

        rename_map = {
            'Company_name': 'Company Name',
            'Bid_size': 'Bid Size',
            'Bid_price': 'Bid',
            'Bid_yield': 'Bid Yield',
            'Ask_size': 'Ask Size',
            'Ask_price': 'Ask',
            'Ask_yield': 'Ask Yield',
            'Issue_date': 'Issue Date',
            'Last_trading_date': 'Last Trading Date',
        }

        df = df.rename(columns=rename_map)
        timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
        df['Timestamp'] = timestamp

        report_config = config or _get_file_config('bonds_snapshot', [market_data_etl])
        if report_config is None:
            raise Exception('Missing report config for bonds_snapshot')
        _upload_market_snapshot(report_config, df)
        return df

    except Exception as e:
        logger.error(f'Error extracting bond snapshot: {e}')
        raise Exception(f'Error extracting bond snapshot: {e}')

def extract_bond_snapshot(config=None):
    """Build the corporate bond report from a fresh IBKR scanner run.

    A failed or incomplete scanner/enrichment fails before the source upload.
    Sessions are bounded to avoid the known brokerage-session lifetime limit.
    """
    from src.components.tools.private.bond_market_data import build_comparison
    api = IBKRTradingAPI()
    with api.market_data_session(credential='aguiagm2024'):
        catalogue = api.get_market_scanner_params()
    if not isinstance(catalogue, dict) or not isinstance(catalogue.get('scan_type_list'), list):
        raise ValueError('IBKR scanner catalogue unavailable')
    codes = list(dict.fromkeys(item['code'] for item in catalogue['scan_type_list']
                              if isinstance(item, dict) and isinstance(item.get('code'), str) and item['code']))
    if not codes:
        raise ValueError('IBKR scanner catalogue is empty')
    contracts = {}
    scanner_types_by_conid = {}
    successful, empty, rejected = set(), set(), 0
    required = {'TOP_PERC_GAIN', 'TOP_PERC_LOSE', 'MOST_ACTIVE', 'MOST_ACTIVE_USD',
                'TOP_TRADE_COUNT', 'TOP_TRADE_RATE', 'TOP_PRICE_RANGE',
                'TOP_VOLUME_RATE', 'NOT_YET_TRADED_TODAY', 'MOST_ACTIVE_AVG_USD'}
    if not required.issubset(codes):
        raise ValueError('IBKR scanner catalogue lacks required bond scans')
    for start in range(0, len(codes), 100):
        with api.market_data_session(credential='aguiagm2024'):
            for code in codes[start:start + 100]:
                time.sleep(1.5)
                try:
                    response = api.run_market_scanner('BOND', code, '', [])
                except ServiceError as exc:
                    details = exc.details or {}
                    message = details.get('ibkr_message', '')
                    if details.get('ibkr_status') == 500 and message == 'Finished: EMPTY response is received.':
                        empty.add(code)
                        rejected += 1
                        continue
                    if details.get('ibkr_status') == 500 and message == f'Unresolvable scanType {code}':
                        rejected += 1
                        continue
                    raise
                if not isinstance(response, dict) or not isinstance(response.get('contracts'), list):
                    raise ValueError(f'Malformed scanner response for {code}')
                successful.add(code)
                for row in response['contracts']:
                    if not isinstance(row, dict) or row.get('con_id') is None or row.get('sec_type') != 'BOND':
                        raise ValueError(f'Invalid bond scanner record for {code}')
                    conid = str(row['con_id'])
                    contracts.setdefault(conid, row)
                    scanner_types_by_conid.setdefault(conid, set()).add(code)
    if not required.issubset(successful | empty) or not contracts:
        raise ValueError('Required bond scanner types failed or returned no contracts')
    logger.info(f'Bond scanner types={len(codes)} successful={len(successful)} unavailable={rejected} unique={len(contracts)}')
    ids = list(contracts)
    records = {}
    # Each batch has its own brokerage session so market-data subscriptions are
    # released on logout and one user cannot exhaust concurrent market lines.
    for start in range(0, len(ids), 50):
        batch = ids[start:start + 50]
        logger.info(f'BOND_ENRICHMENT_BATCH start={start} size={len(batch)} total={len(ids)}')
        with api.market_data_session(credential='aguiagm2024'):
            response = requests.get(api.BASE_URL + '/v1/api/trsrv/secdef',
                headers=api._require_sso_headers(), params={'conids': ','.join(batch)}, timeout=(10, 90))
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict) or not isinstance(payload.get('secdef'), list):
                raise ValueError('Malformed bond security definitions')
            definitions = {str(row['conid']): row for row in payload['secdef'] if isinstance(row, dict) and row.get('conid') is not None}
            if set(batch) != set(definitions):
                raise ValueError('Incomplete bond security definitions')
            eligible_batch = []
            for conid in batch:
                definition = definitions[conid]
                bond = definition.get('bond')
                currency = definition.get('currency')
                if (not isinstance(currency, str) or not currency.strip()
                        or not isinstance(bond, dict) or bond.get('isDefaulted') not in ('Y', 'N', 'T', 'F')):
                    scans = ','.join(sorted(scanner_types_by_conid[conid]))
                    logger.warning(f'Bond scanner excluded conid={conid} scan_types={scans} reason=missing_currency_or_default_status')
                    continue
                eligible_batch.append(conid)
            if not eligible_batch:
                continue
            snapshots = api.get_market_data_snapshot(','.join(eligible_batch))
            if not isinstance(snapshots, list):
                raise ValueError('Malformed bond market snapshots')
            snapshots = {str(row['conid']): row for row in snapshots if isinstance(row, dict) and row.get('conid') is not None}
            if set(eligible_batch) != set(snapshots):
                raise ValueError('Incomplete bond market snapshots')
            if any(not row.get('SYMBOL') or not row.get('CONTRACT_DESCRIPTION_2') for row in snapshots.values()):
                raise ValueError('Bond snapshot missing instrument identity')
            stamp = datetime.now(pytz.UTC).isoformat()
            for conid in eligible_batch:
                records[conid] = {'conid': conid, 'scanner': contracts[conid], 'snapshot': snapshots[conid],
                                  'definition': definitions[conid], 'retrieved_at_utc': stamp}
    if not records:
        raise ValueError('No scanner bonds with usable currency and default status')
    report = build_comparison(records)
    if report.empty:
        raise ValueError('No eligible USD non-defaulted scanner bonds')
    # Preserve the established public report schema; supplemental provenance is
    # available only in the development comparison.
    report = report.iloc[:, :34].copy()
    report_config = config or _get_file_config('bonds_snapshot', [market_data_etl])
    if report_config is None:
        raise ValueError('Missing report config for bonds_snapshot')
    _upload_market_snapshot(report_config, report)
    return report


STOCK_SNAPSHOT_TICKERS = [
    'AAPL', 'AMZN', 'NVDA', 'TSLA', 'META', 'BA', 'BRK B', 'LMT', 'GOLD',
    'DIS', 'SPCX', 'MSFT', 'GOOGL', 'NFLX', 'JPM', 'V', 'MA', 'WMT', 'COST', 'KO',
    'PEP', 'MCD', 'NKE', 'XOM', 'JNJ', 'PG', 'AMD', 'IBM', 'SBUX',
]

# IBKR search returns other securities with the same symbol; require the
# specific US-listed contracts shown in the requested watchlist.
STOCK_SNAPSHOT_CONIDS = {'GOLD': '146266831', 'BRK B': '72063691', 'SPCX': '890493863'}

ETF_SNAPSHOT_TICKERS = [
    'SPY', 'VOO', 'QQQ', 'DIA',
    'XLK', 'XLF', 'XLV', 'XLE', 'XLY', 'XLI', 'XLP', 'XLU', 'XLB', 'XLRE',
]

def _initialize_ibkr_market_data_client():
    # The caller is wrapped by _with_ibkr_market_data_session, so this client
    # has already completed SSO, brokerage initialization, and /iserver/accounts.
    return ibkr_trading_api

def _resolve_snapshot_conids(
    api_client,
    tickers: list[str],
    sec_type: str = 'STK',
    return_mapping: bool = False,
) -> list[str] | tuple[list[str], dict[str, str]]:
    conids = []
    conid_to_ticker = {}
    seen = set()

    logger.info(f'IBKR {sec_type} resolution started: {len(tickers)} configured tickers')

    for ticker in tickers:
        try:
            results = api_client.get_securities_by_symbol(ticker, sec_type)
        except Exception as exc:
            if isinstance(exc, ServiceError) and exc.code in ('ibkr_session_expired', 'ibkr_session_not_ready'):
                raise
            logger.warning(f'MARKET_DATA_SYMBOL_FAILED ticker={ticker} stage=resolve error={exc}')
            continue

        if not isinstance(results, list):
            logger.warning(f'MARKET_DATA_SYMBOL_FAILED ticker={ticker} stage=resolve reason=unexpected_response')
            continue

        expected_conid = STOCK_SNAPSHOT_CONIDS.get(ticker) if tickers is STOCK_SNAPSHOT_TICKERS else None
        if expected_conid:
            results = [item for item in results if str(item.get('conid')) == expected_conid]
            if not results:
                logger.warning(f'MARKET_DATA_SYMBOL_FAILED ticker={ticker} stage=resolve reason=expected_contract_missing')
                continue
        exact_matches = [
            item for item in results
            if str(item.get('symbol', '')).upper() == ticker.upper()
        ]
        candidates = exact_matches or results

        selected = None
        for item in candidates:
            sections = item.get('sections', [])
            section_types = [
                str(section.get('secType', '')).upper()
                for section in sections
                if isinstance(section, dict)
            ]
            if not section_types or sec_type.upper() in section_types:
                selected = item
                break

        if not selected:
            logger.warning(f'MARKET_DATA_SYMBOL_FAILED ticker={ticker} stage=resolve reason=no_{sec_type}_contract')
            continue

        conid = selected.get('conid')
        if conid is None:
            logger.warning(f'MARKET_DATA_SYMBOL_FAILED ticker={ticker} stage=resolve reason=no_conid')
            continue

        conid = str(conid)
        if conid in seen:
            logger.warning(f'MARKET_DATA_SYMBOL_FAILED ticker={ticker} stage=resolve reason=duplicate_conid conid={conid}')
            continue

        seen.add(conid)
        conids.append(conid)
        conid_to_ticker[conid] = ticker
        logger.info(f'MARKET_DATA_SYMBOL_RESOLVED ticker={ticker} conid={conid}')

    logger.info(f'IBKR {sec_type} resolution complete: resolved={len(conids)} failed={len(tickers) - len(conids)}')
    return (conids, conid_to_ticker) if return_mapping else conids

def _extract_equity_like_snapshot(
    tickers: list[str],
    config_name: str,
    snapshot_type: str,
    config=None,
    upload: bool = True,
    dev_mode: bool | None = None,
):
    api_client = _initialize_ibkr_market_data_client()
    conids, conid_to_ticker = _resolve_snapshot_conids(
        api_client, tickers, sec_type='STK', return_mapping=True
    )

    if not conids:
        raise Exception(f'No {snapshot_type} conids resolved from IBKR security search')

    snapshot = _get_market_data_snapshot_in_chunks(
        api_client=api_client,
        conids=conids,
        chunk_size=75,
        sleep_seconds=0.25
    )
    # Keep the identity from the security search through the snapshot call.
    # Collect row-level failures so the report is marked failed with useful
    # error details, while extract_data() catches the report error and moves
    # on to the remaining reports in the pipeline.
    valid_snapshot = []
    returned_conids = set()
    validation_failures = []
    for item in snapshot or []:
        if not isinstance(item, dict):
            logger.warning('MARKET_DATA_SYMBOL_FAILED stage=snapshot reason=non_object_response')
            validation_failures.append('non_object_response')
            continue
        # IBKR returns the identity key as ``conidEx`` and the connector
        # translates numeric field 55 to the enum name ``SYMBOL``. Keep the
        # lowercase variants for compatibility with older connector payloads.
        raw_conid = item.get('conidEx') or item.get('conidex') or item.get('conid')
        conid = str(raw_conid).split('@', 1)[0] if raw_conid is not None else None
        ticker = conid_to_ticker.get(conid)
        symbol = item.get('SYMBOL') or item.get('symbol')
        if item.get('error') or item.get('message'):
            validation_failures.append(
                f"{ticker or 'unknown'}:{item.get('error') or item.get('message')}"
            )
            logger.warning(
                f'MARKET_DATA_SYMBOL_FAILED ticker={ticker or "unknown"} conid={conid or "unknown"} '
                f'stage=snapshot reason={item.get("error") or item.get("message")}'
            )
            continue
        if not ticker:
            validation_failures.append(f'unmatched_conid:{conid or "unknown"}')
            logger.warning(f'MARKET_DATA_SYMBOL_FAILED stage=snapshot reason=unmatched_conid conid={conid or "unknown"}')
            continue
        if not symbol or not raw_conid:
            validation_failures.append(f'{ticker}:missing_identity_fields')
            logger.warning(f'MARKET_DATA_SYMBOL_FAILED ticker={ticker} conid={conid} stage=snapshot reason=missing_identity_fields')
            continue
        returned_conids.add(conid)
        valid_snapshot.append(item)

    for conid, ticker in conid_to_ticker.items():
        if conid not in returned_conids:
            logger.warning(f'MARKET_DATA_SYMBOL_FAILED ticker={ticker} conid={conid} stage=snapshot reason=no_data_returned')

    logger.info(
        f'MARKET_DATA_SNAPSHOT_SUMMARY type={snapshot_type} requested={len(conids)} '
        f'returned={len(returned_conids)} failed={len(conids) - len(returned_conids)}'
    )
    if validation_failures:
        sample = ', '.join(validation_failures[:10])
        if len(validation_failures) > 10:
            sample += f', ... (+{len(validation_failures) - 10} more)'
        raise RuntimeError(
            f'{snapshot_type} market data validation failed for '
            f'{len(validation_failures)} item(s): {sample}'
        )
    df = pd.DataFrame(valid_snapshot)

    if df.empty:
        raise Exception(f'No {snapshot_type} market data returned from IBKR')

    df.columns = df.columns.str.capitalize()

    df['Financial Instrument'] = df['Symbol']
    df['Symbol'] = 'IBCID' + df['Conidex']
    df['Next Option Date'] = ''
    df['Payment Frequency'] = ''
    df['Trading Currency'] = 'USD'
    df['Sector'] = ''
    df['Snapshot Type'] = snapshot_type

    def extract_price(text):
        match = re.search(r'[-+]?\d*\.?\d+', str(text or '').replace(',', ''))
        return match.group(0) if match else ''

    df['Last'] = df['Last_price'].astype(str).apply(extract_price)
    df['Last'] = pd.to_numeric(df['Last'], errors='coerce').fillna(0.0)

    # IBKR's historical endpoint returns daily OHLC bars.  Use the close from
    # the latest bar on (or before) each one-year boundary and average the five
    # sequential price returns.  The result is a percentage, matching the
    # Current Yield convention used by the investment proposal code.
    def _get_history(**kwargs):
        # Pace every request, including backward pages and failed requests.
        # IBKR permits 50 history requests/minute; 1.25s stays below that.
        time.sleep(1.25)
        return api_client.get_historical_market_data(**kwargs)

    def _average_annual_return(conid, ticker):
        try:
            logger.info(f'MARKET_DATA_HISTORY_START ticker={ticker} conid={conid}')
            history = _get_history(
                conid=str(conid),
                period='5y',
                bar='1d',
                source='Last',
                outside_rth=True,
            )
            bars = history.get('data', []) if isinstance(history, dict) else []

            # IBKR caps a daily response at 1,000 bars. A five-year request
            # therefore needs a second, backward-looking page for the older
            # portion of the requested period.
            if bars:
                parsed_timestamps = pd.to_datetime(
                    [bar.get('t') for bar in bars if isinstance(bar, dict)],
                    unit='ms',
                    errors='coerce',
                )
                parsed_timestamps = parsed_timestamps[parsed_timestamps.notna()]
                if len(parsed_timestamps) > 0:
                    latest_timestamp = parsed_timestamps.max()
                    oldest_timestamp = parsed_timestamps.min()
                    required_start = latest_timestamp - pd.DateOffset(years=5)
                    if oldest_timestamp > required_start:
                        older_history = _get_history(
                            conid=str(conid),
                            period='5y',
                            bar='1d',
                            start_time=oldest_timestamp.strftime('%Y%m%d-%H:%M:%S'),
                            direction=-1,
                            source='Last',
                            outside_rth=True,
                        )
                        older_bars = older_history.get('data', []) if isinstance(older_history, dict) else []
                        bars = list(bars) + list(older_bars or [])

            rows = []
            for bar in bars:
                if not isinstance(bar, dict):
                    continue
                timestamp = pd.to_datetime(bar.get('t'), unit='ms', errors='coerce')
                close = pd.to_numeric(bar.get('c'), errors='coerce')
                if (
                    pd.notna(timestamp) and pd.notna(close)
                    and math.isfinite(float(close)) and float(close) > 0
                ):
                    rows.append((timestamp, float(close)))

            if not rows:
                logger.warning(
                    f'MARKET_DATA_SYMBOL_FAILED ticker={ticker} conid={conid} '
                    'stage=history reason=no_valid_bars'
                )
                return None

            prices = pd.Series(
                data=[close for _, close in rows],
                index=pd.DatetimeIndex([timestamp for timestamp, _ in rows]),
            ).sort_index()
            prices = prices[~prices.index.duplicated(keep='last')]
            latest = prices.index.max()
            anchors = [
                prices.loc[: latest - pd.DateOffset(years=offset)].iloc[-1]
                for offset in range(6)
                if not prices.loc[: latest - pd.DateOffset(years=offset)].empty
            ]
            if len(anchors) < 6:
                logger.warning(
                    f'MARKET_DATA_SYMBOL_FAILED ticker={ticker} conid={conid} stage=history '
                    f'reason=insufficient_annual_anchors anchors={len(anchors)}; '
                    f'cannot calculate five-year Current Yield.'
                )
                return None

            annual_returns = [
                (anchors[offset] / anchors[offset + 1]) - 1.0
                for offset in range(5)
            ]
            result = round(sum(annual_returns) / len(annual_returns) * 100, 4)
            logger.info(f'MARKET_DATA_HISTORY_SUCCESS ticker={ticker} conid={conid} current_yield={result}')
            return result
        except Exception as exc:
            if isinstance(exc, ServiceError) and exc.code in ('ibkr_session_expired', 'ibkr_session_not_ready'):
                raise
            logger.warning(f'MARKET_DATA_SYMBOL_FAILED ticker={ticker} conid={conid} stage=history error={exc}')
            return None

    # The background market runner opts in through its per-run file config.
    # DEV_MODE remains a fallback for direct development extracts; production
    # API callers do not acquire a long-running enrichment by default.
    if dev_mode is None:
        dev_mode = (
            (config or {}).get('historical_yields') is True
            or os.getenv('DEV_MODE', 'false').lower() in ('true', '1', 'yes')
        )

    if snapshot_type in {'ETF', 'STOCK'} and dev_mode:
        historical_yields = []
        for _, row in df.iterrows():
            conid = str(row['Conidex']).split('@', 1)[0]
            ticker = conid_to_ticker.get(conid, row.get('Financial Instrument', 'unknown'))
            historical_yields.append(_average_annual_return(conid, ticker))
        df['Current Yield'] = historical_yields
        populated = int(df['Current Yield'].notna().sum())
        df.attrs['historical_yields'] = {
            'method': 'five_year_mean_annual_price_return_percent',
            'requested': len(df), 'populated': populated, 'unavailable': len(df) - populated,
        }
        logger.info(
            f'MARKET_DATA_YIELD_SUMMARY type={snapshot_type} requested={len(df)} '
            f'populated={populated} unavailable={len(df) - populated}'
        )
    elif snapshot_type in {'ETF', 'STOCK'}:
        logger.info(
            f'Skipping historical yield fetch for {snapshot_type} snapshot; '
            'background enrichment and DEV_MODE are disabled.'
        )
        # Preserve the snapshot schema for consumers that expect this column.
        df['Current Yield'] = None

    rename_map = {
        'Company_name': 'Company Name',
        'Bid_size': 'Bid Size',
        'Bid_price': 'Bid',
        'Bid_yield': 'Bid Yield',
        'Ask_size': 'Ask Size',
        'Ask_price': 'Ask',
        'Ask_yield': 'Ask Yield',
        'Issue_date': 'Issue Date',
        'Last_trading_date': 'Last Trading Date',
    }

    df = df.rename(columns=rename_map)
    timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
    df['Timestamp'] = timestamp

    if upload:
        market_data_snapshot_config = config or _get_file_config(config_name, [market_data_etl])
        if market_data_snapshot_config is None:
            raise Exception(f'Missing report config for {config_name}')

        _upload_market_snapshot(market_data_snapshot_config, df)
    return df

@partial(_with_ibkr_market_data_session, credential='aguiagm2024')
def extract_stock_snapshot(config=None, dev_mode: bool | None = None):
    return _extract_equity_like_snapshot(
        tickers=STOCK_SNAPSHOT_TICKERS,
        config_name='stocks_snapshot',
        snapshot_type='STOCK',
        config=config,
        dev_mode=dev_mode,
    )

@partial(_with_ibkr_market_data_session, credential='aguiagm2024')
def extract_etf_snapshot(
    config=None,
    upload: bool = True,
    dev_mode: bool | None = None,
):
    return _extract_equity_like_snapshot(
        tickers=ETF_SNAPSHOT_TICKERS,
        config_name='etfs_snapshot',
        snapshot_type='ETF',
        config=config,
        upload=upload,
        dev_mode=dev_mode,
    )

def _collect_watchlist_bond_conids(api_client, watchlist_id: str, max_retries: int = 5, sleep_seconds: int = 2, target_size: int = 500) -> list:
    """Collect unique BOND conids from a watchlist with retry polling."""
    unique_conids = []
    seen_conids = set()

    for _ in range(max_retries):
        watchlist_information = api_client.get_watchlist_information(watchlist_id)
        instruments = watchlist_information.get('instruments', [])

        for watchlist_item in instruments:
            if watchlist_item.get('assetClass') != 'BOND':
                continue

            conid = watchlist_item.get('conid')
            if conid is None:
                continue

            conid = str(conid)
            if conid in seen_conids:
                continue

            seen_conids.add(conid)
            unique_conids.append(conid)

        if len(unique_conids) >= target_size:
            break

        time.sleep(sleep_seconds)

    return unique_conids

def _get_market_data_snapshot_in_chunks(api_client, conids: list, chunk_size: int = 75, sleep_seconds: float = 0.25) -> list:
    """Fetch market snapshots in smaller chunks to stay under IBKR conid limits."""
    if chunk_size <= 0:
        raise ValueError('chunk_size must be greater than zero')

    snapshots = []
    total_chunks = (len(conids) + chunk_size - 1) // chunk_size

    for chunk_index, start in enumerate(range(0, len(conids), chunk_size), start=1):
        chunk = conids[start:start + chunk_size]
        if not chunk:
            continue

        logger.info(f'Fetching market snapshot chunk {chunk_index}/{total_chunks} ({len(chunk)} conids)')
        snapshots.extend(api_client.get_market_data_snapshot(','.join(chunk)))

        if sleep_seconds > 0 and chunk_index < total_chunks:
            time.sleep(sleep_seconds)

    return snapshots

UST_ADDITIONAL_CONIDS = (
    '593154351', '48791675', '659498601', '522982420', '303377645',
    '29108910', '523641236', '282967237', '46937128', '389291071',
    '326483986', '661772874', '558175919', '262951326', '627802995',
    '57534805', '350345444', '644075864', '504966467', '610211624',
    '46937453', '375110649', '29108927', '72950915', '467744763',
    '575882634', '439085946', '540208769', '401365518', '355030552',
    '144479791', '307138395', '123224264', '84164798', '546185388',
    '473099415', '222829296', '404874094', '102531942', '184313918',
    '266367965', '615307212',
)


@partial(_with_ibkr_market_data_session, credential='aguiagm2024')
def extract_ust_bond_snapshot(config=None):
    
    from src.utils.connectors.drive import GoogleDrive
    drive = GoogleDrive()
    ibkr_trading_api = _initialize_ibkr_market_data_client()

    ust_conids = _collect_watchlist_bond_conids(
        api_client=ibkr_trading_api,
        watchlist_id='NAMED_USTREASALL',
        max_retries=1,
    )
    if not ust_conids:
        raise Exception('No UST bond conids found in watchlist NAMED_USTREASALL')

    ust_conids = list(dict.fromkeys([*ust_conids, *UST_ADDITIONAL_CONIDS]))

    snapshot = _get_market_data_snapshot_in_chunks(
        api_client=ibkr_trading_api,
        conids=ust_conids,
        chunk_size=75,
        sleep_seconds=0.25
    )
    df = pd.DataFrame(snapshot)
    df.columns = df.columns.str.capitalize()

    def snapshot_text(column):
        values = df.get(column, pd.Series(index=df.index, dtype=object))
        return values.map(lambda value: value.strip() if isinstance(value, str) else '')

    symbols = snapshot_text('Symbol')
    descriptions = snapshot_text('Contract_description_2')
    conids = df.get('Conidex', pd.Series(index=df.index, dtype=object)).astype('string').str.strip()
    usable = symbols.ne('') & descriptions.ne('') & conids.fillna('').ne('')
    if not usable.all():
        skipped = conids[~usable].fillna('unknown')
        logger.warning(f'Treasury snapshot skipped {len(skipped)} of {len(df)} rows with missing '
                       f'instrument text or contract ID; example conids: {skipped.head(10).tolist()}')
    df = df.loc[usable].copy()
    if df.empty:
        raise ValueError('No Treasury snapshot rows had complete instrument text and contract IDs')

    df['Financial Instrument'] = symbols[usable] + ' ' + descriptions[usable]
    df['Symbol'] = 'IBCID' + conids[usable]

    from src.components.tools.public.trade_tickets import extract_bond_details
    for index, row in df.iterrows():
        bond_details = extract_bond_details(row['Financial Instrument'])
        coupon = bond_details.get('coupon')
        try:
            df.at[index, 'Coupon'] = float(coupon) if coupon not in (None, '') else 0.0
        except (TypeError, ValueError):
            df.at[index, 'Coupon'] = 0.0
        df.at[index, 'Maturity'] = bond_details['maturity']
        df.at[index, 'ISIN'] = bond_details['isin']
    
    # 
    df['Next Option Date'] = ''
    df['Payment Frequency'] = ''
    df['Trading Currency'] = 'USD'
    df['Sector'] = ''

    # IBKR field 31 may prefix the decimal price with C (prior close) or H
    # (halted); retain its decimal precision and leave unavailable prices blank.
    raw_last = df.get('Last_price', pd.Series(index=df.index, dtype='object'))
    df['Last'] = pd.to_numeric(
        raw_last.astype('string').str.strip().str.replace(r'^[CH]', '', regex=True),
        errors='coerce',
    )
    df['Last'] = df['Last'].where(df['Last'] > 0)
    df['Current Yield'] = 100 * df['Coupon'].astype(float) / df['Last']

    rename_map = {
        'Company_name': 'Company Name',
        'Bid_size': 'Bid Size',
        'Bid_price': 'Bid',
        'Bid_yield': 'Bid Yield',
        'Ask_size': 'Ask Size',
        'Ask_price': 'Ask',
        'Ask_yield': 'Ask Yield',
        'Issue_date': 'Issue Date',
        'Last_trading_date': 'Last Trading Date',
    }

    df = df.rename(columns=rename_map)
    timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
    df['Timestamp'] = timestamp

    market_data_snapshot_config = config or _get_file_config('ust_bonds_snapshot', [market_data_etl])
    if market_data_snapshot_config is None:
        raise Exception('Missing report config for ust_bonds_snapshot')

    _upload_market_snapshot(market_data_snapshot_config, df)
    return df

@_with_ibkr_market_data_session
def extract_sovereign_bond_snapshot():
    
    from src.utils.connectors.drive import GoogleDrive
    drive = GoogleDrive()
    ibkr_trading_api = _initialize_ibkr_market_data_client()

    retry_count = 0

    ust_conids = []
    while retry_count < 5:
        ust_watchlist_information = ibkr_trading_api.get_watchlist_information('179')

        for watchlist_item in ust_watchlist_information['instruments']:
            if 'assetClass' in watchlist_item.keys() and watchlist_item['assetClass'] == 'BOND':
                ust_conids.append(str(watchlist_item['conid']))

        if len(ust_conids) > 500:
            break
            
        retry_count += 1
        time.sleep(2)
    
    snapshot = ibkr_trading_api.get_market_data_snapshot(','.join(ust_conids[:350]))
    df = pd.DataFrame(snapshot)
    df.columns = df.columns.str.capitalize()

    df['Financial Instrument'] = df['Symbol'] + ' ' + df['Contract_description_2']
    df['Symbol'] = 'IBCID' + df['Conidex']

    from src.components.tools.public.trade_tickets import extract_bond_details
    for index, row in df.iterrows():
        bond_details = extract_bond_details(row['Financial Instrument'])
        df.at[index, 'Coupon'] = float(bond_details['coupon']) if bond_details['coupon'] != '' else 0.0
        df.at[index, 'Maturity'] = bond_details['maturity']
        df.at[index, 'ISIN'] = bond_details['isin']
    
    # 
    df['Next Option Date'] = ''
    df['Payment Frequency'] = ''
    df['Trading Currency'] = 'USD'
    df['Sector'] = ''

    def extract_numbers(text):
        return ''.join(filter(str.isdigit, text))

    df['Last'] = df['Last_price'].astype(str).apply(extract_numbers)
    # Convert extracted strings to numeric, coercing errors to NaN, then replace NaN with 0.0 to avoid ValueError
    df['Last'] = pd.to_numeric(df['Last'], errors='coerce').fillna(0.0)

    df['Current Yield'] = ((1000 * df['Coupon'].astype(float)) / df['Last'].astype(float)) * 100

    rename_map = {
        'Company_name': 'Company Name',
        'Bid_size': 'Bid Size',
        'Bid_price': 'Bid',
        'Bid_yield': 'Bid Yield',
        'Ask_size': 'Ask Size',
        'Ask_price': 'Ask',
        'Ask_yield': 'Ask Yield',
        'Issue_date': 'Issue Date',
        'Last_trading_date': 'Last Trading Date',
    }

    df = df.rename(columns=rename_map)
    timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
    df['Timestamp'] = timestamp
    pass

"""
BACKUP
"""
def backup_data(etl_config) -> dict:
    rename_overview = rename_files_in_batch(etl_config)
    sort_overview = sort_batch_files_to_backup_folders(etl_config)
    clear_status = {'name': 'clear_batch_folder', 'status': 'success'}
    try:
        Drive.clear_folder(folder_id=batch_folder_id)
    except Exception as e:
        logger.error(f'Error clearing batch folder: {e}')
        clear_status = {'name': 'clear_batch_folder', 'status': 'failed', 'error': str(e)}

    steps = [rename_overview, sort_overview, clear_status]
    failed_steps = [step for step in steps if step.get('status') != 'success']
    return {
        'status': 'success' if not failed_steps else 'partial',
        'steps': steps
    }

def rename_files_in_batch(etl_config):
    """
    Rename files in the batch folder based on specific naming conventions.
    :return: Response object with updated batch files or error message
    """
    logger.announcement('Renaming files in batch folder.', type='info')
    renamed_files = []
    failed_files = []
    try:
        batch_files = Drive.get_files_in_folder(batch_folder_id)
        
        configs_to_process = _resolve_pipeline_reports(etl_config)

        for f in batch_files:
            for config in configs_to_process:
                if not config.get('backup_folder_id'):
                    continue
                if config.get('_manual_input_error'):
                    continue
                if config['name'] in f['name']:
                    new_name = config['backup_name']
                    try:
                        if config['name'] == 'compliance_tasks':
                            # Preserve the original upload time across staging copies,
                            # renames and subsequent runs of the same manual export.
                            metadata = Drive.service.files().get(fileId=f['id'],
                                supportsAllDrives=True, fields='appProperties').execute()
                            properties = metadata.get('appProperties', {})
                            if not properties.get('manual_source_modified_at') and f.get('modifiedTime'):
                                Drive.service.files().update(fileId=f['id'], supportsAllDrives=True,
                                    body={'appProperties': {**properties, 'manual_source_modified_at': f['modifiedTime']}},
                                    fields='id').execute()
                        Drive.rename_file(file_id=f['id'], new_name=new_name)
                        renamed_files.append({'from': f['name'], 'to': new_name, 'status': 'success'})
                    except Exception as e:
                        logger.error(f"Error renaming file {f.get('name')} to {new_name}: {e}")
                        failed_files.append({'from': f.get('name'), 'to': new_name, 'status': 'failed', 'error': str(e)})
    except:
        logger.error(f'Error renaming files in batch.')
        raise Exception(f'Error renaming files in batch.')
    logger.announcement('Files renamed successfully.', type='success')
    return {
        'name': 'rename_batch_files',
        'status': 'success' if not failed_files else 'partial',
        'summary': {
            'renamed': len(renamed_files),
            'failed': len(failed_files)
        },
        'renamed_files': renamed_files,
        'failed_files': failed_files
    }

def sort_batch_files_to_backup_folders(etl_config):
    """
    Sort files from the batch folder into their respective backup folders.
    
    :param batch_files: List of files in the batch folder
    :return: Response object with success message or error
    """
    logger.announcement('Sorting files to backup folders.', type='info')
    moved_files = []
    failed_files = []
    try:
        batch_files = Drive.get_files_in_folder(batch_folder_id)
        
        configs_to_process = _resolve_pipeline_reports(etl_config)

        for f in batch_files:
            for config in configs_to_process:
                if not config.get('backup_folder_id'):
                    continue
                if config.get('_manual_input_error'):
                    continue
                if config['name'] in f['name']:
                    new_parent_id = config['backup_folder_id']
                    try:
                        backup_files = Drive.get_files_in_folder(new_parent_id)
                        if len(backup_files) > 0:
                            for backed_up_file in backup_files:
                                belongs_to_report = any(backed_up_file.get('name', '').startswith(config['name'] + separator) for separator in ('_', ' '))
                                if belongs_to_report and backed_up_file['createdTime'].split('T')[0] == datetime.now().strftime('%Y-%m-%d'):
                                    logger.warning(f'Deleting backed up file: {backed_up_file}')
                                    Drive.delete_file(backed_up_file['id'])
                        Drive.move_file(f=f, newParentId=new_parent_id)
                        moved_files.append({
                            'file': f.get('name'),
                            'backup_folder_id': new_parent_id,
                            'status': 'success'
                        })
                    except Exception as e:
                        logger.error(f"Error moving file {f.get('name')} to folder {new_parent_id}: {e}")
                        failed_files.append({
                            'file': f.get('name'),
                            'backup_folder_id': new_parent_id,
                            'status': 'failed',
                            'error': str(e)
                        })
    except:
        logger.error(f'Error sorting files to backup folders.')
        raise Exception(f'Error sorting files to backup folders.')
    logger.announcement('Files sorted to backup folders successfully.', type='success')
    return {
        'name': 'sort_batch_files',
        'status': 'success' if not failed_files else 'partial',
        'summary': {
            'moved': len(moved_files),
            'failed': len(failed_files)
        },
        'moved_files': moved_files,
        'failed_files': failed_files
    }

"""
TRANSFORM
"""

def transform_data(etl_config) -> dict:
    logger.announcement('Transforming backups into reports.', type='info')

    # Process files in each backup folder
    logger.announcement('Processing files.', type='info')
    
    configs_to_process = _resolve_pipeline_reports(etl_config)

    processed_reports = []
    for config in configs_to_process:
        if not config.get('backup_folder_id'):
            logger.warning(f"Skipping report '{config.get('name')}' because backup_folder_id is empty.")
            continue
        failure = config.get('_extract_failure')
        requires_current_source = (config.get('pipeline') == 'market_data'
                                   or config.get('task_type') in ('pending', 'registration')
                                   or config.get('name') == 'account_details')
        if failure and requires_current_source:
            processed_reports.append({
                'name': config.get('name'), 'status': 'failed',
                'error': 'Current-run extraction failed; previous resource preserved',
                'error_code': 'source_extract_failed', 'caused_by': deepcopy(failure),
            })
            logger.warning(f"ETL_TRANSFORM_BLOCKED source={config.get('name')} reason=source_extract_failed")
            continue
        try:
            with capture_recoveries() as recoveries:
                report_result = process_report(config)
            if recoveries:
                report_result['dependency_recoveries'] = recoveries
            processed_reports.append(report_result)
        except Exception as e:
            logger.error(f"Failed transforming report '{config.get('name')}': {e}")
            processed_reports.append({
                'name': config.get('name'),
                'status': 'failed',
                'error': str(e),
                'error_type': type(e).__name__,
                'error_code': getattr(e, 'code', None),
                'diagnostics': safe_upstream_details(getattr(e, 'details', {})),
                **({'dependency_recoveries': recoveries} if recoveries else {}),
            })
    logger.announcement('Files processed.', type='success')

    logger.announcement('Backups successfully transformed into reports.', type='success')
    failed_reports = [report for report in processed_reports if report.get('status') != 'success']
    return {
        'status': 'success' if not failed_reports else 'partial',
        'summary': {
            'total': len(processed_reports),
            'successful': len(processed_reports) - len(failed_reports),
            'failed': len(failed_reports)
        },
        'reports': processed_reports
    }

def _upload_market_snapshot(config, frame):
    """Retain the exact uploaded source for this request, separately from its rows."""
    uploaded = Drive.upload_file(file_name=config['backup_name'], mime_type='text/csv',
        file_data=frame.to_dict(orient='records'), parent_folder_id=config['backup_folder_id'])
    if not isinstance(uploaded, dict) or not uploaded.get('id'):
        raise ValueError('Market snapshot upload returned no file ID')
    config['_extracted_source'] = {'id': uploaded['id'], 'name': config['backup_name']}


def _publish_report(filename, mime_type, payload, *, folder_id=None):
    """Verify a staged upload before updating the stable resource, without pre-delete.

    Explicit quota rejections get bounded retries. An interrupted update is
    accepted only after independent readback; never replay an uncertain write.
    The old stable file is never deleted, so its identity/permissions survive.
    Uncertain staging files use a noncanonical name and are left for inspection.
    """
    if isinstance(payload, list):
        raw = pd.DataFrame(payload).to_csv(index=False).encode('utf-8')
    else:
        raw = base64.b64decode(payload, validate=True)
    checksum = hashlib.md5(raw).hexdigest()
    target_folder = folder_id or resources_folder_id
    existing = [f for f in Drive.get_files_in_folder(target_folder)
                if f.get('name') == filename]
    if len(existing) > 1:
        raise ValueError(f'Ambiguous reporting resource: {filename}')
    # Existing readers use substring matching; never put a canonical basename in a stage name.
    stage_name = f'.etl-pending-{uuid.uuid4().hex}'
    stage = Drive.upload_file(file_name=stage_name, mime_type=mime_type,
        file_data=base64.b64encode(raw).decode('ascii'), parent_folder_id=target_folder)
    stage_id = stage['id']
    fields = 'id,name,size,md5Checksum'

    def verify(metadata):
        if metadata.get('size') != str(len(raw)) or metadata.get('md5Checksum') != checksum:
            raise ValueError(f'Report upload verification failed: {filename}')

    verify(Drive.service.files().get(fileId=stage_id, supportsAllDrives=True, fields=fields).execute())
    if existing:
        destination_id = existing[0]['id']
        def request_factory():
            return Drive.service.files().update(fileId=destination_id, supportsAllDrives=True,
                media_body=MediaIoBaseUpload(BytesIO(raw), mimetype=mime_type, resumable=True),
                fields=fields)
        operation = 'update_report_content'
    else:
        destination_id = stage_id
        def request_factory():
            return Drive.service.files().update(fileId=stage_id, supportsAllDrives=True,
                body={'name': filename}, fields=fields)
        operation = 'publish_staged_report'
    def readback():
        metadata = Drive.service.files().get(fileId=destination_id, supportsAllDrives=True,
                                             fields=fields).execute()
        if not existing and metadata.get('name') != filename:
            raise ValueError('Staged report name was not published')
        return metadata
    def verify_destination(metadata):
        verify(metadata)
        if metadata.get('id') != destination_id:
            raise ValueError('Report publication returned a different destination')
        if not existing and metadata.get('name') != filename:
            raise ValueError('Staged report name was not published')
    result = execute_drive_publication(request_factory, readback, verify_destination, operation=operation)
    if existing:
        try:
            Drive.delete_file(file_id=stage_id)
        except Exception:
            # Publication is verified; a noncanonical staging file is cleanup only.
            logger.warning(f'Published {filename}; staging cleanup remains pending')
    return result


def process_report(config):
    """
    Process a single report according to its configuration.
    
    :param config: Dictionary containing report configuration
    :return: Response object with success message or error
    """
    try:
        logger.info(f'Processing {config} file.')
        folder_id = config['backup_folder_id']
        output_filename = config['output_filename']
        
        # Get files in the report's backup folder
        files = Drive.get_files_in_folder(folder_id)
        config_name = config['name']
        backup_name = config.get('backup_name', '')

        if config.get('task_type') in ('pending', 'registration'):
            from src.components.tools.private.ibkr_task_refresh import decode_snapshot
            source = config.get('_task_extracted_source')
            if not source or not any(file['id'] == source['id'] for file in files):
                raise TaskSnapshotUnavailable('No task snapshot from this ETL run; previous resource preserved')
            raw = Drive.download_file(file_id=source['id'], parse=False)
            rows = decode_snapshot(raw, config['task_type'])
            _publish_report(output_filename, 'text/csv', base64.b64encode(raw).decode('ascii'))
            return {'name': config_name, 'status': 'success', 'backup_file': source['name'],
                    'source_file_id': source['id'], 'output_file': output_filename,
                    'row_count': sum(row['record_type'] == 'task' for row in rows),
                    'account_count': sum(row['record_type'] == 'account' for row in rows)}

        if config_name == 'compliance_tasks':
            if config.get('_manual_input_error'):
                raise ValueError(config['_manual_input_error'])
            # The folder can contain legacy files. Only consider Compliance CSVs.
            candidates = [f for f in files if re.fullmatch(r'compliance_tasks_\d+\.csv', f.get('name', ''))]
            if not candidates:
                raise ValueError('Compliance CSV backup missing; previous report preserved')
            source = Drive.get_most_recent_file(candidates)
            properties = Drive.service.files().get(fileId=source['id'], supportsAllDrives=True,
                fields='appProperties').execute()
            source = {**source, **properties}
            raw = Drive.download_file(file_id=source['id'], parse=False)
            report = build_compliance_report(raw, source)
            _publish_report(output_filename, 'text/csv', base64.b64encode(raw).decode('ascii'))
            compatibility_file = config.get('compatibility_output_filename', 'ibkr_compliance_tasks.json')
            _publish_report(compatibility_file, 'application/json',
                base64.b64encode(json.dumps(report).encode('utf-8')).decode('ascii'))
            return {'name': config_name, 'status': 'success', 'row_count': len(report['rows']),
                    'backup_file': source['name'], 'source_file_id': source['id'],
                    'source_uploaded_at': report['source']['uploaded_at'], 'output_file': output_filename,
                    'compatibility_output_file': compatibility_file}

        # Avoid substring collisions (e.g., bonds_snapshot vs ust_bonds_snapshot).
        # Prefer exact backup_name, then strict "<config_name>_" prefix.
        files_for_config = [f for f in files if f.get('name', '') == backup_name]
        if not files_for_config:
            files_for_config = [f for f in files if any(f.get('name', '').startswith(config_name + separator) for separator in ('_', ' '))]
        files = files_for_config or files
        if config_name == 'account_details':
            files = [f for f in files if re.fullmatch(r'account_details_\d+\.json', f.get('name', ''))]
            source = config.get('_details_extracted_source')
            if not isinstance(source, dict) or not source.get('id'):
                raise ValueError('No account details from this ETL run; previous report preserved')
            files = [f for f in files if f.get('id') == source['id']]
            if len(files) != 1:
                raise ValueError('Current-run account details source is missing or ambiguous')

        if len(files) == 0:
            logger.error(f'No files found in backup folder.')
            raise Exception('No files found in backup folder.')

        if config.get('pipeline') == 'market_data':
            source = config.get('_extracted_source')
            if not isinstance(source, dict) or not source.get('id'):
                raise MarketSnapshotUnavailable('No source from this market ETL run; previous report preserved')
            files = [file for file in files if file.get('id') == source['id']]
            if len(files) != 1:
                raise ValueError('Current-run market source is missing or ambiguous')
        most_recent_file = Drive.get_most_recent_file(files)

        # For very large files that do not require row-level transformations,
        # avoid parsing into DataFrame/records to reduce memory and runtime.
        if config.get('raw_passthrough', False):
            try:
                raw_file = Drive.download_file(file_id=most_recent_file['id'], parse=False)
            except:
                try:
                    raw_file = Drive.export_file(
                        file_id=most_recent_file['id'],
                        mime_type='text/csv',
                        parse=False
                    )
                except:
                    logger.error(f'Error downloading file: {most_recent_file}')
                    raise Exception(f'Error downloading file: {most_recent_file}')

            output_mime_type = 'application/json' if output_filename.lower().endswith('.json') else 'text/csv'
            file_payload = base64.b64encode(raw_file).decode('utf-8')

            _publish_report(output_filename, output_mime_type, file_payload)
            return {
                'name': config_name,
                'status': 'success',
                'backup_file': most_recent_file.get('name'),
                'source_file_id': most_recent_file.get('id'),
                'output_file': output_filename
            }

        # Download file and read into dataframe
        try:
            f = Drive.download_file(file_id=most_recent_file['id'], parse=True)
        except:
            try:
                f = Drive.export_file(file_id=most_recent_file['id'], mime_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', parse=True)
            except:
                logger.error(f'Error downloading file: {most_recent_file}')
                raise Exception(f'Error downloading file: {most_recent_file}')
        file_df = pd.DataFrame(f)
        file_df = file_df.fillna('')

        transform_func = config.get('transform_func')
        transformed_content = transform_func(file_df) if transform_func is not None else file_df
        output_mime_type = 'text/csv'

        # Default behavior remains CSV. For .json outputs, store as JSON.
        if output_filename.lower().endswith('.json'):
            output_mime_type = 'application/json'
            if isinstance(transformed_content, pd.DataFrame):
                json_content = transformed_content.to_dict(orient='records')
            else:
                json_content = transformed_content

            try:
                json_bytes = json.dumps(json_content, default=str).encode('utf-8')
            except TypeError as json_error:
                logger.error(f'Error serializing JSON output for {output_filename}: {json_error}')
                raise

            file_payload = base64.b64encode(json_bytes).decode('utf-8')
        else:
            if isinstance(transformed_content, pd.DataFrame):
                csv_content = transformed_content.to_dict(orient='records')
            else:
                csv_content = pd.DataFrame(transformed_content).to_dict(orient='records')
            file_payload = csv_content
        
        _publish_report(output_filename, output_mime_type, file_payload)
    except Exception as error:
        # Preserve traceback/cause without interpolating the complete config.
        diagnostic = json.dumps(safe_upstream_details(getattr(error, 'details', {})), sort_keys=True)
        logger.exception(f'Error processing report {config.get("name", "unknown")} '
                         f'code={getattr(error, "code", None)} upstream={diagnostic}')
        raise
    logger.announcement(f'{config} successfully processed.', type='success')
    return {
        'name': config_name,
        'status': 'success',
        'backup_file': most_recent_file.get('name'),
        'source_file_id': most_recent_file.get('id'),
        'output_file': output_filename
    }

# Clients
def process_open_positions_template(df):
    """
    Process the open positions template file.
    
    This function performs the following steps:
    1. Upload the full file to the resources folder
    2. Filter the dataframe for BOND asset class and LOT level of detail
    3. Reorder columns according to the specified order
    
    :param df: Input dataframe
    :return: Processed dataframe
    """
    # This companion report needs the same verified, in-place publication as
    # the final template. Never delete its stable file before a replacement.
    _publish_report('ibkr_open_positions_all.csv', 'text/csv', df.to_dict(orient='records'))
    
    # Generate template (extract bonds and details)
    df = df[(df['AssetClass'] == 'BOND') & (df['LevelOfDetail'] == 'LOT')]

    # Extract only the columns that are needed
    file_columns = [
        'ClientAccountID',
        'AccountAlias',
        'Model',
        'CurrencyPrimary',
        'FXRateToBase',
        'AssetClass',
        'Symbol',
        'Description',
        'Conid',
        'SecurityID',
        'SecurityIDType',
        'CUSIP',
        'ISIN',
        'ListingExchange',
        'UnderlyingConid',
        'UnderlyingSymbol',
        'UnderlyingSecurityID',
        'UnderlyingListingExchange',
        'Issuer',
        'Multiplier',
        'Strike',
        'Expiry',
        'Put/Call',
        'PrincipalAdjustFactor',
        'ReportDate',
        'Quantity',
        'MarkPrice',
        'PositionValue',
        'PositionValueInBase',
        'OpenPrice',
        'CostBasisPrice',
        'CostBasisMoney',
        'PercentOfNAV',
        'FifoPnlUnrealized',
        'UnrealizedCapitalGainsPnl',
        'UnrealizedFxPnl',
        'Side',
        'LevelOfDetail',
        'OpenDateTime',
        'HoldingPeriodDateTime',
        'Code',
        'OriginatingOrderID',
        'OriginatingTransactionID',
        'AccruedInterest',
        'VestingDate',
        'SerialNumber',
        'DeliveryType',
        'CommodityType',
        'Fineness',
        'Weight'
    ]
    df = df[file_columns]

    # Create formula columns
    formula_columns = [
        'KEY',
        'securities_bond row',
        'Maturity',
        'Coupon',
        'Sector',
        'Frequency',
        'Open Date',
        'Column5',
        'Column6',
        'Tasa',
        'Column7',
        'Meses en Cartera',
        'Rendimiento Acumulado x Cupón',
        'Current Price - 100',
        'Duraciones',
        'MDURATION',
        'DURATION',
        'Column8',
        'Market Price',
        'Yield',
        'Rate',
        'RTD MATCH CONID',
        'RTD Duration',
        'RTD Bid',
        'RTD Ask',
        'RTD Credit Rating',
        'RTD Credit Rating Level',
        'RTD Ask Value',
        'a',
        'a2',
        'Change in Price + Accrued Interest Received',
        'Year on Portfolio',
        'Yield (Price + Interest)',
        'a3',
        'Duration FX',
        'Coupon * Quantity',
        'Credit Rating Main Class',
        'Investment Grade Amt',
        'Column1',
        'Issuer FX'
    ]
    formula_df = pd.DataFrame(columns=formula_columns)

    # Concatenate the two dataframes horizontally
    concatenated_df = pd.concat([df, formula_df], axis=1)
    # Pandas deprecated implicit object downcasting during fillna. Opt into
    # the future behavior and make dtype inference explicit so ETL values stay
    # unchanged while the warning is removed.
    with pd.option_context('future.no_silent_downcasting', True):
        concatenated_df = concatenated_df.fillna('')
    concatenated_df = concatenated_df.infer_objects(copy=False)

    rtd = get_bond_report()
    rtd_df = pd.DataFrame(rtd)
    rtd_df['Symbol'] = rtd_df['Symbol'].astype(str).str.strip().str.replace(r'^IBCID', '', regex=True).astype(int)

    final_df = pd.merge(concatenated_df, rtd_df, left_on='Conid', right_on='Symbol', how='right')

    return final_df

# Market data
def process_bonds(df):
    """
    Process the Bonds file.
    
    :param df: Input dataframe
    :return: Processed dataframe
    """
    
    required_columns = ['Symbol',
            'Financial Instrument',
            'Company Name',
            'Bid Size',
            'Bid',
            'Bid Yield',
            'Ask Size',
            'Ask',
            'Ask Yield',
            'Industry',
            'Sector',
            #'Duration %  ',
            'Current Yield',
            'Maturity',
            'Next Option Date',
            'Coupon',
            'Last',
            'Ratings',
            'Payment Frequency',
            'Trading Currency',
            'Issue Date',
            'Last Trading Date',
            #'Face Value',
            #"Moody's",
            #'S&P',
            #'Bond Features',
            #'Time-To-Maturity (TTM)'
            ]

    # Keep transform resilient when upstream snapshots have partial schemas.
    for column in required_columns:
        if column not in df.columns:
            df[column] = ''

    # Selecting columns can return a view; copy before the in-place transforms
    # below so pandas does not emit SettingWithCopyWarning or silently mutate
    # a parent frame.
    df = df[required_columns].copy()
    
    numeric_columns = ['Bid',
            'Ask',
            'Bid Yield',
            'Ask Yield',
            'Bid Size',
            'Ask Size',
            'Current Yield',
            #'Duration %  ',
            'Coupon',
            'Last',
            #'Face Value',
            #'Time-To-Maturity (TTM)'
            ]

    for column in numeric_columns:
        df[column] = pd.to_numeric(df[column], errors='coerce')

    date_columns = [
        'Next Option Date',
        'Last Trading Date',
        'Maturity',
        'Issue Date'
        ]
    
    for column in date_columns:
        try:
            df[column] = pd.to_datetime(df[column], errors='coerce')
        except:
            df[column] = df[column]

    df['CY'] = df.apply(lambda row: get_current_yield(row['Coupon'], row['Last'], row['Ask'], row['Bid']), axis=1)
    df['Price'] = df.apply(lambda row: get_first_valid_price(row['Ask'], row['Bid'], row['Last']), axis=1)
    df['Frequency'] = df['Payment Frequency'].apply(get_payment_frequency_from_text)
    df['Price Cluster'] = df['Price'].apply(get_bond_price_cluster)
    df['Size Preasure'] = df.apply(lambda row: get_size_preasure(row['Ask Size'], row['Bid Size']), axis=1)
    def calculate_bond_duration(row):
        """Calculate duration while preserving enough row context to diagnose failures."""
        maturity_date = row['Maturity']
        coupon_rate = row['Coupon'] / 100  # Convert coupon percentage to decimal
        price = row['Price']
        frequency = row['Frequency']

        if pd.isna(maturity_date):
            instrument = str(row.get('Financial Instrument') or '')
            # Perpetual bonds have no principal repayment date by definition,
            # so Macaulay duration is not applicable. Do not turn this expected
            # source value into an Error Reporting event by calling the dated
            # bond calculator with a missing maturity.
            if re.search(r'\bperpetual\b|\bperp\.?\b', instrument, re.IGNORECASE):
                logger.warning(
                    "Bond duration not applicable for perpetual instrument "
                    f"(symbol={row.get('Symbol')!r}, "
                    f"financial_instrument={instrument!r})"
                )
                return None

            logger.error(
                "Bond duration calculation skipped because maturity is missing "
                f"(symbol={row.get('Symbol')!r}, "
                f"financial_instrument={instrument!r}, "
                f"company_name={row.get('Company Name')!r}, "
                f"coupon={row.get('Coupon')!r}, price={price!r}, "
                f"payment_frequency={row.get('Payment Frequency')!r}, "
                f"frequency={frequency!r})"
            )

        return get_bond_duration(maturity_date, coupon_rate, price, frequency)

    df['Duration'] = df.apply(calculate_bond_duration, axis=1)

    perpetual_rows = (
        df['Maturity'].isna()
        & df['Financial Instrument'].astype(str).str.contains(
            r'\bperpetual\b|\bperp\.?\b', case=False, regex=True, na=False
        )
    )
    duration_not_applicable = int(perpetual_rows.sum())
    missing_price_rows = df['Price'].isna() & df['Duration'].isna() & ~perpetual_rows
    missing_price_count = int(missing_price_rows.sum())
    if missing_price_count:
        logger.warning(f"Bond duration unavailable for {missing_price_count} of {len(df)} rows because price is missing; values were left blank.")
    duration_failures = int(df['Duration'].isna().sum()) - duration_not_applicable - missing_price_count
    if duration_failures:
        logger.error(
            f"Bond duration calculation failed for {duration_failures} of {len(df)} rows; "
            "failed values were left blank."
        )
    
    # Create new columns for Moody's and S&P ratings
    df['Moodys'], df['SP'] = zip(*df['Ratings'].apply(extract_rating_from_text))
    df['Moodys'] = df['Moodys'].apply(clean_rating_text)
    df['SP'] = df['SP'].apply(clean_rating_text)

    # Extract first chars before space from Financial Instrument column
    df['Issuer'] = df['Financial Instrument'].str.split().str[0]

    #Calculate years to maturity
    today = pd.Timestamp.today()
    df['Years to Maturity'] = df.apply(lambda row: get_years_to_date(today, row['Maturity']), axis=1)
    df['YTM'] = df.apply(lambda row: get_bond_ytm(row['Price'], row['Coupon'], row['Years to Maturity']), axis=1)

    def get_rating_level(rating):
        """
        Get the level for a single rating from the ratings dictionary.
        Returns None if rating is not found.
        """
        if pd.isna(rating) or rating not in ratings:
            return None
        return ratings[rating]["Level"]

    # Get levels for both SP and Moodys ratings
    df['SP_Level'] = df['SP'].apply(get_rating_level)
    df['Moodys_Level'] = df['Moodys'].apply(get_rating_level)

    # Coerce to numeric before row-wise max to avoid float/string comparison errors.
    level_columns = ['SP_Level', 'Moodys_Level']
    df[level_columns] = df[level_columns].apply(pd.to_numeric, errors='coerce')

    # Get the lowest (highest number) level between SP and Moodys
    df['Rating Level'] = df[level_columns].max(axis=1)

    # Drop the temporary columns
    df = df.drop(['SP_Level', 'Moodys_Level'], axis=1)

    # Create S&P Equivalent column by mapping Rating Level to S&P rating
    def get_sp_equivalent(level):
        """
        Get the S&P equivalent rating for a given level from the ratings dictionary.
        Returns None if level is not found.
        """
        if pd.isna(level):
            return None
        
        # Find the first rating entry that matches the level
        for rating, info in ratings.items():
            if info["Level"] == level:# and info["Source"] == "S&P":
                return rating
        return None

    df['S&P Equivalent'] = df['Rating Level'].apply(get_sp_equivalent)

    return df

"""
CONFIGS
"""
market_data_report_configs = [
    {
        'name': 'bonds_snapshot',
        'pipeline': 'market_data',
        'backup_folder_id': '1luTnQ1qRDNWLrqjMan-kF_eMgH16R-J9',
        'flex': False,
        'backup_name': 'bonds_snapshot' + '_' + today_date + '.csv',
        'extract_func': extract_bond_snapshot,
        'transform_func': None,
        'output_filename': 'ibkr_bonds_snapshot.csv'
    },
    {
        'name': 'ust_bonds_snapshot',
        'pipeline': 'market_data',
        'backup_folder_id': '1luTnQ1qRDNWLrqjMan-kF_eMgH16R-J9',
        'flex': False,
        'backup_name': 'ust_bonds_snapshot' + '_' + today_date + '.csv',
        'extract_func': extract_ust_bond_snapshot,
        'transform_func': process_bonds,
        'output_filename': 'ibkr_ust_bonds_snapshot.csv'
    },
    {
        'name': 'stocks_snapshot',
        'pipeline': 'market_data',
        'backup_folder_id': '1eo9yhD76i2oDf2UhE-GgVRyMsisf6iZO',
        'flex': False,
        'backup_name': 'stock' + '_' + today_date + '.csv',
        'extract_func': extract_stock_snapshot,
        'transform_func': None,
        'output_filename': 'ibkr_stocks_snapshot.csv'
    },
    {
        'name': 'etfs_snapshot',
        'pipeline': 'market_data',
        'backup_folder_id': '1eo9yhD76i2oDf2UhE-GgVRyMsisf6iZO',
        'flex': False,
        'backup_name': 'etfs_snapshot' + '_' + today_date + '.csv',
        'extract_func': extract_etf_snapshot,
        'transform_func': None,
        'output_filename': 'ibkr_etfs_snapshot.csv'
    }
]

clients_report_configs = [
    {
        'name': 'compliance_tasks',
        'pipeline': 'clients',
        'backup_folder_id': '1u0IUkD7-lBUy9uhgHD-5xzw3l8OePJdE',
        'flex': False,
        'backup_name': 'compliance_tasks_' + today_date + '.csv',
        'batch_name': 'compliance_tasks.csv',
        'extract_func': None,
        'transform_func': None,
        'output_filename': 'ibkr_compliance_tasks.csv',
        'compatibility_output_filename': 'ibkr_compliance_tasks.json',
    },
    {
        'name': 'account_details',
        'pipeline': 'clients',
        'backup_folder_id': '1YCOsFGAb3fZvKbFDBGK6wpjT1S-NIK98',
        'flex': False,
        'backup_name': 'account_details' + '_' + yesterday_date + '.json',
        'extract_func': extract_account_details_backup,
        'transform_func': None,
        'output_filename': 'ibkr_account_details.json'
    },
    {
        'name': 'pending_tasks',
        'pipeline': 'clients',
        'backup_folder_id': '1u0IUkD7-lBUy9uhgHD-5xzw3l8OePJdE',
        'flex': False,
        'backup_name': 'pending_tasks_' + today_date + '.csv',
        'extract_func': extract_task_backup,
        'transform_func': None,
        'task_type': 'pending',
        'output_filename': 'ibkr_pending_tasks.csv',
    },
    {
        'name': 'registration_tasks',
        'pipeline': 'clients',
        'backup_folder_id': '1u0IUkD7-lBUy9uhgHD-5xzw3l8OePJdE',
        'flex': False,
        'backup_name': 'registration_tasks_' + today_date + '.csv',
        'extract_func': extract_task_backup,
        'transform_func': None,
        'task_type': 'registration',
        'output_filename': 'ibkr_registration_tasks.csv',
    },
    {
        'name': 'clients',
        'pipeline': 'clients',
        'backup_folder_id': '1FNcbWNptK-A5IhmLws-R2Htl85OSFrIn',
        'flex': False,
        'backup_name': 'clients' + ' ' + today_date +  ' ' + 'agmtech212.xls',
        'batch_name': 'clients.xls',
        'extract_func': None,
        'transform_func': None,
        'output_filename': 'ibkr_clients.csv'
    },
    {
        'name': '742588',
        'pipeline': 'clients',
        'backup_folder_id': '1JL4__mr1XgOtnesYihHo-netWKMIGMet',
        'flex': True,
        'backup_name': '742588' + '_' + yesterday_date + '.csv',
        'extract_func': extract_flex_query,
        'transform_func': process_open_positions_template,
        'output_filename': 'ibkr_open_positions_template.csv',
    },
    {
        'name': '734782',
        'pipeline': 'clients',
        'backup_folder_id': '1WgYA-Q9mnPYrbbLfYLuJZwUIWBYjiD4c',
        'flex': True,
        'backup_name': '734782' + '_' + yesterday_date + '.csv',
        'extract_func': extract_flex_query,
        'transform_func': None,
        'output_filename': 'ibkr_nav_in_base.csv'
    },
    {
        'name': '732383',
        'pipeline': 'clients',
        'backup_folder_id': '1OnSEo8B2VUF5u-VkhtzZVIzx6ABe_YB7',
        'flex': True,
        'backup_name': '732383' + '_' + first_date + '_' + yesterday_date + '.csv',
        'extract_func': extract_flex_query,
        'transform_func': None,
        'output_filename': 'ibkr_client_fees.csv'
    },
    {
        'name': '794867',
        'pipeline': 'clients',
        'backup_folder_id': '1ZCJfH2hxvMLuP470HMa-D33_R_l-Lhtx',
        'flex': True,
        'backup_name': '794867' + '_' + first_date + '_' + yesterday_date + '.csv',
        'extract_func': extract_flex_query,
        'transform_func': None,
        'output_filename': 'ibkr_deposits_withdrawals.csv'
    },
    {
        'name': 'ofac_sdn_list',
        'pipeline': 'clients',
        'backup_folder_id': '13W9sXMbFvWtXPsEy6FiZJrQDHV3WYDD6',
        'flex': False,
        'backup_name': 'ofac_sdn_list' + '_' + today_date + '.csv',
        'extract_func': extract_ofac_sdn_list,
        'transform_func': None,
        'output_filename': 'ofac_sdn_list.csv'
    },
    {
        'name': 'uk_sanctions_list',
        'pipeline': 'clients',
        'backup_folder_id': '1-57AG_nFE2elzOygdc7PGqdB4Y9k_7h6',
        'flex': False,
        'backup_name': 'uk_sanctions_list' + '_' + today_date + '.csv',
        'extract_func': extract_uk_sanctions_list,
        'transform_func': None,
        'output_filename': 'uk_sanctions_list.csv',
        'raw_passthrough': True
    },
    {
        'name': 'un_sanctions_list',
        'pipeline': 'clients',
        'backup_folder_id': '1AwTRSLSi0D3kzyhFx9Be53ugvo7uJgpd',
        'flex': False,
        'backup_name': 'un_sanctions_list' + '_' + today_date + '.csv',
        'extract_func': extract_un_sanctions_list,
        'transform_func': None,
        'output_filename': 'un_sanctions_list.csv',
        'raw_passthrough': True
    }
]

clients_etl = {
    'name': 'clients',
    'files': clients_report_configs,
}

market_data_etl = {
    'name': 'market_data',
    'files': market_data_report_configs,
}

ETL_CONFIGS = [clients_etl, market_data_etl]

"""
HELPER FUNCTIONS
"""

def _resolve_pipeline_reports(etl_config):
    if etl_config is None:
        return []
    return etl_config.get('files', [])


def _runtime_etl_config(etl_config, now=None):
    """Return a config with date-based names evaluated at pipeline start.

    The module-level configs are templates.  Previously their dates were
    calculated during import, so a long-lived API worker reused an old date
    for later ETL runs and produced duplicate snapshot names.
    """
    if etl_config is None:
        return None

    runtime_config = deepcopy(etl_config)
    runtime_time = now or datetime.now(cst)
    runtime_today = runtime_time.strftime('%Y%m%d%H%M')
    runtime_yesterday = (runtime_time - BDay(1)).strftime('%Y%m%d')
    runtime_first = runtime_time.replace(day=1).strftime('%Y%m%d')

    for file_config in runtime_config.get('files', []):
        file_config.pop('_task_extracted_source', None)
        file_config.pop('_extract_failure', None)
        file_config.pop('_details_extracted_source', None)
        file_config.pop('_manual_input_error', None)
        file_config.pop('_extracted_source', None)
        file_config.pop('_session_recoveries', None)
        file_config.pop('_session_failures', None)
        backup_name = file_config.get('backup_name')
        if not backup_name:
            continue
        # Replace template values through sentinels first.  This avoids a
        # second substitution rewriting the date portion of a newly generated
        # value (for example, replacing yesterday's YYYYMMDD inside today's
        # YYYYMMDDHHMM filename).
        file_config['backup_name'] = (
            backup_name
            .replace(today_date, '__ETL_TODAY__')
            .replace(yesterday_date, '__ETL_YESTERDAY__')
            .replace(first_date, '__ETL_FIRST__')
            .replace('__ETL_TODAY__', runtime_today)
            .replace('__ETL_YESTERDAY__', runtime_yesterday)
            .replace('__ETL_FIRST__', runtime_first)
        )
    return runtime_config

def _get_etl_config_by_name(pipeline_name, etl_configs=None):
    if etl_configs is None:
        etl_configs = ETL_CONFIGS

    for etl_config in etl_configs:
        if etl_config.get('name') == pipeline_name:
            return _runtime_etl_config(etl_config)

    return None

def _get_file_config(file_name, etl_configs=None):
    if etl_configs is None:
        etl_configs = ETL_CONFIGS

    for etl_config in etl_configs:
        for file_config in etl_config.get('files', []):
            if file_config.get('name') == file_name:
                return file_config

    return None

def _run_steps(steps):
    stage_overview = {}
    for step in steps:
        step_name = step['name']
        try:
            stage_overview[step_name] = step['fn']()
        except Exception as e:
            logger.error(f'Error in {step_name} stage: {e}')
            stage_overview[step_name] = {'status': 'failed', 'error': str(e)}

    failed_stages = [name for name, value in stage_overview.items() if value.get('status') != 'success']
    overall_status = 'success' if not failed_stages else 'partial'
    return {
        'status': overall_status,
        'overview': stage_overview
    }

# Process bonds helper functions

def get_bond_price_cluster(price):
    """
    Returns the price cluster label for a given bond price.
    
    Args:
        price (float): Bond price
        
    Returns:
        str: Price cluster label ('Deep Discount', 'Discount', 'Par', 'Premium', or 'High Premium')
    """
    # Define same bins and labels as cluster_bonds_by_price
    bins = [0, 70, 95, 105, 120, float('inf')]
    labels = ['Deep Discount', 'Discount', 'Par', 'Premium', 'High Premium']
    
    # Find which bin the price falls into
    for i in range(len(bins)-1):
        if bins[i] <= price < bins[i+1]:
            return labels[i]
            
    return None  # Return None if price doesn't fall in any bin

def get_first_valid_price(ask, bid, last):
    """
    Returns the first valid price from bid, ask, or last price in that order.
    Returns None if no valid price is found.
    """
    
    if pd.notnull(ask) and ask != 0:
        return ask
    elif pd.notnull(bid) and bid != 0:
        return bid
    elif pd.notnull(last) and last != 0:
        return last
    else:
        return None

def get_size_preasure(BID_size, ASK_size):

    try:
        size_preasure = BID_size - ASK_size
        return size_preasure
    except Exception as e:
        return None

def get_current_yield(coupon, last, ask, bid):
    """
    Calculate current yield using first available price (Last, Ask, or Bid)
    
    Args:
        coupon (float): Bond coupon rate
        last (float): Last traded price
        ask (float): Ask price
        bid (float): Bid price
        
    Returns:
        float: Current yield or None if no valid price available
    """

    if coupon is None or coupon == 0 or not isinstance(coupon, (int, float)):
        return None
    else:
        if pd.notnull(last) and last != 0:
            return coupon / last
        elif pd.notnull(ask) and ask != 0:
            return coupon / ask
        elif pd.notnull(bid) and bid != 0:
            return coupon / bid
        else:
            return None

def get_bond_duration(maturity_date, coupon_rate, price, frequency):
    
    """
    Calculate the Macaulay Duration for a bond
    
    Args:
        maturity_date: The maturity date of the bond (datetime.date)
        coupon_rate: Annual coupon rate as decimal (e.g. 0.05 for 5%)
        price: Clean price of the bond as percentage of par (e.g. 100 for par)
        frequency: Number of coupon payments per year (default=2 for semi-annual)
        
    Returns:
        duration: Macaulay Duration in years
    """

    if pd.isna(price):
        logger.warning("Bond duration unavailable because price is missing "
                       f"(maturity_date={maturity_date!r}, coupon_rate={coupon_rate!r}, price={price!r}, frequency={frequency!r})")
        return None

    try:
        # Default to semi-annual frequency if not provided because it's the most common frequency.
        if frequency is None or pd.isna(frequency) or frequency <= 0:
            frequency = 2

        if pd.isna(maturity_date):
            raise ValueError("maturity_date is missing")
        if pd.isna(coupon_rate) or pd.isna(price):
            raise ValueError(
                f"coupon_rate or price is missing (coupon_rate={coupon_rate!r}, price={price!r})"
            )
        if price <= 0:
            raise ValueError(f"price must be positive, got {price!r}")

        # pandas Timestamp is datetime-compatible, but datetime is imported as
        # the class (not the datetime module). Normalize all supported inputs
        # through pandas instead of accessing the nonexistent datetime.datetime.
        maturity_date = pd.Timestamp(maturity_date).date()
        today = datetime.now().date()
        
        # Time to maturity in years
        t = (maturity_date - today).days / 360.0

        if t <= 0:
            return 0

        # Convert annual rates to per-period rates
        period_coupon = coupon_rate / frequency

        periods = max(1, int(t * frequency))  # Ensure at least 1 period
        r = ( ( coupon_rate * 100 ) / price) / frequency

        # Calculate present value of each cash flow
        pv_factors = [(1 + r) ** (-i) for i in range(1, periods + 1)]
        cash_flows = [period_coupon * 100] * periods
        cash_flows[-1] += 100  # Add principal repayment at maturity
        
        # Calculate weighted present values
        weighted_pvs = [cf * pvf * (i/frequency) for i, (cf, pvf) in enumerate(zip(cash_flows, pv_factors), 1)]
        
        # Macaulay Duration formula
        duration = sum(weighted_pvs) / price

    except Exception:
        # Keep the row-level ETL running, but make the failure visible in logs
        # and preserve it as missing data rather than a valid duration of zero.
        logger.exception(
            "Bond duration calculation failed "
            f"(maturity_date={maturity_date!r}, coupon_rate={coupon_rate!r}, "
            f"price={price!r}, frequency={frequency!r})"
        )
        return None

    return duration

def get_payment_frequency_from_text(frequency_text):
    """
    Convert payment frequency text to number of payments per year.
    
    Args:
        frequency_text (str): Payment frequency text (e.g., 'Semi-Annual', 'Quarterly', 'Annual')
        
    Returns:
        int: Number of payments per year (e.g., 2 for Semi-Annual, 4 for Quarterly, 1 for Annual)
    """
    if pd.isna(frequency_text):
        return None
        
    frequency_text = str(frequency_text).lower().strip()
    
    # Common frequency mappings
    frequency_map = {
        'annual': 1,
        'semi-annual': 2,
        'semi annual': 2,
        'quarterly': 4,
        'monthly': 12,
        'zero': 0,
        'zero coupon': 0
    }
    
    # Try exact match first
    if frequency_text in frequency_map:
        return frequency_map[frequency_text]
        
    # Try partial matches
    for key, value in frequency_map.items():
        if key in frequency_text:
            return value
            
    # Default to semi-annual if no match found (most common for bonds)
    return 2

def get_bond_ytm(price, coupon, years_to_maturity):
    try:
        # Use the first available price (Last, Ask, or Bid)
        price = price if pd.notnull(price) else None
                
        if price is None or years_to_maturity == 0:
            return None
            
        numerator = coupon + ((100 - price) / years_to_maturity)
        denominator = (100 + price) / 2
        
        return numerator / denominator
    except:
        return None

def get_years_to_date(start_date, end_date):
    """
    Calculate years to maturity from today to a given maturity date.
    
    Args:
        maturity_date (datetime): The maturity date of the bond
        
    Returns:
        float: Number of years to maturity, or None if invalid input
    """
    try:
        if pd.isna(end_date):
            return None
            
        years = (end_date - start_date).total_seconds() / (365.25 * 24 * 60 * 60)
        return years if years > 0 else None
        
    except:
        return None

def extract_rating_from_text(rating_text):
    """
    Extract rating information from text in formats like:
    - 'CAA3/CCC+ (MOODY/SP)' for dual ratings
    - 'CAA3 (MOODY)' for single rating
    Returns a tuple of (moody_rating, sp_rating)
    """
    rating_text = str(rating_text)
    
    # Find position of '('
    open_paren_pos = rating_text.find('(')
    if open_paren_pos == -1:
        return None, None
        
    # Get the rating and agency parts
    rating_part = rating_text[:open_paren_pos].strip()
    agency_part = rating_text[open_paren_pos+1:-1].strip()
    
    # Initialize ratings
    moody_rating = None
    sp_rating = None
    
    # Check if it's a dual rating format
    if '/' in rating_part and '/' in agency_part:
        ratings = rating_part.split('/')
        agencies = agency_part.split('/')
        
        if len(ratings) == 2 and len(agencies) == 2:
            for rating, agency in zip(ratings, agencies):
                if 'MOODY' in agency.upper():
                    moody_rating = rating.strip()
                elif 'SP' in agency.upper():
                    sp_rating = rating.strip()
    else:
        # Single rating format
        if 'MOODY' in agency_part.upper():
            moody_rating = rating_part.strip()
        elif 'SP' in agency_part.upper():
            sp_rating = rating_part.strip()
            
    return moody_rating, sp_rating

def clean_rating_text(text):
    # Handle None or non-string inputs
    if text is None or not isinstance(text, str):
        return None
        
    # Create new text keeping only characters from chars list
    chars = ['A','a','B','b','C','1','2','3','/','-','+']

    new_text = ''.join(c for c in text if c in chars)
    new_text = new_text.strip()
    return new_text
