import csv
import os
import time
from urllib.parse import urlsplit

import requests
import logging
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

#########################################################
#
#   Load Environment Variables / Ingestion Settings
#
#########################################################

# Credentials are stored in the Airflow connection named postgres.
# No credentials need to be placed in this file.
DATA_DIR = Path('/home/airflow/gcs/data')
POSTGRES_CONN_ID = 'postgres'
BATCH_SIZE = 1000
REFERENCES = {
    'raw_census_g01': '2016Census_G01_NSW_LGA.csv',
    'raw_census_g02': '2016Census_G02_NSW_LGA.csv',
    'raw_lga_code': 'NSW_LGA_CODE.csv',
    'raw_lga_suburb': 'NSW_LGA_SUBURB.csv',
}
ALLOWED_TABLES = set(REFERENCES) | {'raw_listings'}
METADATA = {'source_file', 'loaded_at', 'snapshot_month'}


#########################################################
#
#   DAG Settings
#
#########################################################

from airflow import DAG

dag_default_args = {
    'owner': 'data_engineering',
    # Fixed DAG activation date; it does not restrict source-data months.
    'start_date': datetime(2000, 1, 1, tzinfo=timezone.utc),
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
    'depends_on_past': False,
    'wait_for_downstream': False,
}

dag = DAG(
    dag_id='assignment3_bronze_load',
    description='Manually load one Airbnb month and optional references into PostgreSQL Bronze',
    default_args=dag_default_args,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=['bronze', 'ingestion'],
)


#########################################################
#
#   Custom Logics for Operator
#
#########################################################

from airflow.models import Variable
from airflow.exceptions import AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook


def run_options(context):
    """Read explicit run configuration, falling back to the bronze_load_config Variable."""
    run_conf = (context.get('dag_run').conf or {}) if context.get('dag_run') else {}
    if not isinstance(run_conf, dict):
        raise ValueError('Trigger configuration must be a JSON object')
    # Read at task runtime, not when the scheduler imports this file.
    if 'month' in run_conf and 'load_references' in run_conf:
        conf = run_conf
    else:
        settings = Variable.get('bronze_load_config', default_var='{}', deserialize_json=True)
        if not isinstance(settings, dict):
            raise ValueError('bronze_load_config must contain a JSON object')
        conf = {**settings, **run_conf}
    month = conf.get('month')
    if month is None:
        raise ValueError('Set month (YYYY-MM) in bronze_load_config or the trigger configuration')
    if not isinstance(month, str):
        raise ValueError('month must be YYYY-MM, for example 2020-05')
    try:
        snapshot_month = date.fromisoformat(month + '-01')
    except ValueError as exc:
        raise ValueError('month must be YYYY-MM, for example 2020-05') from exc
    if month != f'{snapshot_month.year:04d}-{snapshot_month.month:02d}':
        raise ValueError('month must use zero-padded YYYY-MM format')
    load_references = conf.get('load_references', True)
    if not isinstance(load_references, bool):
        raise ValueError('load_references must be a JSON boolean: true or false')
    return snapshot_month, load_references


def find_file(filename):
    """Resolve a unique basename beneath Composer's synchronized data folder."""
    matches = sorted(p for p in DATA_DIR.rglob(filename) if p.is_file())
    if len(matches) != 1:
        raise FileNotFoundError(
            f'Expected exactly one {filename} under {DATA_DIR}; found {len(matches)}. '
            'Check the Composer environment bucket data/ folder and synchronization.'
        )
    return matches[0]


def quote_identifier(value):
    return '"' + value.replace('"', '""') + '"'


def inspect_header(header, expected, table):
    """Validate file structure, without cleaning or deduplicating source rows."""
    names = [h.strip().lower() for h in header]
    positions = [i for i, name in enumerate(names) if name]
    selected = [names[i] for i in positions]
    if len(selected) != len(set(selected)) or set(selected) != set(expected):
        raise ValueError(f'{table}: CSV columns do not match database source columns')
    blank_positions = [i for i, name in enumerate(names) if not name]
    if blank_positions and table != 'raw_lga_suburb':
        raise ValueError(f'{table}: unexpected unnamed CSV columns')
    return selected, positions, blank_positions


def load_csv(table, path, snapshot_month=None):
    """Replace one month/reference atomically; rollback preserves old data on failure."""
    if table not in ALLOWED_TABLES:
        raise ValueError('Unsupported target table')
    if table == 'raw_listings' and snapshot_month is None:
        raise ValueError('A listing load requires snapshot_month')
    source_file = path.relative_to(DATA_DIR).as_posix()
    conn = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
    try:
        conn.autocommit = False
        with conn.cursor() as cursor, path.open(encoding='utf-8-sig', newline='') as stream:
            # Serializes cooperating loads of the same table, including manual task retries.
            cursor.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', ('bronze.' + table,))
            cursor.execute(
                'SELECT column_name FROM information_schema.columns '
                'WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position',
                ('bronze', table),
            )
            db_columns = [row[0] for row in cursor.fetchall()]
            required = {'source_file', 'loaded_at'}
            if table == 'raw_listings':
                required.add('snapshot_month')
            if not required.issubset(db_columns):
                raise ValueError(f'bronze.{table}: run part_1.sql in the connection database first')
            reader = csv.reader(stream)
            header = next(reader, None)
            if header is None:
                raise ValueError(f'{source_file}: file is empty')
            columns, positions, blanks = inspect_header(
                header, [c for c in db_columns if c not in METADATA], table
            )
            target = '"bronze".' + quote_identifier(table)
            if table == 'raw_listings':
                cursor.execute(f'DELETE FROM {target} WHERE snapshot_month = %s', (snapshot_month,))
            else:
                cursor.execute(f'DELETE FROM {target}')
            insert_columns = columns + ['source_file']
            if table == 'raw_listings':
                insert_columns.append('snapshot_month')
            statement = (
                f'INSERT INTO {target} (' + ', '.join(map(quote_identifier, insert_columns))
                + ') VALUES (' + ', '.join(['%s'] * len(insert_columns)) + ')'
            )
            batch, count = [], 0
            for line_number, row in enumerate(reader, start=2):
                if not row:  # Ignore entirely blank physical records.
                    continue
                if len(row) != len(header):
                    raise ValueError(f'{source_file}, record {line_number}: incorrect field count')
                if any(row[i] for i in blanks):
                    raise ValueError(f'{source_file}, record {line_number}: nonempty unnamed field')
                values = [row[i] for i in positions] + [source_file]
                if table == 'raw_listings':
                    values.append(snapshot_month)
                batch.append(tuple(values))
                count += 1
                if len(batch) >= BATCH_SIZE:
                    cursor.executemany(statement, batch)
                    batch.clear()
            if batch:
                cursor.executemany(statement, batch)
            if count == 0:
                raise ValueError(f'{source_file}: no data rows; replacement cancelled')
            conn.commit()
        logging.info('Loaded %s rows from %s into bronze.%s; month=%s',
                     count, source_file, table, snapshot_month)
        return count
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def load_reference(table, **context):
    _, enabled = run_options(context)
    if not enabled:
        raise AirflowSkipException('Reference reload disabled for this run')
    return load_csv(table, find_file(REFERENCES[table]))


def load_listings(**context):
    month, _ = run_options(context)
    return load_csv('raw_listings', find_file(f'{month.month:02d}_{month.year:04d}.csv'), month)


def run_dbt_cloud_job(**context):
    """Trigger the configured dbt job once and wait up to one hour for completion."""
    # Read runtime settings from Airflow Variables, or same-named environment values.
    settings = {}
    for key in ('DBT_CLOUD_ACCOUNTID', 'DBT_CLOUD_API_TOKEN',
                'DBT_CLOUD_JOBID', 'DBT_CLOUD_URL'):
        value = Variable.get(key, default_var=None)
        if value is None:
            value = os.environ.get(key)
        if not value or not isinstance(value, str):
            raise ValueError(f'Set {key} in Airflow Variables or worker environment')
        settings[key] = value.strip()

    # Prevent the API token from appearing in standard Airflow logs.
    from airflow.utils.log.secrets_masker import mask_secret
    token = settings['DBT_CLOUD_API_TOKEN']
    mask_secret(token)
    account_id = settings['DBT_CLOUD_ACCOUNTID']
    job_id = settings['DBT_CLOUD_JOBID']
    if not account_id.isdigit() or not job_id.isdigit():
        raise ValueError('dbt account and job IDs must be numeric')

    # Accept the tenant access URL, with or without its https:// prefix.
    access_url = settings['DBT_CLOUD_URL']
    if '://' not in access_url:
        access_url = 'https://' + access_url
    parsed = urlsplit(access_url)
    if parsed.scheme != 'https' or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError('DBT_CLOUD_URL must be your HTTPS dbt tenant access URL')
    base_url = f'https://{parsed.netloc}/api/v2/accounts/{account_id}'
    headers = {'Authorization': f'Token {token}', 'Accept': 'application/json'}

    # Do not automatically retry POST: an ambiguous timeout may already have
    # launched a remote run. Inspect dbt run history before retrying manually.
    response = requests.post(
        f'{base_url}/jobs/{job_id}/run/', headers=headers,
        json={'cause': f"Airflow {context['dag_run'].run_id}: Bronze load completed"},
        timeout=(10, 60), allow_redirects=False,
    )
    if not 200 <= response.status_code < 300:
        raise RuntimeError(f'dbt trigger HTTP {response.status_code}; check URL, permissions and IDs')
    payload = response.json()
    if not payload.get('status', {}).get('is_success', False):
        raise RuntimeError('dbt API rejected the trigger; inspect the job in dbt Cloud')
    run_id = int(payload['data']['id'])
    context['ti'].xcom_push(key='dbt_cloud_run_id', value=run_id)
    logging.info('Triggered dbt job %s, run %s. Waiting for completion.', job_id, run_id)

    deadline = time.monotonic() + 3600
    while time.monotonic() < deadline:
        response = requests.get(
            f'{base_url}/runs/{run_id}/', headers=headers,
            timeout=(10, 60), allow_redirects=False,
        )
        if not 200 <= response.status_code < 300:
            raise RuntimeError(f'dbt status HTTP {response.status_code}; inspect remote run {run_id}')
        payload = response.json()
        if not payload.get('status', {}).get('is_success', False):
            raise RuntimeError(f'dbt status lookup failed; inspect remote run {run_id}')
        status = int(payload['data']['status'])
        if status == 10:
            logging.info('dbt run %s completed successfully.', run_id)
            return run_id
        if status in (20, 30):
            raise RuntimeError(f'dbt run {run_id} failed or was cancelled (status {status})')
        logging.info('dbt run %s is pending/running (status %s).', run_id, status)
        time.sleep(30)

    raise TimeoutError(
        f'dbt run {run_id} exceeded one hour. It may still be running remotely; '
        'check dbt before retrying or loading another month.'
    )


#########################################################
#
#   DAG Operator Setup
#
#########################################################

from airflow.operators.python import PythonOperator

census_g01_task = PythonOperator(
    task_id='load_raw_census_g01',
    python_callable=load_reference,
    op_kwargs={'table': 'raw_census_g01'},
    dag=dag,
)

census_g02_task = PythonOperator(
    task_id='load_raw_census_g02',
    python_callable=load_reference,
    op_kwargs={'table': 'raw_census_g02'},
    dag=dag,
)

lga_code_task = PythonOperator(
    task_id='load_raw_lga_code',
    python_callable=load_reference,
    op_kwargs={'table': 'raw_lga_code'},
    dag=dag,
)

lga_suburb_task = PythonOperator(
    task_id='load_raw_lga_suburb',
    python_callable=load_reference,
    op_kwargs={'table': 'raw_lga_suburb'},
    dag=dag,
)

listing_task = PythonOperator(
    task_id='load_listings',
    python_callable=load_listings,
    # Continue when references are intentionally skipped, but not when they fail.
    trigger_rule='none_failed',
    dag=dag,
)

# Reference tasks may run together; listings wait until they finish or are skipped.
[census_g01_task, census_g02_task, lga_code_task, lga_suburb_task] >> listing_task


# Runs only after listings load succeeds; job contains Silver -> snapshots -> Gold.
# No automatic retries: avoid launching duplicate remote runs after API timeouts.
dbt_task = PythonOperator(
    task_id='run_dbt_cloud_job',
    python_callable=run_dbt_cloud_job,
    retries=0,
    execution_timeout=timedelta(minutes=75),
    dag=dag,
)

listing_task >> dbt_task
