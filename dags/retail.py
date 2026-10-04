import os
from datetime import datetime
from airflow.decorators import dag, task
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryCreateEmptyDatasetOperator
from airflow.models.baseoperator import chain
from astro import sql as aql
from astro.files import File
from astro.sql.table import Table, Metadata
from astro.constants import FileType
from include.dbt.cosmos_config import DBT_PROJECT_CONFIG, DBT_CONFIG, DBT_EXECUTION_CONFIG
from cosmos.airflow.task_group import DbtTaskGroup
from cosmos.constants import LoadMode
from cosmos.config import RenderConfig

GCP_PROJECT_ID = os.getenv('GCP_PROJECT_ID', 'aiflow-online-retail')
GCS_BUCKET = os.getenv('GCS_BUCKET', 'online_retail_tham')
BQ_DATASET = os.getenv('BQ_DATASET', 'retail')
GCP_CONN_ID = os.getenv('GCP_CONN_ID', 'gcp')

@dag(
    start_date=datetime(2023, 1, 2),
    schedule=None,
    catchup=False,
    tags=['retail', 'dbt', 'soda', 'bigquery'],
    default_args={'retries': 2},
)
def retail():
    create_retail_dataset = BigQueryCreateEmptyDatasetOperator(
        task_id='create_retail_dataset',
        dataset_id=BQ_DATASET,
        gcp_conn_id=GCP_CONN_ID,
    )

    upload_csv_to_gcs = LocalFilesystemToGCSOperator(
        task_id='upload_csv_to_gcs',
        src='/usr/local/airflow/include/data/online_retail.csv',
        dst='raw/online_retail.csv',
        bucket=GCS_BUCKET,
        gcp_conn_id=GCP_CONN_ID,
        mime_type='text/csv',
    )

    upload_country_to_gcs = LocalFilesystemToGCSOperator(
        task_id='upload_country_to_gcs',
        src='/usr/local/airflow/include/data/country.csv',
        dst='raw/country.csv',
        bucket=GCS_BUCKET,
        gcp_conn_id=GCP_CONN_ID,
        mime_type='text/csv',
    )

    gcs_to_raw = aql.load_file(
        task_id='gcs_to_raw',
        input_file=File(
            f'gs://{GCS_BUCKET}/raw/online_retail.csv',
            conn_id=GCP_CONN_ID,
            filetype=FileType.CSV,
        ),
        output_table=Table(
            name='raw_invoices',
            conn_id=GCP_CONN_ID,
            metadata=Metadata(schema=BQ_DATASET),
        ),
        use_native_support=False,
    )

    load_country = aql.load_file(
        task_id='load_country',
        input_file=File(
            f'gs://{GCS_BUCKET}/raw/country.csv',
            conn_id=GCP_CONN_ID,
            filetype=FileType.CSV,
        ),
        output_table=Table(
            name='country',
            conn_id=GCP_CONN_ID,
            metadata=Metadata(schema=BQ_DATASET),
        ),
        use_native_support=False,
    )

    @task.external_python(python='/usr/local/airflow/soda_venv/bin/python')
    def check_load(scan_name='check_load', checks_subpath='sources'):
        from include.soda.check_function import check
        return check(scan_name, checks_subpath)

    transform = DbtTaskGroup(
        group_id='transform',
        project_config=DBT_PROJECT_CONFIG,
        profile_config=DBT_CONFIG,
        execution_config=DBT_EXECUTION_CONFIG,
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            select=['path:models/transform'],
        ),
    )

    @task.external_python(python='/usr/local/airflow/soda_venv/bin/python')
    def check_transform(scan_name='check_transform', checks_subpath='transform'):
        from include.soda.check_function import check
        return check(scan_name, checks_subpath)

    report = DbtTaskGroup(
        group_id='report',
        project_config=DBT_PROJECT_CONFIG,
        profile_config=DBT_CONFIG,
        execution_config=DBT_EXECUTION_CONFIG,
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            select=['path:models/report'],
        ),
    )

    @task.external_python(python='/usr/local/airflow/soda_venv/bin/python')
    def check_report(scan_name='check_report', checks_subpath='report'):
        from include.soda.check_function import check
        return check(scan_name, checks_subpath)

    chain(
        create_retail_dataset,
        [upload_csv_to_gcs, upload_country_to_gcs],
        [gcs_to_raw, load_country],
        check_load(),
        transform,
        check_transform(),
        report,
        check_report(),
    )

retail()