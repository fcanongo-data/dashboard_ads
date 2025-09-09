import pandas as pd
import numpy as np
import os
from dotenv import load_dotenv
from google.cloud import storage, bigquery
from prophet import Prophet
load_dotenv('pass.env')

os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = os.getenv('GOOGLE_CREDENTIAL')

bucket_name = os.getenv('BUCKET_ID')
project_id = os.getenv('PROJECT_ID')
dataset_id = os.getenv('DATASET_ID')

client_storage = storage.Client()
bucket = client_storage.bucket(bucket_name)
bq_client = bigquery.Client()
file = 'GoogleAds_DataAnalytics_Sales_Uncleaned.csv'

# funcion para cargar datos
def load_data(archivo):
    df = pd.read_csv(archivo)
    return df

# funcion para subir datos a GCS
def upload_raw_data(df):
    blob = bucket.blob("raw_data/raw_campaigns_data.csv")
    blob.upload_from_string(df.to_csv(index=False), content_type='text/csv')
    print("Archivo cargado a GCS")

# funcion para limpiar y transformar datos
def clean_transform_data(df):
    df.columns = df.columns.str.lower()

    maping = {
        'DataAnalyticsCourse': 'Data Analytics Course',
        'Data Anlytics Corse': 'Data Analytics Corse',
        'Data Analytcis Course': 'Data Analytics Course',
        'Data Analytics Corse': 'Data Analytics Corse'
    }
    df['campaign_name'] = df['campaign_name'].map(maping)

    df['conversion rate'] = (df['conversions'] / df['clicks'] * 100)

    df['fecha_correcta'] = pd.NaT
    formatos = ['%Y-%m-%d', '%Y/%m/%d', '%d-%m-%Y']
    for fmt in formatos:
        df['fecha_correcta'] = df['fecha_correcta'].fillna(pd.to_datetime(df['ad_date'], format=fmt, errors='coerce'))
    df['ad_date'] = df['fecha_correcta']
    df = df.drop(columns=["fecha_correcta"])

    df.drop(['location'], axis=1, inplace=True)

    df['device'] = df['device'].str.lower()

    df.dropna(inplace=True)

    return df

# funcion para subir los datos procesados y limpios a GCS
def upload_clean_data(df):
    blob = bucket.blob("clean_data/clean_campaigns_data.csv")
    blob.upload_from_string(df.to_csv(index=False), content_type='text/csv')
    print("Archivo limpio cargado a GCS")

# funcion para crear dataset y tabla en BigQuery
def create_dataset_table_bq():
    dataset_ref = f"{project_id}.{dataset_id}"
    dataset = bigquery.Dataset(dataset_ref)
    dataset.location = 'US'
    bq_client.create_dataset(dataset, exists_ok=True)
    print(f"Dataset {dataset_id} creado o ya existe")

    blobs = bucket.list_blobs(prefix='clean_data/')
    for blob in blobs:
        if blob.name.endswith('.csv') and 'campaigns' in blob.name:
            table_id = blob.name.split('/')[-1].replace('.csv', '')
            uri = f"gs://{bucket_name}/{blob.name}"

            job_config = bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.CSV,
                skip_leading_rows=1,
                autodetect=True
            )
            load_job = bq_client.load_table_from_uri(uri, f"{dataset_id}.{table_id}", job_config=job_config)
            load_job.result()
            print(f"Tabla {table_id} lista en BigQuery")

# funcion para hacer pronostico con Prophet
def forecast_prophet(df, lista_campaña, lista_keyword):
    resultados = []
    for campaña in lista_campaña:
        for keyword in lista_keyword:
            df_seg = df[(df['campaign_name'] == campaña) & (df['keyword'] == keyword)].copy()
            df_seg['ad_date'] = pd.to_datetime(df_seg['ad_date'])
            df_prophet = df_seg[['ad_date', 'conversions']].rename(columns={'ad_date':'ds', 'conversions':'y'})
            df_seg = df_seg.rename(columns={'ad_date':'ds'})
            model = Prophet()
            model.fit(df_prophet)
            future = model.make_future_dataframe(periods=10, freq='D')
            forecast = model.predict(future)
            df_seg = pd.merge(df_seg, forecast[["ds","yhat","yhat_lower","yhat_upper"]], on='ds', how='outer')
            df_seg['campaign_name'] = df_seg['campaign_name'].fillna(campaña)
            df_seg['keyword'] = df_seg['keyword'].fillna(keyword)
            df_seg['conversions'] = df_seg['conversions'].fillna(0)
            resultados.append(df_seg)
    return pd.concat(resultados, ignore_index=True)

# funcion para subir los datos del pronostico a GCS
def subir_gcs(df):
    file_name = "forecast_prophet.csv"
    blob = bucket.blob(f"clean_data/{file_name}")
    df.to_csv(file_name, index=False)
    blob.upload_from_filename(file_name)
    os.remove(file_name)

# funcion para crear el dataset y tabla en BigQuery
def create_dataset_table_forecast():
    dataset_ref = f"{project_id}.{dataset_id}"
    dataset = bigquery.Dataset(dataset_ref)
    dataset.location = 'US'
    bq_client.create_dataset(dataset, exists_ok=True)
    print(f"Dataset {dataset_id} creado o ya existe")

    blobs = bucket.list_blobs(prefix='clean_data/')
    for blob in blobs:
        if blob.name.endswith('.csv') and 'forecast' in blob.name:
            table_id = blob.name.split('/')[-1].replace('.csv', '')
            uri = f"gs://{bucket_name}/{blob.name}"

            job_config = bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.CSV,
                skip_leading_rows=1,
                autodetect=True
            )
            load_job = bq_client.load_table_from_uri(uri, f"{dataset_id}.{table_id}", job_config=job_config)
            load_job.result()
            print(f"Tabla {table_id} lista en BigQuery")

# ---------- Solo ejecución vía Airflow ----------
try:
    from datetime import datetime, timedelta
    from airflow import DAG
    from airflow.operators.python import PythonOperator

    def _upload_raw_task(**kwargs):
        df_local = load_data(file)
        upload_raw_data(df_local)

    def _clean_and_upload_task(**kwargs):
        df_local = load_data(file)
        df_clean_local = clean_transform_data(df_local)
        upload_clean_data(df_clean_local)

    def _bq_clean_task(**kwargs):
        create_dataset_table_bq()

    def _forecast_and_upload_task(**kwargs):
        df_local = load_data(file)
        df_clean_local = clean_transform_data(df_local)
        df_prueba_local = df_clean_local.groupby(['campaign_name', 'keyword', 'ad_date'], as_index=False)['conversions'].sum()
        campaign_list_local = df_clean_local['campaign_name'].unique()
        keyword_list_local = df_clean_local['keyword'].unique()
        df_concat_local = forecast_prophet(df_prueba_local, campaign_list_local, keyword_list_local)
        subir_gcs(df_concat_local)

    def _bq_forecast_task(**kwargs):
        create_dataset_table_forecast()

    default_args = {
        "owner": "data-eng",
        "depends_on_past": False,
        "email_on_failure": False,
        "retries": 0,
        "retry_delay": timedelta(minutes=5),
    }

    with DAG(
        dag_id="googleads_pipeline_dag_single_file",
        description="Raw → Clean → GCS → BigQuery → Forecast (Prophet) → BigQuery",
        default_args=default_args,
        start_date=datetime(2025, 1, 1),
        schedule_interval=None,
        catchup=False,
        tags=["googleads", "gcs", "bigquery", "prophet"],
    ) as dag:

        t1 = PythonOperator(
            task_id="upload_raw_to_gcs",
            python_callable=_upload_raw_task
        )

        t2 = PythonOperator(
            task_id="clean_transform_and_upload_to_gcs",
            python_callable=_clean_and_upload_task
        )

        t3 = PythonOperator(
            task_id="create_bq_tables_for_clean",
            python_callable=_bq_clean_task
        )

        t4 = PythonOperator(
            task_id="forecast_with_prophet_and_upload_to_gcs",
            python_callable=_forecast_and_upload_task
        )

        t5 = PythonOperator(
            task_id="create_bq_tables_for_forecast",
            python_callable=_bq_forecast_task
        )

        t1 >> t2 >> t3 >> t4 >> t5

except Exception as _airflow_import_error:
    pass
