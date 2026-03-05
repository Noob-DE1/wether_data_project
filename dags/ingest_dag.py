from airflow.operators.python import python_vertualenv_operator
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.models import Variable as varables
from airflow import DAG
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
    'on_failure_callback': lambda context: print(f"Task {context['task_instance'].task_id} failed."),
    'on_success_callback': lambda context: print(f"Task {context['task_instance'].task_id} succeeded.")
}

DAG = DAG(
    dag_id='ingest_dag',
    default_args=default_args,
    schedule_interval='@daily',
    description='A DAG to ingest data from an API and store it in gcs.'
)

with DAG:

    def extract_api_data(key:str):
        url = "https://api.openweathermap.org/data/2.5/forecast"

        params = {
            "lat": 19.0760,
            "lon": 72.8777,
            "appid": key,
            "units": "metric"
        }

        response = requests.get(url, params=params)


        data = response.json()
        df = pd.DataFrame(data["list"])
        return df
    extract_task = python_vertualenv_operator.PythonVirtualenvOperator(
        task_id='extract_api_data',
        python_callable=extract_api_data,
        op_kwargs={'key': varables.get("OPENWEATHER_API_KEY")},
        requirements=['requests', 'pandas'],
        system_site_packages=True
    )

    def load_to_gcs(ds, **kwargs):
        ti = kwargs['ti']
        csv_data = ti.xcom_pull(task_ids='extract_api_data')
        hook = GCSHook()
        hook.upload(
            bucket_name='whether_data_api',
            object_name=f'weather_data_{ds}.csv',
            data=csv_data.to_csv(index=False),
            mime_type='text/csv'
        )

    load_task = PythonOperator(
        task_id='load_to_gcs',
        python_callable=load_to_gcs,
        op_kwargs={'ds': '{{ ds }}'}
    )


    trigger_next_dag = TriggerDagRunOperator(
        task_id='trigger_next_dag',
        trigger_dag_id='next_dag'
    )

    extract_task >> load_task >> trigger_next_dag

    