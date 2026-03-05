from airflow.operators.google_cloud.operators import DataprocBatchCreateOperator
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
    dag_id='transform_dag',
    default_args=default_args,
    schedule_interval='@daily',
    description='A DAG to transform data using Dataproc.'
)

with DAG:

    batch_id = f'weather-data-transform-{datetime.now().strftime("%Y%m%d%H%M%S")}'

    batch_details = {
        "pyspark_job": {
            "main_python_file_uri": "gs://whether_data_api/spark_jobs/transform_weather_data.py",
            "python_file_uri": [],
            "jar_file_uri": [],
            "args": []
        },

        "runtime_config": {
            "version": "2.0"
        },
        "environment_config": {
            "execution_config": {
                "service_account": "whether-api-data-service@project-a48dc085-0e8c-4a6e-9ca.iam.gserviceaccount.com",
                "network__uri": "default",
                "subnetwork_uri": "default"
            }
        },


    }

    pyspark_task = DataprocBatchCreateOperator(
        task_id='pyspark_transform_task',
        project_id='project-a48dc085-0e8c-4a6e-9ca',
        region='us-central1',
        batch=batch_details,
        batch_id=batch_id,
        gcp_conn_id='google_cloud_default',
    )
        
    

    pyspark_task

