import datetime
# import airflow
from airflow import DAG
from airflow.decorators import task, dag
from airflow.operators.empty import EmptyOperator
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.providers.influxdb.hooks.influxdb import InfluxDBHook
from airflow.providers.influxdb.operators.influxdb import InfluxDBOperator

@task(task_id="task_influxdb")
def influxdb_create_bucket(data):

    bucket_name = 'anf-airflow'
    influxdb_hook = InfluxDBHook(conn_id="influxdb_from_anf")
    client = influxdb_hook.get_conn()
    backet_names = [bucket.name for bucket in client.buckets_api().find_buckets().buckets]

    if bucket_name in backet_names:
        print(f"Bucket {bucket_name} exists")
    else:
        
        influxdb_hook.create_bucket(bucket_name, "Bucket tp1 airflow connection",client.org)
@task(task_id="task_influxdb_write")
def influxdb_write(data):
    influxdb_hook = InfluxDBHook(conn_id="influxdb_from_anf")
    client = influxdb_hook.get_conn()
    influxdb_hook.write("anf-airflow", "s01", "datetime", data[1]["datetime"], "temp_air(degC)", str(data[1]["temperature"]), True)
    influxdb_hook.write("anf-airflow", "s01", "datetime", data[1]["datetime"], "humidite_air(%)", str(data[1]["humidite"]), True)
 
with DAG(
    dag_id="my_dag_name",
    start_date=datetime.datetime(2025, 10, 12),
    schedule="@daily",
):
    file_sensor = FileSensor(
        task_id="wait_for_file",
        filepath="/usr/local/airflow/include/data/s01.csv",
        poke_interval=30,     
        timeout=60 * 5,    
    )
    

    @task(task_id="task_get_data", multiple_outputs=True)
    def get_data(filepath):
        import pandas as pd
        df = pd.read_csv(filepath)
        final_data = df.to_dict(orient="records")
        data_dict = {f"{index}": record for index, record in enumerate(final_data)}
        return data_dict
    task_get_data = get_data(filepath=file_sensor.filepath)

    task_influxdb_bucket = influxdb_create_bucket(task_get_data)

    task_influxdb_write = influxdb_write.expand(data=task_get_data)
    task_influxdb_read = InfluxDBOperator(
                   task_id='task_influxdb_read',
                   influxdb_conn_id="influxdb_from_anf",
                   sql=f'from(bucket:"anf-airflow") |> range(start: -10m)',do_xcom_push=True )

    task_dag_success = EmptyOperator(
        task_id="task_dag_success")
    file_sensor >> task_get_data 
    [task_get_data, task_influxdb_bucket] >> task_influxdb_write >> task_influxdb_read >> task_dag_success