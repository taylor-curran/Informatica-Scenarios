from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
import logging
import shutil
import os

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def transfer_file_to_dbfs(source_file, **context):
    try:
        source_dir = Variable.get("source_file_dir", default_var="/dbfs/source/")
        target_dir = Variable.get("target_file_dir", default_var="/dbfs/target/")
        
        source_path = os.path.join(source_dir, source_file)
        target_path = os.path.join(target_dir, source_file)
        
        logging.info(f"Transferring {source_path} to {target_path}")
        
        os.makedirs(os.path.dirname(target_path), exist_ok=True)
        
        shutil.copy2(source_path, target_path)
        
        logging.info(f"Successfully transferred {source_file}")
        
    except Exception as e:
        logging.error(f"Error transferring {source_file}: {str(e)}")
        raise

with DAG(
    'hr_pipeline_ingestion',
    default_args=default_args,
    description='HR Pipeline Data Ingestion - Transfer XML files to DBFS',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['hr', 'xml', 'ingestion'],
) as dag:
    
    transfer_employees = PythonOperator(
        task_id='transfer_employees_xml',
        python_callable=transfer_file_to_dbfs,
        op_kwargs={'source_file': 'employees.xml'},
    )
    
    transfer_hr = PythonOperator(
        task_id='transfer_hr_xml',
        python_callable=transfer_file_to_dbfs,
        op_kwargs={'source_file': 'hr.xml'},
    )
    
    [transfer_employees, transfer_hr]
