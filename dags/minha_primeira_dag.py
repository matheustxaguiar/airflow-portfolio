from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

default_args = {
    'owner': 'usuario',
    'start_date': datetime(2024, 6, 1),
    'retries': 1
}

dag = DAG(
    'Minha_Primeira_DAG',
    default_args=default_args,
    description='Exemplo de uma primeira DAG no Airflow',
    schedule='@daily',
    catchup=False,
    tags=['Exemplo'],
)

def print_current_date():
    print(f'A data atual é: {datetime.now()}')

task_print_date = PythonOperator(
    task_id='print_current_date',
    python_callable=print_current_date,
    dag=dag,
)

task_print_date