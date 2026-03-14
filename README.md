# Airflow - Portfólio de Engenharia de Dados

Projeto de estudo e demonstração de pipelines de dados usando Apache Airflow 3.

## Tecnologias
- Apache Airflow 3.x
- Python 3.12

## Como executar

### Pré-requisitos
- Python 3.12+
- pip

### Instalação
```bash
python -m venv airflow_env
source airflow_env/bin/activate
pip install apache-airflow
```

### Iniciar o Airflow
```bash
airflow standalone
```
Acesse: http://localhost:8080

## DAGs disponíveis
| DAG | Descrição |
|-----|-----------|
| Minha_Primeira_DAG | Exemplo básico com PythonOperator |

