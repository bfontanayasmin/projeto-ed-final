"""DAG da pipeline do data lake de acidentes da PRF (arquitetura medalhão em Delta Lake).

    extracao_postgres_para_landing     Postgres (schema prf, 3FN) -> s3a://landing/prf/<tabela>/data_carga=<ds>/  (CSV)
            │
    ingestao_landing_para_bronze       landing (CSV) -> s3a://bronze/prf/<tabela>/  (Delta)
            │
    transformacao_bronze_para_silver   bronze -> s3a://silver/prf/{acidente,veiculo,envolvido}/
            │
    transformacao_silver_para_gold     silver -> s3a://gold/prf/obt_acidentes/  (OBT)
            │
    validacao_delta_lake               confere que as 22 tabelas do MinIO estão em Delta

A carga dos CSVs no Postgres fica fora do Airflow: ela roda sozinha na primeira
subida do container do Postgres (scripts/sql em /docker-entrypoint-initdb.d).

Cada task roda um job PySpark com spark-submit no container ed-spark-master,
em modo client contra o cluster spark://spark-master:7077. O Airflow fala com o
Docker pelo serviço docker-proxy (docker-socket-proxy), que só libera a API de
containers e exec. A saída do Spark aparece no log da task, e a task falha se o
spark-submit terminar com código diferente de 0.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator

SPARK_CONTAINER = "ed-spark-master"
SPARK_MASTER = "spark://spark-master:7077"
PASTA_JOBS = "/opt/spark-apps"


def spark_submit(script: str, args: list[str] | None = None) -> None:
    """Executa um job da pasta scripts/ no cluster Spark e repassa a saída ao log."""
    import docker  # vem com o provider apache-airflow-providers-docker da imagem oficial

    cliente = docker.from_env()  # DOCKER_HOST=tcp://docker-proxy:2375
    container = cliente.containers.get(SPARK_CONTAINER)
    comando = ["/opt/spark/bin/spark-submit", "--master", SPARK_MASTER, f"{PASTA_JOBS}/{script}", *(args or [])]
    print("Executando:", " ".join(comando))

    exec_id = cliente.api.exec_create(container.id, comando, workdir=PASTA_JOBS)
    resto = b""
    for pedaco in cliente.api.exec_start(exec_id, stream=True):
        resto += pedaco
        *linhas, resto = resto.split(b"\n")
        for linha in linhas:
            print(linha.decode("utf-8", errors="replace"))
    if resto:
        print(resto.decode("utf-8", errors="replace"))

    codigo = cliente.api.exec_inspect(exec_id)["ExitCode"]
    if codigo != 0:
        raise AirflowException(f"spark-submit {script} terminou com código {codigo}")


with DAG(
    dag_id="pipeline_acidentes_prf",
    description="Postgres -> landing (CSV) -> bronze -> silver -> gold (OBT) em Delta Lake no MinIO",
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "grupo-ed", "retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["prf", "medalhao", "landing", "delta", "spark"],
    doc_md=__doc__,
) as dag:
    # As duas tasks usam a data lógica da execução ({{ ds }}): a bronze lê
    # exatamente a pasta da landing que a extração acabou de gravar.
    extracao = PythonOperator(
        task_id="extracao_postgres_para_landing",
        python_callable=spark_submit,
        op_kwargs={"script": "postgres_para_landing.py", "args": ["--data-carga", "{{ ds }}"]},
        doc_md="Lê as 18 tabelas do schema prf via JDBC e grava cada uma em CSV na landing, "
               "em s3a://landing/prf/<tabela>/data_carga=<ds>/.",
    )

    bronze = PythonOperator(
        task_id="ingestao_landing_para_bronze",
        python_callable=spark_submit,
        op_kwargs={"script": "landing_para_bronze.py", "args": ["--data-carga", "{{ ds }}"]},
        doc_md="Lê os CSVs da landing com os tipos da origem e grava cada tabela em Delta na bronze.",
    )

    silver = PythonOperator(
        task_id="transformacao_bronze_para_silver",
        python_callable=spark_submit,
        op_kwargs={"script": "bronze_para_silver.py"},
        doc_md="Desnormaliza a bronze em 3 tabelas Delta (acidente, veiculo, envolvido), particionadas por ano.",
    )

    gold = PythonOperator(
        task_id="transformacao_silver_para_gold",
        python_callable=spark_submit,
        op_kwargs={"script": "silver_para_gold.py"},
        doc_md="Monta a OBT obt_acidentes em Delta e confere os totais contra a silver.",
    )

    validacao = PythonOperator(
        task_id="validacao_delta_lake",
        python_callable=spark_submit,
        op_kwargs={"script": "validar_delta.py"},
        doc_md="Roda DESCRIBE DETAIL/HISTORY nas 22 tabelas e falha se alguma não estiver em Delta.",
    )

    extracao >> bronze >> silver >> gold >> validacao
