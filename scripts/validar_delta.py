"""Confere se todas as tabelas do data lake no MinIO estão em Delta Lake.

Para cada tabela das camadas bronze, silver e gold roda DESCRIBE DETAIL e
DESCRIBE HISTORY e imprime o formato, a versão atual, o número de arquivos, as
colunas de partição e a quantidade de linhas. Falha (exit code 1) se alguma
tabela não existir ou não for Delta.

Na Gold, confere a OBT e a tabela com o histórico dos veículos.
No Airflow é a task "validacao_delta_lake", a última da DAG pipeline_acidentes_prf.

Execução (de dentro do WSL/Ubuntu, na pasta do projeto):
    docker exec ed-spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 /opt/spark-apps/validar_delta.py
"""
from pyspark.sql import SparkSession

from lake_utils import e_tabela_delta
from postgres_para_landing import TABELAS as TABELAS_BRONZE

TABELAS = (
    [f"s3a://bronze/prf/{t}" for t in TABELAS_BRONZE]
    + [f"s3a://silver/prf/{t}" for t in ("acidente", "veiculo", "envolvido")]
    + ["s3a://gold/prf/obt_acidentes", "s3a://gold/prf/dim_veiculo"]
)


def main():
    spark = SparkSession.builder.appName("validar_delta").getOrCreate()

    problemas = []
    for caminho in TABELAS:
        if not e_tabela_delta(spark, caminho):
            print(f"[delta] NÃO É DELTA  {caminho}")
            problemas.append(caminho)
            continue

        detalhe = spark.sql(f"DESCRIBE DETAIL delta.`{caminho}`").first()
        ultima = spark.sql(f"DESCRIBE HISTORY delta.`{caminho}` LIMIT 1").first()
        linhas = spark.read.format("delta").load(caminho).count()
        particoes = ",".join(detalhe["partitionColumns"]) or "-"
        print(f"[delta] ok  {caminho:<42} formato={detalhe['format']} versao={ultima['version']} "
              f"arquivos={detalhe['numFiles']} particao={particoes} linhas={linhas}")
        if detalhe["format"] != "delta":
            problemas.append(caminho)

    spark.stop()
    print(f"[delta] {len(TABELAS) - len(problemas)}/{len(TABELAS)} tabelas em Delta Lake")
    if problemas:
        raise SystemExit(f"Tabelas fora do formato Delta: {', '.join(problemas)}")


if __name__ == "__main__":
    main()
