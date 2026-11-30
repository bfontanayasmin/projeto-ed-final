"""Leva as 18 tabelas da camada landing (CSV bruto) para a camada bronze do data
lake no MinIO, em Delta Lake.

Origem:  s3a://landing/prf/<tabela>/data_carga=<AAAA-MM-DD>/   (CSV + _schema.json)
Destino: s3a://bronze/prf/<tabela>/                            (tabela Delta: Parquet + _delta_log)

A bronze é uma cópia fiel da landing, com os tipos da origem restaurados pelo
_schema.json e duas colunas de controle:
  _data_carga    dia da extração que gerou a linha (a pasta data_carga= da landing)
  _ingerido_em   momento em que a linha entrou na bronze

Por padrão lê a carga mais recente de cada tabela. No Airflow é a task
"ingestao_landing_para_bronze" da DAG pipeline_acidentes_prf, que passa em
--data-carga a mesma data usada na extração.

Execução (de dentro do WSL/Ubuntu, na pasta do projeto):
    docker exec ed-spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 /opt/spark-apps/landing_para_bronze.py [--data-carga AAAA-MM-DD]
"""
import argparse
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lake_utils import gravar_delta, ler_csv_landing, listar_subpastas
from postgres_para_landing import LANDING, TABELAS, pasta_landing

PREFIXO = "data_carga="


def argumentos():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-carga", default=None,
                        help="dia da extração a ler, AAAA-MM-DD (padrão: a carga mais recente de cada tabela)")
    args = parser.parse_args()
    if args.data_carga:
        date.fromisoformat(args.data_carga)
    return args


def data_mais_recente(spark, tabela):
    cargas = [p[len(PREFIXO):] for p in listar_subpastas(spark, f"{LANDING}/{tabela}") if p.startswith(PREFIXO)]
    if not cargas:
        raise SystemExit(f"Nenhuma carga de prf.{tabela} na landing. Rode antes o postgres_para_landing.py")
    return max(cargas)


def main():
    args = argumentos()
    spark = SparkSession.builder.appName("landing_para_bronze").getOrCreate()

    for tabela in TABELAS:
        data_carga = args.data_carga or data_mais_recente(spark, tabela)
        origem = pasta_landing(tabela, data_carga)
        df = (ler_csv_landing(spark, origem)
              .withColumn("_data_carga", F.lit(data_carga).cast("date"))
              .withColumn("_ingerido_em", F.current_timestamp()))
        destino = f"s3a://bronze/prf/{tabela}"
        total = gravar_delta(df, destino).count()
        print(f"[bronze] {origem:<58} -> {destino} ({total} linhas)")

    spark.stop()


if __name__ == "__main__":
    main()
