"""Extrai as 18 tabelas normalizadas do schema prf (Postgres de origem) para a
camada landing do data lake no MinIO, no formato bruto original: CSV.

Destino: s3a://landing/prf/<tabela>/data_carga=<AAAA-MM-DD>/
             part-*.csv      dados, com cabeçalho, UTF-8, separador ","
             _schema.json    tipos das colunas na origem (o CSV não guarda tipos)

Cada dia de carga fica numa pasta própria, então a landing guarda o histórico
das extrações. Rodar de novo no mesmo dia substitui a pasta daquele dia.

No Airflow é a task "extracao_postgres_para_landing" da DAG pipeline_acidentes_prf,
que passa a data lógica da execução em --data-carga.

Execução (de dentro do WSL/Ubuntu, na pasta do projeto):
    docker exec ed-spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 /opt/spark-apps/postgres_para_landing.py [--data-carga AAAA-MM-DD]
"""
import argparse
import os
from datetime import date

from pyspark.sql import SparkSession

from lake_utils import gravar_csv_landing, ler_csv_landing

LANDING = "s3a://landing/prf"

TABELAS = [
    # domínio e hierarquia
    "uf", "municipio", "regional_prf", "delegacia_prf", "uop_prf",
    "causa_acidente", "tipo_acidente", "condicao_meteorologica", "tracado_via",
    "tipo_veiculo", "fabricante_veiculo", "modelo_veiculo",
    "tipo_envolvido", "estado_fisico",
    # principais e associativa
    "acidente", "acidente_tracado_via", "veiculo", "envolvido",
]

# Tabelas grandes são lidas em paralelo, particionando pela chave primária
PARTICIONAMENTO = {
    "acidente": "id_acidente",
    "acidente_tracado_via": "id_acidente",
    "veiculo": "id_veiculo",
    "envolvido": "id_pessoa",
}


def pasta_landing(tabela, data_carga):
    return f"{LANDING}/{tabela}/data_carga={data_carga}"


def argumentos():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-carga", default=date.today().isoformat(),
                        help="dia da extração, no formato AAAA-MM-DD (padrão: hoje)")
    args = parser.parse_args()
    date.fromisoformat(args.data_carga)  # falha cedo se a data vier errada
    return args


def main():
    args = argumentos()
    spark = SparkSession.builder.appName("postgres_para_landing").getOrCreate()

    jdbc_url = "jdbc:postgresql://{host}:{port}/{db}".format(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        db=os.environ["POSTGRES_DB"],
    )
    opcoes = {
        "url": jdbc_url,
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
        "driver": "org.postgresql.Driver",
        "fetchsize": "10000",
    }

    for tabela in TABELAS:
        leitor = spark.read.format("jdbc").options(**opcoes).option("dbtable", f"prf.{tabela}")

        coluna = PARTICIONAMENTO.get(tabela)
        if coluna:
            limites = (
                spark.read.format("jdbc").options(**opcoes)
                .option("query", f"SELECT MIN({coluna}) AS lo, MAX({coluna}) AS hi FROM prf.{tabela}")
                .load().first()
            )
            if limites["lo"] is not None and limites["hi"] is not None:
                leitor = (leitor.option("partitionColumn", coluna)
                          .option("lowerBound", str(limites["lo"]))
                          .option("upperBound", str(limites["hi"]))
                          .option("numPartitions", "4"))

        destino = pasta_landing(tabela, args.data_carga)
        gravar_csv_landing(leitor.load(), destino)
        # Lê de volta o CSV gravado: confere que ele abre com os tipos da origem
        total = ler_csv_landing(spark, destino).count()
        print(f"[landing] prf.{tabela:<24} -> {destino} ({total} linhas)")

    spark.stop()


if __name__ == "__main__":
    main()
