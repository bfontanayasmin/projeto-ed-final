"""Funções comuns aos jobs do data lake: ler e gravar as tabelas no MinIO.

A landing guarda o dado bruto em CSV (formato original de uma origem SQL). As
camadas bronze, silver e gold são gravadas em Delta Lake. Os jobs importam este
módulo direto da pasta /opt/spark-apps, que é a pasta do script executado pelo
spark-submit.
"""
import json

from pyspark.sql.types import StructType

# Opções de CSV usadas tanto na gravação quanto na leitura da landing, para o
# arquivo voltar exatamente como saiu do Postgres (RFC 4180, UTF-8, sem trim).
OPCOES_CSV = {
    "header": "true",
    "sep": ",",
    "quote": '"',
    "escape": '"',
    "encoding": "UTF-8",
    # Nulo vira \N (como no COPY do Postgres); texto vazio continua "" (padrão do
    # Spark). Sem isso os dois saem iguais no CSV e o texto vazio volta como nulo.
    "nullValue": "\\N",
    "dateFormat": "yyyy-MM-dd",
    "timestampFormat": "yyyy-MM-dd HH:mm:ss.SSSSSS",
    "ignoreLeadingWhiteSpace": "false",
    "ignoreTrailingWhiteSpace": "false",
}
ARQUIVO_SCHEMA = "_schema.json"


def _fs_e_caminho(spark, destino):
    jvm = spark.sparkContext._jvm
    caminho = jvm.org.apache.hadoop.fs.Path(destino)
    fs = caminho.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return jvm, fs, caminho


def e_tabela_delta(spark, destino):
    jvm, _, _ = _fs_e_caminho(spark, destino)
    return jvm.io.delta.tables.DeltaTable.isDeltaTable(spark._jsparkSession, destino)


def gravar_csv_landing(df, destino):
    """Grava o DataFrame em CSV na landing e salva o schema ao lado, em _schema.json.

    O CSV não guarda tipos, então o schema da origem vai num arquivo à parte
    (começa com "_", e por isso o Spark não o confunde com dado ao ler a pasta).
    A pasta de destino é substituída, então rodar de novo no mesmo dia refaz a carga.
    """
    spark = df.sparkSession
    df.write.mode("overwrite").options(**OPCOES_CSV).csv(destino)

    jvm, fs, _ = _fs_e_caminho(spark, destino)
    saida = fs.create(jvm.org.apache.hadoop.fs.Path(f"{destino}/{ARQUIVO_SCHEMA}"), True)
    try:
        saida.write(df.schema.json().encode("utf-8"))
    finally:
        saida.close()


def ler_csv_landing(spark, origem):
    """Lê uma pasta da landing com os tipos originais, usando o _schema.json gravado junto."""
    jvm, fs, _ = _fs_e_caminho(spark, origem)
    entrada = fs.open(jvm.org.apache.hadoop.fs.Path(f"{origem}/{ARQUIVO_SCHEMA}"))
    try:
        schema = StructType.fromJson(json.loads(jvm.org.apache.commons.io.IOUtils.toString(entrada, "UTF-8")))
    finally:
        entrada.close()
    return (spark.read.options(**OPCOES_CSV)
            .option("multiLine", "true")
            .option("mode", "FAILFAST")
            .option("enforceSchema", "false")
            .schema(schema)
            .csv(origem))


def listar_subpastas(spark, pasta):
    """Nomes das subpastas de uma pasta do MinIO (vazio se a pasta não existir)."""
    _, fs, caminho = _fs_e_caminho(spark, pasta)
    if not fs.exists(caminho):
        return []
    return sorted(s.getPath().getName() for s in fs.listStatus(caminho) if s.isDirectory())


def ler_delta(spark, destino):
    return spark.read.format("delta").load(destino)


def gravar_delta(df, destino, particionar_por=None):
    """Grava o DataFrame como tabela Delta, substituindo a versão anterior.

    Cada execução gera uma nova versão no _delta_log (o histórico fica
    disponível com DESCRIBE HISTORY / time travel). Se no destino ainda houver
    Parquet de execuções antigas, sem _delta_log, a pasta é apagada antes,
    para não sobrarem arquivos soltos que não fazem parte da tabela.
    """
    spark = df.sparkSession
    _, fs, caminho = _fs_e_caminho(spark, destino)
    if fs.exists(caminho) and not e_tabela_delta(spark, destino):
        print(f"[delta] {destino} tinha Parquet sem _delta_log: removendo antes de gravar em Delta")
        fs.delete(caminho, True)

    if particionar_por:
        # Um arquivo por partição: sem isso, depois de joins sobram ~200 arquivos pequenos por ano
        df = df.repartition(particionar_por)
    escritor = (df.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true"))
    if particionar_por:
        escritor = escritor.partitionBy(particionar_por)
    escritor.save(destino)
    return ler_delta(spark, destino)
