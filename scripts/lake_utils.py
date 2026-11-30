"""Funções comuns aos jobs do data lake: ler e gravar tabelas Delta no MinIO.

Todas as camadas (bronze, silver e gold) são gravadas em Delta Lake. Os jobs
importam este módulo direto da pasta /opt/spark-apps, que é a pasta do script
executado pelo spark-submit.
"""


def _fs_e_caminho(spark, destino):
    jvm = spark.sparkContext._jvm
    caminho = jvm.org.apache.hadoop.fs.Path(destino)
    fs = caminho.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return jvm, fs, caminho


def e_tabela_delta(spark, destino):
    jvm, _, _ = _fs_e_caminho(spark, destino)
    return jvm.io.delta.tables.DeltaTable.isDeltaTable(spark._jsparkSession, destino)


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
