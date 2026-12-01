"""Guarda o histórico dos veículos e atualiza a Gold quando os dados mudam.

Landing, Bronze e Silver continuam recebendo os dados completos.
Na Gold, comparamos os hashes para descobrir quais acidentes mudaram
e recalculamos apenas esses acidentes. O controle da última carga só é
salvo depois de conferir os totais da OBT.
"""
from datetime import datetime, timezone
from functools import reduce

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import functions as F

ATRIBUTOS_VEICULO = ["tipo_veiculo", "fabricante", "modelo", "ano_fabricacao"]
CHAVES = {"acidente": "id_acidente", "veiculo": "id_veiculo", "envolvido": "id_pessoa"}


def hash_colunas(colunas):
    # O JSON mantém os nomes dos campos e os valores nulos na comparação.
    return F.sha2(F.to_json(F.struct(*[F.col(c) for c in sorted(colunas)]),
                           {"ignoreNullFields": "false"}), 256)


def validar_chave(df, chave):
    if df.where(F.col(chave).isNull()).limit(1).count():
        raise ValueError(f"Chave nula: {chave}")
    if df.groupBy(chave).count().where("count > 1").limit(1).count():
        raise ValueError(f"Chave duplicada: {chave}")


def atualizar_dim_veiculo(spark, veiculos, destino, instante):
    """Usa o horário da carga para marcar o início e o fim de cada versão."""
    origem = veiculos.select("id_veiculo", *ATRIBUTOS_VEICULO)
    validar_chave(origem, "id_veiculo")
    origem = origem.withColumn("_hash_atributos", hash_colunas(ATRIBUTOS_VEICULO))
    tempo = F.lit(instante).cast("timestamp")
    novas = (origem.withColumn("vigente_desde", tempo)
             .withColumn("vigente_ate", F.lit(None).cast("timestamp"))
             .withColumn("atual", F.lit(True))
             .withColumn("sk_veiculo", hash_colunas(["id_veiculo", "vigente_desde", "_hash_atributos"])))
    if not DeltaTable.isDeltaTable(spark, destino):
        novas.write.format("delta").save(destino)
        return
    tabela = DeltaTable.forPath(spark, destino)
    atuais = tabela.toDF().where("atual")
    validar_chave(atuais, "id_veiculo")
    diferencas = (origem.alias("n").join(atuais.alias("a"), "id_veiculo", "full")
                  .where(~F.col("n._hash_atributos").eqNullSafe(F.col("a._hash_atributos"))))
    if not diferencas.limit(1).count():
        return
    # A nova carga precisa acontecer depois das versões que já estão salvas.
    if atuais.where(F.col("vigente_desde") >= tempo).limit(1).count():
        raise ValueError("A execução deve ter um instante posterior às versões existentes.")
    alteradas = (novas.alias("n").join(atuais.alias("a"), "id_veiculo")
                 .where(F.col("n._hash_atributos") != F.col("a._hash_atributos"))
                 .select("n.*"))
    # A linha com chave nula insere a nova versão. A outra encerra a versão antiga.
    staged = (novas.withColumn("_merge_id", F.col("id_veiculo"))
              .unionByName(alteradas.withColumn("_merge_id", F.lit(None).cast("long"))))
    (tabela.alias("t").merge(staged.alias("s"), "t.id_veiculo = s._merge_id AND t.atual")
     .whenMatchedUpdate(condition="t._hash_atributos <> s._hash_atributos",
                        set={"atual": "false", "vigente_ate": "s.vigente_desde"})
     .whenNotMatchedInsert(values={c: f"s.`{c}`" for c in novas.columns})
     .whenNotMatchedBySourceUpdate(condition="t.atual",
                                   set={"atual": "false", "vigente_ate": tempo})
     .execute())


def estado_silver(fontes):
    estados = []
    for nome, df in fontes.items():
        validar_chave(df, CHAVES[nome])
        colunas = [c for c in df.columns if not c.startswith("_") and c != "atualizado_em"]
        estados.append(df.select(F.lit(nome).alias("entidade"),
                                 F.col(CHAVES[nome]).cast("string").alias("chave"),
                                 F.col("id_acidente").cast("long"),
                                 hash_colunas(colunas).alias("hash")))
    return reduce(lambda a, b: a.unionByName(b), estados)


def acidentes_alterados(atual, anterior):
    novo = atual.alias("n")
    velho = anterior.alias("a")
    diferencas = novo.join(velho, ["entidade", "chave"], "full").where(
        ~F.col("n.hash").eqNullSafe(F.col("a.hash")))
    # Se a pessoa ou o veículo mudou de acidente, atualizamos os dois acidentes.
    return (diferencas.select(F.col("n.id_acidente").alias("id_acidente"))
            .union(diferencas.select(F.col("a.id_acidente").alias("id_acidente")))
            .where("id_acidente IS NOT NULL").distinct())


def preparar_obt(obt, dimensao):
    atuais = dimensao.where("atual").select("id_veiculo", "sk_veiculo")
    obt = obt.join(atuais, "id_veiculo", "left")
    if obt.where("id_veiculo IS NOT NULL AND sk_veiculo IS NULL").limit(1).count():
        raise ValueError("Veículo da OBT sem versão atual na dimensão.")
    obt = obt.withColumn("chave_registro", F.concat_ws(":", "tipo_registro",
            F.coalesce(F.col("id_pessoa"), F.col("id_veiculo"), F.col("id_acidente")).cast("string")))
    validar_chave(obt, "chave_registro")
    return obt.withColumn("_hash_registro", hash_colunas(
        [c for c in obt.columns if not c.startswith("_")]))


def aplicar_obt(spark, novos, afetados, destino):
    """Insere, atualiza e exclui os registros do lote com um único MERGE."""
    if not DeltaTable.isDeltaTable(spark, destino):
        novos.write.format("delta").partitionBy("ano").save(destino)
        return
    # Adiciona as colunas de controle à OBT que já existe, sem apagar os dados.
    existentes = spark.read.format("delta").load(destino).columns
    extras = {"chave_registro": "STRING", "sk_veiculo": "STRING", "_hash_registro": "STRING"}
    faltantes = [f"`{c}` {tipo}" for c, tipo in extras.items() if c not in existentes]
    if faltantes:
        spark.sql(f"ALTER TABLE delta.`{destino}` ADD COLUMNS ({', '.join(faltantes)})")
    tabela = DeltaTable.forPath(spark, destino)
    if "chave_registro" not in existentes:
        tabela.update(set={"chave_registro": "concat_ws(':', tipo_registro, cast(coalesce(id_pessoa, id_veiculo, id_acidente) as string))"})
    antigos = tabela.toDF().join(afetados, "id_acidente")
    removidos = antigos.join(novos.select("chave_registro"), "chave_registro", "left_anti")
    lote = (novos.withColumn("_remover", F.lit(False))
            .unionByName(removidos.select(*novos.columns).withColumn("_remover", F.lit(True))))
    valores = {c: f"s.`{c}`" for c in novos.columns}
    (tabela.alias("t").merge(lote.alias("s"), "t.chave_registro = s.chave_registro")
     .whenMatchedDelete(condition="s._remover")
     .whenMatchedUpdate(condition="NOT (t._hash_registro <=> s._hash_registro)", set=valores)
     .whenNotMatchedInsert(condition="NOT s._remover", values=valores).execute())


def conferir_totais(obt, fontes):
    atual = obt.agg(F.coalesce(F.sum("conta_acidente"), F.lit(0)).alias("acidentes"),
                    F.coalesce(F.sum("conta_veiculo"), F.lit(0)).alias("veiculos"),
                    F.coalesce(F.sum("conta_pessoa"), F.lit(0)).alias("pessoas"),
                    F.coalesce(F.sum("pessoa_obito"), F.lit(0)).alias("mortos")).first().asDict()
    esperado = {"acidentes": fontes["acidente"].count(), "veiculos": fontes["veiculo"].count(),
                "pessoas": fontes["envolvido"].count(),
                "mortos": fontes["acidente"].agg(F.sum("mortos")).first()[0] or 0}
    if atual != esperado:
        raise ValueError(f"Gold divergente: OBT={atual}, Silver={esperado}")
    print(f"[gold] Totais conferidos: {atual}")


def executar_gold(spark, fontes, gold, montar_obt, instante=None):
    instante = instante or datetime.now(timezone.utc)
    destino = f"{gold}/obt_acidentes"
    dim = f"{gold}/dim_veiculo"
    controle = f"{gold}/_controle/estado_silver"
    estado = estado_silver(fontes).persist(StorageLevel.MEMORY_AND_DISK)
    estado.count()
    try:
        if DeltaTable.isDeltaTable(spark, controle) and DeltaTable.isDeltaTable(spark, destino):
            anterior = spark.read.format("delta").load(controle)
        else:
            anterior = estado.limit(0)
        afetados = acidentes_alterados(estado, anterior)
        # Na primeira carga, inclui também os acidentes antigos para conferir as exclusões.
        if not DeltaTable.isDeltaTable(spark, controle) and DeltaTable.isDeltaTable(spark, destino):
            afetados = afetados.union(spark.read.format("delta").load(destino).select("id_acidente")).distinct()
        afetados = afetados.persist(StorageLevel.MEMORY_AND_DISK)
        quantidade = afetados.count()
        try:
            if not quantidade and DeltaTable.isDeltaTable(spark, destino):
                conferir_totais(spark.read.format("delta").load(destino), fontes)
                print("[gold] Sem alterações; nenhuma linha regravada.")
                return 0
            atualizar_dim_veiculo(spark, fontes["veiculo"], dim, instante)
            lote = {nome: df.join(afetados, "id_acidente") for nome, df in fontes.items()}
            obt = preparar_obt(montar_obt(lote["acidente"], lote["veiculo"], lote["envolvido"]),
                               spark.read.format("delta").load(dim))
            aplicar_obt(spark, obt, afetados, destino)
            conferir_totais(spark.read.format("delta").load(destino), fontes)
            # Salva o estado desta carga para comparar com os dados da próxima execução.
            estado.write.format("delta").mode("overwrite").save(controle)
            print(f"[gold] Carga incremental concluída: {quantidade} acidentes afetados.")
            return quantidade
        finally:
            afetados.unpersist()
    finally:
        estado.unpersist()
