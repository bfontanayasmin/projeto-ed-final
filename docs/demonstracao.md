# Demonstração e validações

Este roteiro reúne os comandos e as verificações usados na demonstração da
pipeline, da carga incremental e do dashboard.

## Validações realizadas

Na execução que validamos, os totais da Silver e da Gold foram:

| Informação | Quantidade registrada |
|---|---:|
| Acidentes | 268.392 |
| Veículos | 515.106 |
| Pessoas | 659.445 |
| Mortos | 22.443 |

Esses números são das tabelas processadas, não do total de linhas dos CSVs.
As contagens dos arquivos de origem estão em [Dataset](dataset.md).
Na demonstração, a conferência é feita com toda a cobertura da Gold, todas as UFs
e todos os tipos de veículo selecionados no painel.

Validamos o histórico e a carga incremental em três situações:

- Execução sem mudanças: a Gold informou que nenhuma linha da OBT foi regravada.
- Mudança do veículo `872933`: ano de fabricação de 2009 para 2010, com um acidente afetado.
- Restauração para 2009: criação de uma terceira versão, preservando as duas anteriores.

No histórico final, as versões foram **2009 → 2010 → 2009**, com somente a última
marcada como atual. A OBT voltou a mostrar 2009.

## Teste da carga incremental

Usamos o veículo `872933` no teste. A consulta abaixo mostra seu ano de fabricação
antes da alteração:

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT id_veiculo, ano_fabricacao FROM prf.veiculo WHERE id_veiculo = 872933;"'
```

Com o valor original em 2009, alteramos para 2010:

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "UPDATE prf.veiculo SET ano_fabricacao = 2010, atualizado_em = CURRENT_TIMESTAMP WHERE id_veiculo = 872933 AND ano_fabricacao = 2009 RETURNING id_veiculo, ano_fabricacao;"'
```

O comando deve retornar `UPDATE 1`. Em seguida, executamos a DAG uma vez e
aguardamos as cinco tarefas. O log da Gold informa quantos acidentes foram afetados.

A consulta do histórico é feita com este script temporário no container Spark.
Ele mostra as versões do veículo e o valor utilizado na OBT:

```bash
docker compose exec -T spark-master sh -c 'cat > /tmp/conferir_scd2.py' <<'PY'
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("conferir_scd2").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

print("HISTÓRICO DO VEÍCULO:")
(spark.read.format("delta").load("s3a://gold/prf/dim_veiculo")
 .filter("id_veiculo = 872933")
 .select("id_veiculo", "ano_fabricacao", "vigente_desde", "vigente_ate", "atual")
 .orderBy("vigente_desde").show(truncate=False))

print("ANO NA OBT:")
(spark.read.format("delta").load("s3a://gold/prf/obt_acidentes")
 .filter("id_veiculo = 872933")
 .select("id_veiculo", "ano_fabricacao").distinct().show())
spark.stop()
PY

docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /tmp/conferir_scd2.py
```

Depois da conferência, restauramos o valor original na origem:

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "UPDATE prf.veiculo SET ano_fabricacao = 2009, atualizado_em = CURRENT_TIMESTAMP WHERE id_veiculo = 872933 AND ano_fabricacao = 2010 RETURNING id_veiculo, ano_fabricacao;"'
```

Uma nova execução da DAG leva a restauração até a Gold. Ao repetir a consulta,
o histórico passa a incluir a volta para 2009, sem apagar as versões anteriores.
Se o teste já foi repetido, haverá mais de três versões. Em todos os casos,
somente uma deve estar marcada como atual. Mantemos os dados e o histórico
entre as execuções.

## Conferência no dashboard

Depois da conclusão da Gold, abrimos o painel e clicamos em **Atualizar dados**.
A tela apresenta quatro KPIs e dois gráficos, com os filtros à esquerda.

Na demonstração, conferimos:

- A cobertura inicial com todas as datas disponíveis na Gold.
- A mudança dos resultados ao selecionar uma UF ou um tipo de veículo.
- Os intervalos da comparação anual exibidos no rodapé.
- A comparação do ano mais recente da seleção com as mesmas datas do ano anterior.

A mudança do ano de fabricação aparece na OBT e no histórico SCD2. Como esse
teste mantém a quantidade de acidentes e pessoas, os totais usados nos KPIs
permanecem iguais.

## Testes automatizados

Os testes do repositório cobrem alterações, inclusões, exclusões, reexecução sem
mudanças, migração da OBT e recuperação após falha. Os testes do dashboard cobrem
contagens sem duplicação, filtros, leitura Delta, comparação anual e interface.
Eles usam dados sintéticos pequenos; a execução integrada da DAG verifica a
conexão real entre os serviços.
