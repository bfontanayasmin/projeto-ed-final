# Histórico SCD tipo 2 e carga incremental

A Gold continua usando a OBT `obt_acidentes`. A diferença é que agora ela atualiza
apenas os acidentes que tiveram alguma mudança, usando `MERGE`.

Landing, Bronze e Silver ainda recebem os dados completos a cada execução.
Por isso, a carga incremental desta etapa acontece na gravação da Gold.

## Histórico dos veículos

A tabela Delta `s3a://gold/prf/dim_veiculo` acompanha os atributos `tipo_veiculo`,
`fabricante`, `modelo` e `ano_fabricacao`, usando `id_veiculo` como chave da origem.

| Coluna | Finalidade |
|---|---|
| `sk_veiculo` | Identificador da versão, referenciado pela OBT |
| `vigente_desde` | Horário da carga que registrou a versão |
| `vigente_ate` | Momento em que a versão deixou de valer; nulo na versão atual |
| `atual` | Indica a versão atual do veículo |
| `_hash_atributos` | Hash usado para comparar os atributos, incluindo valores nulos |

Quando um desses atributos muda, a versão anterior é encerrada e outra é criada.
As duas alterações acontecem na mesma transação Delta. Se o veículo deixa de
aparecer nos dados da Silver, encerramos sua versão atual e mantemos o histórico.
Se ele voltar, criamos mais uma versão.

Por exemplo, se o ano de fabricação mudar de 2009 para 2010 e depois voltar para
2009, ficam três versões no histórico. Apenas a última fica com `atual = true`.
O fim de uma versão também marca o início da próxima: naquele instante, já vale
a nova versão.

As vigências representam quando a pipeline observou a informação, não a data do
acidente. Uma correção de cadastro atualiza os fatos afetados para a nova versão.
O histórico anterior à primeira execução não pode ser reconstruído pelos CSVs.

## Como a Gold identifica alterações

Para descobrir o que mudou, comparamos as chaves e os hashes das três tabelas
Silver com os dados da última carga concluída. Esse controle fica em
`s3a://gold/prf/_controle/estado_silver`.

O hash funciona como um resumo dos valores da linha. Não usamos nele as colunas
de metadados que começam com `_` nem a coluna `atualizado_em`. Assim, uma mudança
apenas no horário da carga não faz a linha ser tratada como um dado alterado.

Esse controle detecta inclusões, alterações e exclusões sem depender da coluna
`atualizado_em` do PostgreSQL. Atualmente essa coluna tem um valor padrão na
inserção, mas não existe um trigger que a atualize em todas as correções.

Ainda lemos e comparamos todos os dados da Silver. Depois dessa comparação,
recalculamos e atualizamos na OBT apenas os acidentes que tiveram mudanças.

Ao mover uma pessoa ou veículo entre acidentes, os identificadores anterior e
novo entram no lote. Todos os registros desses acidentes são recalculados para
manter os contadores 0/1 da OBT coerentes.

A chave `chave_registro` combina o tipo de registro com o identificador da pessoa,
do veículo sem pessoa ou do acidente sem pessoa/veículo. O `MERGE` remove linhas
antigas que deixaram de existir e insere/atualiza as demais. Os registros de
acidentes não afetados são preservados.

Só salvamos o novo controle depois de conferir os totais. Se ocorrer uma falha
antes disso, a próxima execução processa o lote novamente.

O histórico, a OBT e o controle são tabelas separadas. As gravações não acontecem
em uma única transação para as três tabelas. Por isso, os resultados devem ser
consultados depois que a tarefa Gold terminar com sucesso.

## Primeira execução sobre a Gold existente

A primeira execução cria a dimensão e o controle e processa todos os acidentes.
As colunas de controle são acrescentadas à OBT existente sem apagar os dados.
Depois desse primeiro lote, as reexecuções usam a comparação incremental.

Se nada mudou, os registros da OBT não são regravados. Para demonstrar isso e o
histórico, mantenha o banco, os buckets e o controle entre as execuções.

## Execução

A tarefa `transformacao_silver_para_gold` da DAG continua chamando o mesmo job.
Após atualizar o projeto, reconstruir a imagem para instalar a API Python do Delta:

```bash
docker compose up -d --build
```

Também é possível executar somente o job manualmente:

```bash
docker exec ed-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/silver_para_gold.py
```

## Testes automatizados

Os testes usam Spark e Delta locais, com dados sintéticos pequenos. Não acessam
as credenciais, o banco ou os buckets reais do grupo.

```bash
uv run --no-project --with-requirements requirements-test.txt python -m pytest -q tests/test_carga_incremental.py
```

É necessário Java compatível com o Spark e acesso ao Maven para obter os jars do
Delta. A execução no Docker do projeto continua sendo a validação de integração
com PostgreSQL, MinIO e Airflow.

## Consumo da OBT

`sk_veiculo` aponta para a versão utilizada na última correção do registro. O
histórico completo dos atributos fica em `dim_veiculo`; a OBT representa o estado
corrigido atual dos fatos e não replica todas as versões históricas.

Os contadores 0/1 evitam contar o mesmo acidente ou veículo várias vezes, mas
exigem cuidado com os filtros. Se filtrarmos por dados de uma pessoa, a linha
marcada com 1 pode ficar de fora. Nesse caso, usamos contagem distinta dos
identificadores de acidentes e veículos para obter o total correto.

## Referência

[Exemplo oficial de SCD tipo 2 com MERGE no Delta Lake 3.2.1](https://github.com/delta-io/delta/blob/v3.2.1/docs/source/delta-update.md#slowly-changing-data-scd-type-2-operation-into-delta-tables).
