# Arquitetura e pipeline

## Ferramentas e responsabilidades

A configuração Docker do repositório reúne PostgreSQL, MinIO, Apache Spark com Delta Lake e Apache Airflow.

| Componente | Papel no projeto |
|---|---|
| Docker e Docker Compose | Executar e organizar os serviços em containers |
| PostgreSQL | Armazenar o banco de origem normalizado (schema `prf`, 18 tabelas em 3FN) |
| MinIO | Armazenar as camadas do Data Lake (buckets `landing`, `bronze`, `silver` e `gold`) |
| Apache Spark 3.5.6 | Processar os dados entre as camadas (1 master e 1 worker) |
| Delta Lake 3.2.1 | Formato das tabelas Bronze, Silver e Gold (Parquet + `_delta_log`) |
| Apache Airflow 2.10.5 | Orquestrar a pipeline na DAG `pipeline_acidentes_prf` |
| Databricks | Previsto para disponibilizar os dados tratados para consumo |

## Fluxo implementado

```mermaid
flowchart TD
    A["CSV públicos da PRF"] -->|"COPY + ETL 3FN (initdb do Postgres)"| B["PostgreSQL: schema prf"]
    B -->|"task extracao_postgres_para_landing"| C["MinIO: Landing em CSV"]
    C -->|"task ingestao_landing_para_bronze"| D["MinIO: Bronze em Delta"]
    D -->|"task transformacao_bronze_para_silver"| E["MinIO: Silver em Delta"]
    E -->|"task transformacao_silver_para_gold"| F["MinIO: Gold (OBT) em Delta"]
    F -->|"task validacao_delta_lake"| G["Conferência do formato Delta"]
    F --> H["Consumo e dashboard"]
```

A carga dos CSVs no PostgreSQL fica fora do Airflow: ela roda sozinha na primeira subida do container, pelos scripts de `scripts/sql` montados em `/docker-entrypoint-initdb.d`. Do PostgreSQL em diante, cada camada é uma task da mesma DAG.

## Orquestração no Airflow

A DAG `pipeline_acidentes_prf` (`airflow/dags/pipeline_acidentes_prf.py`) tem cinco tasks em sequência:

| Task | Job Spark | O que faz |
|---|---|---|
| `extracao_postgres_para_landing` | `scripts/postgres_para_landing.py` | Lê as 18 tabelas do schema `prf` via JDBC e grava cada uma em CSV na landing, na pasta do dia (`data_carga={{ ds }}`) |
| `ingestao_landing_para_bronze` | `scripts/landing_para_bronze.py` | Lê os CSVs da landing com os tipos da origem e grava cada tabela em Delta na bronze |
| `transformacao_bronze_para_silver` | `scripts/bronze_para_silver.py` | Desnormaliza a bronze em 3 tabelas (acidente, veículo, envolvido) |
| `transformacao_silver_para_gold` | `scripts/silver_para_gold.py` | Monta a OBT `obt_acidentes` e confere os totais contra a silver |
| `validacao_delta_lake` | `scripts/validar_delta.py` | Roda `DESCRIBE DETAIL` / `DESCRIBE HISTORY` nas 22 tabelas e falha se alguma não for Delta |

- **Agendamento:** `@daily`, sem catchup e com no máximo uma execução por vez. A DAG é criada pausada.
- **Falhas:** cada task tenta de novo uma vez, depois de 2 minutos. Se uma task falhar, as seguintes não rodam.
- **Execução:** cada task roda `spark-submit` no container `ed-spark-master`, contra o cluster `spark://spark-master:7077`. O Airflow fala com o Docker pelo serviço `docker-proxy`, que só libera a API de containers e exec. A saída do Spark aparece no log da task.

## Camadas do Data Lake

| Camada | Caminho | Formato | Conteúdo |
|---|---|---|---|
| Landing | `s3a://landing/prf/<tabela>/data_carga=<AAAA-MM-DD>/` | CSV + `_schema.json` | Dado bruto das 18 tabelas do schema `prf`, uma pasta por dia de carga (histórico das extrações) |
| Bronze | `s3a://bronze/prf/<tabela>/` | Delta | Cópia fiel da landing com os tipos da origem e as colunas `_data_carga` e `_ingerido_em` |
| Silver | `s3a://silver/prf/{acidente,veiculo,envolvido}/` | Delta, particionado por `ano` | Uma tabela por grão, com descrições no lugar dos ids, contagens de vítimas e padronização de valores |
| Gold | `s3a://gold/prf/obt_acidentes/` | Delta, particionado por `ano` | OBT com 1 linha por pessoa envolvida e colunas de contagem 0/1 para somar sem duplicar |

Cada execução grava uma nova versão de cada tabela no `_delta_log`, então o histórico fica disponível com `DESCRIBE HISTORY` e time travel (`VERSION AS OF`).

## Próximas definições

A documentação será complementada com:

- Histórico das dimensões com SCD tipo 2 e carga incremental dos fatos.
- Quatro KPIs, duas métricas e dashboard de uma página.
- Integração com o Databricks para consumo.
- Evidências dos resultados da execução.
