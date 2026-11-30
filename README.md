# projeto-ed-final

Projeto final da disciplina de Engenharia de Dados: um ambiente local de dados, montado com Docker, para processar os registros de acidentes nas rodovias federais brasileiras (2023 a 2026, dados da PRF).

## Objetivo

Construir uma pipeline de dados sobre acidentes nas rodovias federais brasileiras, desde a organização dos registros em um banco normalizado até a disponibilização de informações para análise. O projeto busca analisar a ocorrência e a gravidade dos acidentes em diferentes períodos e localidades.

## Fluxo planejado

```mermaid
flowchart TD
    A["CSV públicos da PRF"] --> B["PostgreSQL: banco normalizado"]
    B --> C["MinIO: Landing em CSV"]
    C --> D["MinIO: Bronze em Delta"]
    D --> E["MinIO: Silver em Delta"]
    E --> F["MinIO: Gold em Delta"]
    F --> G["Consumo e dashboard"]
```

O Apache Spark será responsável pelo processamento dos dados entre as camadas. O Databricks está previsto para disponibilizar os dados tratados para consumo; a integração com o MinIO está em definição. A ferramenta de orquestração e o agendamento serão documentados após a definição do grupo.

O ambiente junta cinco peças:

- **PostgreSQL:** banco de dados de origem.
- **MinIO:** object storage que faz o papel de data lake, com as tabelas em **Delta Lake**.
- **Apache Spark:** cluster com um master e um worker para o processamento.
- **Apache Airflow:** orquestra a pipeline numa DAG, com uma task por camada.
- **Datasets:** os CSVs de acidentes, já versionados no repositório.

> **Status:** em desenvolvimento. O `docker-compose.yml` configura os serviços, e os scripts SQL de normalização já estão no repositório. O `Dockerfile` e o `requirements.txt` ainda estão vazios, e os jobs de processamento da pipeline serão adicionados nas próximas etapas.
Fluxo dos dados:

```
CSVs (Datasets/) ──COPY──▶ Postgres staging ──ETL 3FN──▶ Postgres schema prf ──Spark (JDBC)──▶ MinIO s3a://landing/prf/ (CSV)
                                                                                                   │
                                                                          s3a://bronze/prf/ (Delta) ◀──Spark──┘
                                                                                   │
            s3a://gold/prf/obt_acidentes/ ◀──Spark── s3a://silver/prf/{acidente,veiculo,envolvido}/ ◀──Spark──┘
```

| Camada | Onde | Formato | Modelo |
|---|---|---|---|
| Landing | `s3a://landing/prf/<tabela>/data_carga=<AAAA-MM-DD>/` | CSV (formato bruto da origem SQL) + `_schema.json` | Extração das 18 tabelas 3FN do schema `prf`, uma pasta por dia de carga |
| Bronze | `s3a://bronze/prf/<tabela>/` | Delta | Cópia fiel da landing, com os tipos da origem e as colunas `_data_carga` e `_ingerido_em` |
| Silver | `s3a://silver/prf/{acidente,veiculo,envolvido}/` | Delta, particionado por `ano` | 3 tabelas desnormalizadas, uma por grão |
| Gold | `s3a://gold/prf/obt_acidentes/` | Delta, particionado por `ano` | OBT (One Big Table): uma tabela larga, 1 linha por pessoa envolvida |

A carga dos CSVs no Postgres acontece sozinha na primeira subida do container. Do Postgres em diante, a pipeline é a DAG `pipeline_acidentes_prf` do Airflow:

```
extracao_postgres_para_landing ──▶ ingestao_landing_para_bronze ──▶ transformacao_bronze_para_silver ──▶ transformacao_silver_para_gold ──▶ validacao_delta_lake
```

> **Status:** o Postgres sobe já com os CSVs carregados e normalizados (schema `prf`, 18 tabelas). O MinIO cria os buckets `landing`, `bronze`, `silver` e `gold`. A DAG do Airflow roda os jobs Spark de cada camada e, no fim, confere que as 22 tabelas do data lake estão em Delta.

## Estrutura do projeto

```
projeto-ed-final/
├── docker-compose.yml          # PostgreSQL, MinIO, Spark (master e worker) e Airflow
├── Dockerfile                  # imagem do Spark com hadoop-aws (s3a), driver JDBC do Postgres e Delta Lake
├── conf/spark-defaults.conf    # endpoint do MinIO para o s3a e extensão do Delta
├── airflow/dags/
│   └── pipeline_acidentes_prf.py  # DAG: extração → silver → gold → validação Delta
├── requirements.txt            # dependências Python para desenvolver os jobs fora do container
├── .env.example                # modelo do .env
├── .gitignore
├── README.md
├── Datasets/                   # CSVs de acidentes da PRF (montada no Postgres em /datasets)
│   ├── acidentes2023/acidentes2023.csv
│   ├── acidentes2024/acidentes2024.csv
│   ├── acidentes2025/acidentes2025.csv
│   └── acidentes2026/acidentes2026.csv
├── docs/                # Documentação do projeto
│   └── guia_dbeaver_normalizacao.md
├── scripts/             # Montada em /opt/spark-apps; jobs Spark serão adicionados
│   └── sql/             # Scripts de criação, carga e validação do banco normalizado
└── lake/                # (ignorada no git) dados locais, montada em /opt/spark-data
├── docs/
│   └── guia_dbeaver_normalizacao.md   # modelo 3FN e execução manual pelo DBeaver
├── scripts/                    # montada no Spark em /opt/spark-apps
│   ├── postgres_para_landing.py # job: schema prf (Postgres) → s3a://landing/prf/ (CSV)
│   ├── landing_para_bronze.py  # job: landing (CSV) → s3a://bronze/prf/ (Delta)
│   ├── bronze_para_silver.py   # job: bronze → s3a://silver/prf/ (acidente, veiculo, envolvido)
│   ├── silver_para_gold.py     # job: silver → s3a://gold/prf/obt_acidentes/ (OBT)
│   ├── validar_delta.py        # job: confere que todas as tabelas do MinIO estão em Delta
│   ├── lake_utils.py           # funções comuns de leitura/gravação Delta
│   └── sql/                    # montada no Postgres em /docker-entrypoint-initdb.d
│       ├── 01_ddl_schema_prf.sql
│       ├── 02_carga_staging.sql        # COPY dos 4 CSVs para staging.acidentes_raw
│       ├── 02_etl_normalizacao_prf.sql
│       └── 03_validacao_criterios_prf.sql
└── lake/                       # (ignorada no git) dados locais, montada em /opt/spark-data
```

Os scripts SQL de criação, carga e validação do banco normalizado estão em `scripts/sql/`. O modelo e as instruções de execução estão no [Guia de normalização e execução no DBeaver](docs/guia_dbeaver_normalizacao.md).

## Serviços

Todos os containers ficam na rede `ed-network` e se enxergam pelo nome do serviço.

| Serviço | Container | Imagem | Portas no host | Para que serve |
|---|---|---|---|---|
| `postgres` | `ed-postgres` | `postgres:16` | `5090` | Banco de origem (`acidentes_origem`) |
| `minio` | `ed-minio` | `soldevelo/minio:2026.7` | `9000` (API S3), `9001` (console) | Data lake (buckets `landing`, `bronze`, `silver`, `gold`) |
| `spark-master` | `ed-spark-master` | `ed-spark:3.5.6` (build do `Dockerfile`) | `8080` (UI), `7077` (master) | Coordena o cluster Spark |
| `spark-worker` | `ed-spark-worker` | `ed-spark:3.5.6` | `8081` (UI) | Executa as tarefas (2 cores, 2 GB) |
| `airflow-webserver` | `ed-airflow-webserver` | `apache/airflow:2.10.5-python3.12` | `8085` (UI) | Interface do Airflow |
| `airflow-scheduler` | `ed-airflow-scheduler` | `apache/airflow:2.10.5-python3.12` | - | Agenda e executa as tasks da DAG (LocalExecutor) |
| `airflow-init` | `ed-airflow-init` | `apache/airflow:2.10.5-python3.12` | - | Cria o banco do Airflow e o usuário admin, depois termina |
| `airflow-db` | `ed-airflow-db` | `postgres:16` | - | Metadados do Airflow (separado do banco de origem) |
| `docker-proxy` | `ed-docker-proxy` | `tecnativa/docker-socket-proxy:v0.5.0` | - | Deixa o Airflow rodar `spark-submit` no `ed-spark-master`, liberando só a API de containers e exec |

Volumes:

- **Volumes nomeados:** `postgres_data` e `minio_data`, onde ficam os dados persistidos do banco e do data lake, e `airflow_db_data` / `airflow_logs`, do Airflow.
- **Pastas do host montadas no Postgres:** `./Datasets` em `/datasets` (somente leitura) e `./scripts/sql` em `/docker-entrypoint-initdb.d`.
- **Pastas do host montadas no master e no worker:** `./scripts` em `/opt/spark-apps` e `./lake` em `/opt/spark-data`.

Como as peças se conectam:

- **Carga do Postgres:** na **primeira** subida, com o volume `postgres_data` vazio, o Postgres roda os scripts de `scripts/sql` em ordem alfabética: `01_ddl` → `02_carga_staging` → `02_etl` → `03_validacao`. A carga leva de 3 a 4 minutos. Nas subidas seguintes os dados já estão no volume e nada é recarregado.
- **Spark → MinIO:** o `s3a://` aponta para `http://minio:9000` (em `conf/spark-defaults.conf`). O usuário e a senha vêm de `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`, que o compose preenche com `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`.
- **Spark → Postgres:** os jobs leem `POSTGRES_HOST`, `POSTGRES_DB`, `POSTGRES_USER` e `POSTGRES_PASSWORD` do ambiente do container.
- **Delta Lake:** os jars `delta-spark` e `delta-storage` 3.2.1 (linha compatível com o Spark 3.5) entram na imagem pelo `Dockerfile`, e o `spark-defaults.conf` liga a extensão `DeltaSparkSessionExtension` e o `DeltaCatalog`. Cada tabela no MinIO tem os arquivos Parquet e a pasta `_delta_log/` com o histórico de versões.
- **Airflow → Spark:** cada task da DAG roda `spark-submit` dentro do `ed-spark-master` (o mesmo comando dos passos manuais abaixo), pela API do Docker exposta pelo `docker-proxy`. A saída do Spark vai para o log da task, e a task falha se o job falhar.

## Como rodar

### Pré-requisitos

- Docker e Docker Compose v2
- Pelo menos ~4 GB de RAM livres para os containers

### 1. Criar o `.env`

O `.env` está no `.gitignore`, então cada pessoa cria o seu na raiz do projeto, a partir do `.env.example`:

```env
# PostgreSQL
POSTGRES_DB=acidentes_origem
POSTGRES_USER=ed_user
POSTGRES_PASSWORD=troque_esta_senha

# MinIO (a senha precisa ter pelo menos 8 caracteres)
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=troque_esta_senha
```

- **`POSTGRES_PASSWORD`:** obrigatória. Sem ela o compose não sobe.
- **`POSTGRES_DB` e `POSTGRES_USER`:** opcionais, os valores padrão são os do exemplo acima.
- **`MINIO_ROOT_USER` e `MINIO_ROOT_PASSWORD`:** não têm valor padrão no compose, então precisam estar no `.env`. Com senha de menos de 8 caracteres o MinIO não sobe e fica repetindo `Adding local Minio host to 'mc' configuration...` no log.
- **`AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` e `AIRFLOW_SECRET_KEY`:** opcionais. Sem eles, o login da interface do Airflow é `airflow` / `airflow`. O usuário é criado pelo `airflow-init` só se ainda não existir.

### 2. Subir os serviços

Na primeira vez, o `--build` monta a imagem do Spark (baixa uns 300 MB de jars):

```bash
docker compose up -d --build
```

```bash
docker compose ps
```

O Spark só sobe depois que o Postgres e o MinIO ficam `healthy`, então na primeira vez ele espera a carga do Postgres terminar. Para acompanhar:

```bash
docker logs -f ed-postgres
```

A carga terminou quando aparecer `PostgreSQL init process complete`. Para conferir:

```bash
docker exec -it ed-postgres psql -U ed_user -d acidentes_origem -c "SELECT COUNT(*) FROM prf.acidente;"
```

O esperado é `268392`.

### 3. Acessar

| O quê | Endereço |
|---|---|
| Console do MinIO | http://localhost:9001 (login com `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`) |
| API S3 do MinIO | http://localhost:9000 (`http://minio:9000` de dentro da rede) |
| Spark Master UI | http://localhost:8080 |
| Spark Worker UI | http://localhost:8081 |
| Airflow | http://localhost:8085 (login `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`, padrão `airflow` / `airflow`) |
| PostgreSQL | `localhost:5090` (`postgres:5432` de dentro da rede; a porta do host pode ser trocada com `POSTGRES_HOST_PORT` no `.env`) |

### 4. Rodar a pipeline pelo Airflow

A DAG `pipeline_acidentes_prf` fica em `airflow/dags/` e é agendada para rodar todo dia (`@daily`, sem catchup). Ela é criada **pausada**. Para rodar:

1. Abra http://localhost:8085 e entre com o usuário do Airflow.
2. Ative a DAG `pipeline_acidentes_prf` no botão ao lado do nome.
3. Clique em **Trigger DAG** (▶).

Ou pela linha de comando:

```bash
docker exec ed-airflow-scheduler airflow dags unpause pipeline_acidentes_prf
```

```bash
docker exec ed-airflow-scheduler airflow dags trigger pipeline_acidentes_prf
```

| Task | Job | O que faz |
|---|---|---|
| `extracao_postgres_para_landing` | `postgres_para_landing.py` | Lê as 18 tabelas do schema `prf` via JDBC e grava em CSV na landing, na pasta do dia (`data_carga={{ ds }}`) |
| `ingestao_landing_para_bronze` | `landing_para_bronze.py` | Lê os CSVs da landing com os tipos da origem e grava cada tabela em Delta na bronze |
| `transformacao_bronze_para_silver` | `bronze_para_silver.py` | Monta as 3 tabelas da silver |
| `transformacao_silver_para_gold` | `silver_para_gold.py` | Monta a OBT da gold e confere os totais contra a silver |
| `validacao_delta_lake` | `validar_delta.py` | Roda `DESCRIBE DETAIL` / `DESCRIBE HISTORY` nas 22 tabelas e falha se alguma não for Delta |

A pipeline completa leva alguns minutos. O log de cada task (com a saída do Spark) fica no Airflow, em **Grid → task → Logs**.

Os passos 5 e 6 abaixo rodam os mesmos jobs na mão, sem o Airflow, o que é útil para testar um job isolado.

### 5. Extrair o Postgres para a landing e levar para a bronze (manual)

```bash
docker exec -it ed-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/postgres_para_landing.py
```

O job lê as 18 tabelas do schema `prf` e grava cada uma em **CSV**, o formato bruto de uma origem SQL, em `s3a://landing/prf/<tabela>/data_carga=<AAAA-MM-DD>/`. Por padrão a data é a de hoje; para outra, use `--data-carga AAAA-MM-DD`. Cada pasta tem:

- `part-*.csv`: os dados, com cabeçalho, UTF-8 e separador `,`;
- `_schema.json`: os tipos das colunas na origem, porque o CSV não guarda tipos.

Cada dia de carga fica numa pasta própria, então a landing guarda o histórico das extrações. Rodar de novo no mesmo dia substitui a pasta daquele dia. Ao final de cada tabela o job lê o CSV de volta e imprime `[landing] prf.<tabela> -> ... (N linhas)`.

```bash
docker exec -it ed-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/landing_para_bronze.py
```

O segundo job lê a carga mais recente de cada tabela na landing (ou a do `--data-carga` informado), restaura os tipos pelo `_schema.json` e grava cada uma como tabela Delta em `s3a://bronze/prf/<tabela>/`, com as colunas extras `_data_carga` e `_ingerido_em`. Ele imprime uma linha `[bronze] ... (N linhas)` por tabela. Os dois jobs levam cerca de 1 a 2 minutos cada, e o resultado aparece no console do MinIO, nos buckets `landing` e `bronze`. Se a pasta de destino ainda tiver Parquet de versões antigas do projeto (sem `_delta_log`), o job apaga a pasta antes de gravar em Delta.

### 6. Gerar a silver e a gold (manual)

```bash
docker exec -it ed-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/bronze_para_silver.py
```

```bash
docker exec -it ed-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/silver_para_gold.py
```

A gold é uma **OBT** (`s3a://gold/prf/obt_acidentes/`, particionada por `ano`): uma única tabela larga com os dados do acidente, do veículo e da pessoa na mesma linha. O grão é **1 linha por pessoa envolvida**. Veículos sem pessoa registrada e acidentes sem veículo nem pessoa também ganham uma linha cada, e a coluna `tipo_registro` diz qual é o caso.

Como os dados do acidente e do veículo se repetem nas linhas, some sempre pelas colunas de contagem 0/1:

| Para contar | Use |
|---|---|
| Acidentes | `SUM(conta_acidente)` |
| Veículos | `SUM(conta_veiculo)` |
| Pessoas | `SUM(conta_pessoa)` |
| Ilesos, feridos leves, feridos graves, mortos | `SUM(pessoa_ilesa)`, `SUM(pessoa_ferido_leve)`, `SUM(pessoa_ferido_grave)`, `SUM(pessoa_obito)` |

Ao final, o job confere se os totais da OBT batem com a silver (acidentes, veículos, pessoas e mortos) e falha se algum divergir.

Para conferir que tudo no MinIO está em Delta:

```bash
docker exec -it ed-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/validar_delta.py
```

Para ler uma tabela em outro job ou no `pyspark`, use `spark.read.format("delta").load("s3a://gold/prf/obt_acidentes")` ou SQL: ``SELECT * FROM delta.`s3a://gold/prf/obt_acidentes` ``.

Para outros jobs, coloque o script em `scripts/` e troque o nome do arquivo no comando. Para entrarem na pipeline, crie também uma task na DAG.

### Parar

```bash
docker compose down
```

O comando acima mantém os dados. Para apagar também os volumes do Postgres e do MinIO, use `docker compose down -v`.

Para recarregar só o Postgres do zero (por exemplo, depois de mudar um script em `scripts/sql`), sem apagar o MinIO:

```bash
docker compose rm -sf postgres
```

```bash
docker volume rm projeto-ed-final_postgres_data
```

```bash
docker compose up -d postgres
```

## Datasets

Os arquivos em `Datasets/` são os dados abertos de acidentes da PRF agrupados por pessoa: cada linha é **uma pessoa envolvida**, então o mesmo acidente (`id`) aparece em várias linhas.

| Arquivo | Período | Linhas | Acidentes distintos |
|---|---|---:|---:|
| `acidentes2023.csv` | 01/01/2023 a 31/12/2023 | 183.361 | 67.766 |
| `acidentes2024.csv` | 01/01/2024 a 31/12/2024 | 196.448 | 73.202 |
| `acidentes2025.csv` | 01/01/2025 a 31/12/2025 | 194.629 | 72.529 |
| `acidentes2026.csv` | 01/01/2026 a 30/09/2026 | 148.868 | 54.895 |

O arquivo de 2026 vai só até setembro, então o ano está incompleto.

Formato dos arquivos:

- **Separador:** `;`
- **Codificação:** ISO-8859-1 (Latin-1)
- **Quebra de linha:** CRLF
- **Decimais:** vírgula (ex.: `-19,09484877`)
- **Valores ausentes:** `NA` ou `Não Informado`

O campo `tracado_via` pode ter `;` dentro das aspas (ex.: `"Reta;Declive"`), então a leitura precisa respeitar as aspas.

Os quatro arquivos têm as mesmas 35 colunas:

| Grupo | Colunas |
|---|---|
| Identificação | `id`, `pesid`, `id_veiculo` |
| Data e hora | `data_inversa`, `dia_semana`, `horario`, `fase_dia` |
| Localização | `uf`, `br`, `km`, `municipio`, `latitude`, `longitude`, `sentido_via`, `uso_solo` |
| Acidente | `causa_acidente`, `tipo_acidente`, `classificacao_acidente` |
| Via e clima | `condicao_metereologica`, `tipo_pista`, `tracado_via` |
| Veículo | `tipo_veiculo`, `marca`, `ano_fabricacao_veiculo` |
| Pessoa | `tipo_envolvido`, `estado_fisico`, `idade`, `sexo` |
| Vítimas | `ilesos`, `feridos_leves`, `feridos_graves`, `mortos` |
| Órgão da PRF | `regional`, `delegacia`, `uop` |

Leitura no Spark:

```python
df = (spark.read
      .option("header", True)
      .option("sep", ";")
      .option("encoding", "ISO-8859-1")
      .option("quote", '"')
      .csv("/opt/spark-data/acidentes2023.csv"))
```

O caminho acima supõe que o CSV foi copiado para `lake/`, que é a pasta montada em `/opt/spark-data`. A pasta `Datasets/` não é montada nos containers.

## Próximos passos

- [ ] Preencher o `Dockerfile` e o `requirements.txt`
- [ ] Adicionar os jobs Spark à pasta `scripts/`
- [ ] Configurar o Spark para ler e gravar no MinIO (`s3a://`, `hadoop-aws`)
- [ ] Carregar os CSVs no PostgreSQL de origem
- [ ] Adicionar um `.env.example` ao repositório

- [x] Implementar a extração do banco de origem para a Landing
- [ ] Implementar e validar as camadas Bronze, Silver e Gold em Delta Lake
- [ ] Implementar o histórico das dimensões com SCD tipo 2 e a carga incremental dos fatos
- [ ] Configurar a orquestração e o agendamento da pipeline
- [ ] Definir quatro KPIs e duas métricas e construir o dashboard de uma página
- [ ] Validar a integração dos dados tratados com o Databricks
- [ ] Publicar a documentação com MkDocs Material

## Documentação

O [guia de normalização e execução no DBeaver](docs/guia_dbeaver_normalizacao.md) documenta a preparação do banco de origem. A documentação completa será organizada com MkDocs Material, e o link do site será incluído após a publicação.

## Equipe

- Evandro Luiz
- Guilherme Brognoli
- Guilherme Victor Machado
- Maicou Hahn Fortuna
- Yasmin Bez Fontana

## Referência de organização e documentação

[Modelo disponibilizado pelo professor para README, estrutura de pastas e MkDocs](https://github.com/jlsilva01/projeto-ed-satc).
- [x] Preencher o `Dockerfile` e o `requirements.txt`
- [x] Criar a pasta `scripts/` com os jobs Spark
- [x] Configurar o Spark para ler e gravar no MinIO (`s3a://`, `hadoop-aws`)
- [x] Carregar os CSVs no PostgreSQL de origem
- [x] Adicionar um `.env.example` ao repositório
- [x] Job da camada silver (bronze → `s3a://silver/`)
- [x] Job da camada gold (OBT em `s3a://gold/prf/obt_acidentes/`)
- [x] Gravar as camadas bronze, silver e gold em Delta Lake
- [x] Orquestrar a pipeline no Airflow (DAG `pipeline_acidentes_prf`, uma task por camada)
