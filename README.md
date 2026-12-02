# projeto-ed-final

Projeto final da disciplina de Engenharia de Dados: um ambiente local de dados, montado com Docker, para processar os registros de acidentes nas rodovias federais brasileiras (2023 a 2026, dados da PRF).

## Objetivo

Construir uma pipeline de dados sobre acidentes nas rodovias federais brasileiras, desde a organização dos registros em um banco normalizado até a disponibilização de informações para análise. O projeto busca analisar a ocorrência e a gravidade dos acidentes em diferentes períodos e localidades.

## Fluxo dos dados

```mermaid
flowchart TD
    A["CSV públicos da PRF"] --> B["PostgreSQL: banco normalizado"]
    B --> C["MinIO: Landing em CSV"]
    C --> D["MinIO: Bronze em Delta"]
    D --> E["MinIO: Silver em Delta"]
    E --> F["MinIO: Gold em Delta"]
    F --> G["Streamlit: dashboard"]
```

O Apache Spark processa os dados entre as camadas, e o Apache Airflow orquestra
as tarefas com agendamento diário. O dashboard em Streamlit lê diretamente a OBT
Delta da Gold no MinIO, usando a biblioteca Python `deltalake`.

A Gold mantém o histórico SCD tipo 2 dos veículos e atualiza a OBT apenas para os
acidentes afetados por mudanças. As etapas anteriores continuam lendo as tabelas
completas da origem e gravando as camadas Landing, Bronze e Silver.

O ambiente utiliza:

- **PostgreSQL:** banco de dados de origem.
- **MinIO:** object storage que faz o papel de data lake, com as tabelas em **Delta Lake**.
- **Apache Spark:** cluster com um master e um worker para o processamento.
- **Apache Airflow:** orquestra a pipeline numa DAG, com uma task por camada.
- **Streamlit:** painel de uma página com quatro KPIs, duas métricas e filtros.
- **Datasets:** os CSVs de acidentes, já versionados no repositório.


| Camada | Onde | Formato | Modelo |
|---|---|---|---|
| Landing | `s3a://landing/prf/<tabela>/data_carga=<AAAA-MM-DD>/` | CSV (formato bruto da origem SQL) + `_schema.json` | Extração das 18 tabelas 3FN do schema `prf`, uma pasta por dia de carga |
| Bronze | `s3a://bronze/prf/<tabela>/` | Delta | Cópia fiel da landing, com os tipos da origem e as colunas `_data_carga` e `_ingerido_em` |
| Silver | `s3a://silver/prf/{acidente,veiculo,envolvido}/` | Delta, particionado por `ano` | 3 tabelas desnormalizadas, uma por grão |
| Gold | `s3a://gold/prf/obt_acidentes/` | Delta, particionado por `ano` | OBT com os dados de acidente, veículo e pessoa; inclui linhas para veículos ou acidentes sem pessoas registradas |
| Histórico na Gold | `s3a://gold/prf/dim_veiculo/` | Delta | Versões SCD tipo 2 dos veículos |

A carga dos CSVs no Postgres acontece sozinha na primeira subida do container. Do Postgres em diante, a pipeline é a DAG `pipeline_acidentes_prf` do Airflow:

| Ordem | Tarefa |
|---|---|
| 1 | `extracao_postgres_para_landing` |
| 2 | `ingestao_landing_para_bronze` |
| 3 | `transformacao_bronze_para_silver` |
| 4 | `transformacao_silver_para_gold` |
| 5 | `validacao_delta_lake` |

O Postgres sobe já com os CSVs carregados e normalizados (schema `prf`, 18 tabelas). O MinIO cria os buckets `landing`, `bronze`, `silver` e `gold`. A DAG do Airflow roda os jobs Spark de cada camada e, no fim, confere que as 23 tabelas do data lake estão em Delta.

## Estrutura do projeto

| Local | Conteúdo |
|---|---|
| `docker-compose.yml` e `Dockerfile` | PostgreSQL, MinIO, Spark e Airflow |
| `docker-compose.dashboard.yml` e `dashboard/` | Serviço do painel, leitura da Gold e cálculos dos indicadores |
| `conf/` | Configuração do Spark, Delta e acesso ao MinIO |
| `airflow/dags/` | DAG `pipeline_acidentes_prf` |
| `Datasets/` | CSVs da PRF de 2023 a 2026 |
| `scripts/sql/` | Criação, carga, normalização e validação do banco de origem |
| `scripts/` | Jobs das camadas, validação Delta e carga incremental |
| `tests/` | Testes do histórico, da carga incremental e do dashboard |
| `docs/` e `mkdocs.yml` | Documentação com Material for MkDocs |
| `requirements*.txt` | Dependências dos jobs, da documentação e dos testes |
| `.env.example` | Modelo das variáveis de ambiente |
| `lake/` | Pasta de trabalho local, ignorada pelo Git; os dados das camadas ficam no MinIO |

Os scripts SQL de criação, carga e validação do banco normalizado estão em `scripts/sql/`. O modelo e as instruções de execução estão no [Guia de normalização e execução no DBeaver](docs/guia_dbeaver_normalizacao.md).

## Modelagem do banco de origem

Os CSVs públicos da PRF são carregados e normalizados na **3ª Forma Normal (3FN)** no PostgreSQL, dentro do schema `prf`, resultando em **18 tabelas** organizadas em torno da entidade central `acidente`.

![Diagrama entidade-relacionamento do schema prf](docs/assets/Diagrama_PRF.png)

| Grupo | Tabelas | Papel no modelo |
|---|---|---|
| Núcleo do evento | `acidente`, `veiculo`, `envolvido` | Registros principais do acidente, dos veículos e das pessoas envolvidas (com `atualizado_em` para controle de mudanças) |
| Localização | `uf`, `municipio` | Hierarquia geográfica vinculada ao acidente (`municipio` → `uf`) |
| Estrutura da PRF | `regional_prf`, `delegacia_prf`, `uop_prf` | Hierarquia organizacional responsável pelo atendimento (`uop_prf` → `delegacia_prf` → `regional_prf`) |
| Características do acidente | `causa_acidente`, `tipo_acidente`, `condicao_meteorologica` | Domínios de classificação do evento |
| Traçado da via (N:N) | `tracado_via`, `acidente_tracado_via` | Tabela associativa para múltiplos traçados por acidente (ex.: `"Reta;Declive"`) |
| Domínios de veículo | `tipo_veiculo`, `fabricante_veiculo`, `modelo_veiculo` | Classificação e hierarquia do veículo (`modelo_veiculo` → `fabricante_veiculo`) |
| Domínios de pessoa | `tipo_envolvido`, `estado_fisico` | Papel e gravidade das lesões de cada pessoa envolvida |

Os scripts SQL de criação, carga e validação estão em `scripts/sql/`, e os detalhes de execução constam no [Guia de normalização e execução no DBeaver](docs/guia_dbeaver_normalizacao.md).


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
| `dashboard` | Gerado pelo Compose | Build de `dashboard/Dockerfile` | `8501` | Dashboard Streamlit com leitura direta da Gold |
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
| `transformacao_silver_para_gold` | `silver_para_gold.py` | Atualiza a OBT de forma incremental, mantém o histórico SCD2 e confere os totais contra a Silver |
| `validacao_delta_lake` | `validar_delta.py` | Roda `DESCRIBE DETAIL` / `DESCRIBE HISTORY` nas 23 tabelas e falha se alguma não for Delta |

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

A Gold é uma **OBT** (`s3a://gold/prf/obt_acidentes/`, particionada por `ano`): uma única tabela larga com os dados do acidente, do veículo e da pessoa na mesma linha. O grão é **1 linha por pessoa envolvida**. Veículos sem pessoa registrada e acidentes sem veículo nem pessoa também ganham uma linha cada, e a coluna `tipo_registro` diz qual é o caso.

Como os dados do acidente e do veículo se repetem nas linhas, os contadores abaixo servem para totais em recortes que preservem a linha marcada. Se um filtro por pessoa ou veículo remover essa linha, use `COUNT(DISTINCT id_acidente)` e `COUNT(DISTINCT id_veiculo)`. O dashboard usa IDs distintos para evitar esse problema.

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

O comando acima mantém os dados. Se o dashboard estiver em execução, use:

```bash
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml stop
```

A limpeza com `docker compose down -v` apaga os volumes e os dados persistidos. Não use essa limpeza entre as execuções da demonstração incremental.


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

O caminho acima supõe que o CSV foi copiado para `lake/`, que é a pasta montada em `/opt/spark-data`. A pasta `Datasets/` é montada somente no PostgreSQL, em `/datasets`, para a carga inicial.

## Dashboard

O painel tem quatro cartões de KPI e dois gráficos, com filtros de período, UF e
tipo de veículo. O período inicial cobre toda a Gold, de 01/01/2023 a 30/09/2026
nos dados utilizados pelo grupo. O arquivo de 2026 é parcial.

| Tipo | Indicador |
|---|---|
| KPI | Mortes por 100 acidentes |
| KPI | Percentual de acidentes com mortes |
| KPI | Percentual de pessoas com lesões graves |
| KPI | Variação de acidentes em relação ao mesmo intervalo do ano anterior |
| Métrica | Total de acidentes por mês |
| Métrica | Total de pessoas envolvidas por UF |

A variação usa a parte do ano mais recente presente na seleção. Com todo o
histórico selecionado, compara janeiro a setembro de 2026 com janeiro a setembro
de 2025. Os demais indicadores e os gráficos usam todo o período selecionado.

Após a pipeline terminar com sucesso, suba o painel:

```bash
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml up -d --build dashboard
```

Abra [http://localhost:8501](http://localhost:8501). Para a apresentação em uma
única tela, use o navegador em tela cheia (F11). O serviço acessa o MinIO pela
rede interna do Docker e usa as credenciais do `.env`.

O painel lê `s3://gold/prf/obt_acidentes` com `deltalake`, respeitando o log Delta.
Não existe servidor SQL intermediário. O PostgreSQL é o banco de origem da pipeline.

[Detalhes dos indicadores e dos filtros](docs/dashboard.md).

## Histórico e carga incremental

A tabela `dim_veiculo` guarda as versões dos atributos do veículo. Quando há uma
mudança, a versão anterior é encerrada e uma nova é criada, preservando o histórico.
A OBT passa a referenciar a versão atual usada na correção.

O controle `gold/prf/_controle/estado_silver` compara chaves e hashes para detectar
inclusões, alterações e exclusões. A leitura da Silver continua completa, mas a
OBT é recalculada somente para os acidentes afetados. Sem mudanças, seus registros
não são regravados. O controle só é salvo depois da conferência dos totais.

[Funcionamento, testes e limites da carga incremental](docs/carga-incremental.md).

## Testes

Com `uv` instalado e Java compatível com o Spark disponível para os testes de carga:

```bash
uv run --no-project --with-requirements requirements-test.txt python -m pytest -q tests/test_carga_incremental.py
uv run --no-project --with-requirements requirements-test-dashboard.txt python -m pytest -q tests/test_dashboard.py
```

Os testes usam dados pequenos de teste e não acessam o banco ou os buckets do grupo.
A integração com PostgreSQL, MinIO e Airflow é conferida pela execução da pipeline.

## Documentação

A documentação utiliza Material for MkDocs e reúne arquitetura, modelo do banco,
dicionário da OBT, execução, histórico, indicadores e demonstração.

- [Site da documentação](https://bfontanayasmin.github.io/projeto-ed-final/).
- [Arquivos da documentação](docs/index.md).
- [Guia de normalização e execução no DBeaver](docs/guia_dbeaver_normalizacao.md).
- [Execução e acessos](docs/execucao.md).
- [Roteiro de demonstração](docs/demonstracao.md).
- [Publicação da documentação](docs/publicacao.md).

Para conferir o build:

```bash
uv run --no-project --with-requirements requirements-docs.txt mkdocs build --strict
```

## Equipe

- Evandro Luiz
- Guilherme Brognoli
- Guilherme Victor Machado
- Maicou Hahn Fortuna
- Yasmin Bez Fontana

## Referência de organização e documentação

[Modelo disponibilizado pelo professor para README, estrutura de pastas e MkDocs](https://github.com/jlsilva01/projeto-ed-satc).

## Licença

O código do projeto está sob a licença [MIT](LICENSE).
