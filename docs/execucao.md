# Execução e acessos

Os comandos abaixo são executados no Ubuntu/WSL, na pasta do projeto.
O ambiente utiliza Docker e Docker Compose. O banco e o MinIO persistem seus
dados em volumes, mesmo quando os containers são parados.

## Preparar o ambiente

Na primeira configuração, crie o arquivo de variáveis:

```bash
cp .env.example .env
nano .env
```

Defina as senhas do PostgreSQL, MinIO e Airflow e a chave `AIRFLOW_SECRET_KEY`.
Para gerar a chave, é possível usar `openssl rand -hex 32` e copiar o resultado
para essa variável. A senha do MinIO precisa ter pelo menos oito caracteres.
O `.env` é ignorado pelo Git e cada integrante configura suas próprias credenciais.
Se ele já estiver configurado, preserve o arquivo existente.

## Subir os serviços

```bash
docker compose up -d --build
docker compose ps -a
```

Na primeira subida, o PostgreSQL executa a criação, a carga da staging e a
normalização dos CSVs. O Spark aguarda o PostgreSQL e o MinIO ficarem saudáveis.
Nas próximas subidas, os dados existentes no volume são mantidos.

```bash
docker compose logs --tail=80 postgres
```

O serviço `airflow-init` termina com código zero quando a inicialização é
concluída; ele não precisa permanecer em execução.

## Acessar os serviços

| Serviço | Endereço na máquina que executa o Docker |
|---|---|
| Airflow | [http://localhost:8085](http://localhost:8085) |
| MinIO | [http://localhost:9001](http://localhost:9001) |
| Spark Master | [http://localhost:8080](http://localhost:8080) |
| Spark Worker | [http://localhost:8081](http://localhost:8081) |
| Dashboard | [http://localhost:8501](http://localhost:8501), após subir o serviço do painel |
| PostgreSQL | `localhost:5090`, ou a porta definida em `POSTGRES_HOST_PORT` |

Os logins do Airflow e do MinIO usam as variáveis configuradas no `.env`.

## Executar a pipeline

1. Abra o Airflow e localize a DAG `pipeline_acidentes_prf`.
2. Ative a DAG para permitir o agendamento diário.
3. Para uma execução manual, clique uma vez em **Trigger DAG**.
4. Aguarde as cinco tarefas terminarem com sucesso.

As tarefas seguem esta ordem: extração para Landing, ingestão na Bronze,
transformação para Silver, atualização da Gold e validação Delta.
Se já houver uma execução em andamento ou agendada, acompanhe-a antes de disparar
outra. O botão de atualização automática da página não cria novas execuções.

Para abrir os logs, selecione o quadrado da tarefa em uma execução e abra a aba
**Logs**. `Event Log` mostra eventos do Airflow; `XCom` não substitui o log do Spark.
Confira o estado final da tarefa e as mensagens do job.

## Abrir o dashboard

Depois que a Gold estiver pronta:

```bash
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml up -d --build dashboard
```

Abra [http://localhost:8501](http://localhost:8501) e use F11 para tela cheia.
Os filtros ficam à esquerda. O período inicial cobre toda a Gold.
As fórmulas e os critérios de comparação estão em [Dashboard e indicadores](dashboard.md).

Quando uma nova execução da pipeline terminar, clique em **Atualizar dados** no
painel. A leitura considera a versão Delta da OBT, sem precisar exportar arquivos.

## Conferir os dados

Para consultar as três tabelas principais da origem sem expor a senha:

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
SELECT 'acidente' AS tabela, COUNT(*) FROM prf.acidente
UNION ALL SELECT 'veiculo', COUNT(*) FROM prf.veiculo
UNION ALL SELECT 'envolvido', COUNT(*) FROM prf.envolvido;
SQL
```

A validação ao final da DAG informa o formato e o histórico das 23 tabelas de
dados em Delta. O controle interno da carga incremental é uma tabela adicional.

## Parar e retomar

Antes de interromper o ambiente durante os testes, pause a DAG no Airflow para
não criar novas execuções agendadas. Aguarde as tarefas em andamento terminarem.

```bash
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml stop
```

Para retomar os serviços já criados:

```bash
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml start
```

Parar containers não apaga os volumes. A limpeza com `down -v` remove os dados
persistidos e não deve ser usada entre as cargas da demonstração do histórico.
