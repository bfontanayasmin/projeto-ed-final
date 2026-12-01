# Dashboard de acidentes da PRF

O painel usa Streamlit e consulta a OBT da Gold diretamente no MinIO.
O layout foi compactado para apresentação em uma tela, com os filtros no menu
lateral sempre aberto à esquerda. Para exibir na TV, use tela cheia no navegador (F11).

Ele não lê os CSVs de origem nem grava nas tabelas da pipeline.
A biblioteca `deltalake` interpreta o log Delta para ler somente os arquivos
que fazem parte da versão consultada, incluindo as correções e exclusões.

## Indicadores

| Indicador | Cálculo | O que acompanhamos |
|---|---|---|
| Mortes por 100 acidentes | Pessoas mortas ÷ acidentes distintos × 100 | Gravidade dos resultados dos acidentes |
| Percentual de acidentes com mortes | Acidentes com pelo menos um óbito no recorte ÷ acidentes distintos × 100 | Participação dos acidentes fatais |
| Percentual de pessoas com ferimentos graves | Pessoas com lesões graves ÷ pessoas envolvidas × 100 | Participação das lesões graves |
| Variação vs. ano anterior | (Acidentes atuais − acidentes anteriores) ÷ acidentes anteriores × 100 | Aumento ou redução do número de acidentes |

As duas métricas de volume são o **total de acidentes por mês** (gráfico de linha)
e o **total de pessoas envolvidas por UF** (gráfico de barras). As contagens usam
identificadores distintos. O painel tem quatro cartões de KPI na parte superior
e dois gráficos abaixo, sem os dois cartões extras de totais.

A redução dos indicadores de gravidade e da quantidade de acidentes é a direção
de interesse para acompanhar a segurança viária. O grupo não definiu metas
numéricas. Esses indicadores não são taxas por população, frota, tráfego ou
quilômetros percorridos e não demonstram, sozinhos, que uma intervenção causou
uma melhoria.

Mortes por 100 acidentes não é porcentagem de acidentes: um acidente pode ter
mais de uma morte e o indicador pode passar de 100.

## Filtros e contagens

O menu lateral permite selecionar um período, uma UF e um tipo de veículo.
As opções `Todas` e `Todos` incluem todas as UFs e todos os tipos, respectivamente.
Os cartões e os gráficos seguem os mesmos filtros.

O período inicial cobre toda a Gold, da primeira à última data disponível.
Por exemplo, com cobertura de 01/01/2023 a 30/09/2026, o painel começa com esse
intervalo selecionado. O período continua editável no menu. Um ano mais recente
incompleto aparece somente até a data disponível.

A OBT tem várias linhas para um mesmo acidente. Por isso, não somamos os campos
repetidos `acidente_mortos` nem usamos o total de linhas como total de acidentes.
Contamos os IDs distintos e calculamos os óbitos e as lesões pelas pessoas.

Quando o filtro limita os tipos de veículo, as pessoas de outros tipos ficam de
fora. Nesse recorte, um acidente é fatal se houver pelo menos uma pessoa morta
entre as linhas selecionadas. O total do recorte não representa todos os
ocupantes dos acidentes selecionados. Pedestres e outras pessoas sem veículo
podem aparecer como `Sem veículo`, conforme a Gold.

## Comparação de períodos

O KPI de variação usa somente a parte do ano mais recente que entra na seleção.
Com a seleção de 01/01/2023 a 30/09/2026, ele compara **01/01/2026 a 30/09/2026**
com **01/01/2025 a 30/09/2025**. Os outros três KPIs e os dois gráficos continuam
usando todo o período selecionado. Os dois intervalos da comparação aparecem
no rodapé para deixar essa diferença clara.

Se a seleção for 05/04/2026 a 30/09/2026, a referência será 05/04/2025 a
30/09/2025. Os filtros de UF e veículo são iguais nos dois intervalos.
Quando houver 29 de fevereiro e o ano anterior não for bissexto, usamos 28 de
fevereiro como a data correspondente.

Se o intervalo de referência estiver fora da cobertura da Gold ou não tiver
acidentes no recorte, a variação continua mostrando `N/D`. Os demais indicadores
também mostram `N/D` quando seu denominador é zero.

A cobertura exibida vai da menor à maior data disponível. Isso não garante que a
fonte esteja completa em todos os dias desse intervalo. Compare períodos com
cuidado, principalmente quando o dataset do ano mais recente for parcial.

## Execução com Docker

Na pasta do projeto, com o `.env` já configurado:

```bash
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml up -d --build dashboard
```

Abra [http://localhost:8501](http://localhost:8501).

O serviço aproveita o MinIO e a rede do Compose existente. Usa as credenciais do
`.env`, sem colocar senhas no código. A porta do painel é publicada apenas no
computador que executa o Docker. Isso não impede a comunicação entre os serviços
na rede interna. Compartilhar o painel em outra máquina exige uma configuração
própria de rede e acesso.

A Gold precisa ter sido alimentada pela pipeline. O painel não dispara as tarefas
do Airflow. Consulte os resultados depois que a tarefa Gold terminar com sucesso.

Para ver o estado do serviço e os logs:

```bash
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml ps dashboard
docker compose -f docker-compose.yml -f docker-compose.dashboard.yml logs --tail=80 dashboard
```

## Atualização dos dados

A página consulta a versão Delta ao interagir com os filtros. A leitura dos dados
fica em cache pela versão, evitando baixar tudo novamente a cada filtro.
Uma nova versão da Gold gera uma nova leitura. O botão **Atualizar dados** limpa
o cache e consulta a Gold novamente. Não há atualização automática em segundo plano.

O caminho padrão é `s3://gold/prf/obt_acidentes`. O Spark usa `s3a://` para esse
mesmo local; o painel usa `s3://` com a biblioteca `deltalake`.
O acesso dentro do Docker usa `http://minio:9000`.

## Testes

```bash
uv run --no-project --with-requirements requirements-test-dashboard.txt python -m pytest -q tests/test_dashboard.py
```

Os testes verificam as contagens sem duplicação, filtros por veículo, recortes
vazios, comparação de períodos, leitura de versões Delta e interação com o painel.
Usam dados pequenos de teste e não precisam das credenciais ou dos buckets reais.

A validação da conexão com o MinIO e dos totais reais deve ser feita no ambiente
do projeto. Com todas as UFs e tipos, ajuste o período para toda a cobertura da
Gold. A soma dos acidentes no gráfico mensal e das pessoas no gráfico por UF deve
coincidir com os totais registrados nos logs da tarefa Gold.

## Limites desta versão

O painel carrega em memória somente as oito colunas necessárias da OBT. Esse
formato é adequado para testar o conjunto atual; para volumes maiores, será
necessário medir o uso de memória e avaliar agregações ou consultas por período.
A nova dimensão SCD2 não é necessária para abrir o painel: a consulta usa as
colunas da OBT já existentes antes da PR do histórico.

## Referências

- [Streamlit: indicadores](https://docs.streamlit.io/develop/api-reference/data/st.metric)
- [Streamlit: gráficos Plotly](https://docs.streamlit.io/develop/api-reference/charts/st.plotly_chart)
- [Delta Lake: leitura de tabelas](https://delta-io.github.io/delta-rs/latest/usage/loading-table/)
- [Delta Lake: acesso ao armazenamento S3](https://delta-io.github.io/delta-rs/latest/integrations/object-storage/s3/)
