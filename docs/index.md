<div class="project-intro" markdown>

<p class="project-kicker">Projeto final · Engenharia de Dados</p>

# Acidentes nas rodovias federais brasileiras

Dados públicos da PRF como ponto de partida para uma pipeline de dados e análises sobre segurança nas rodovias.

</div>

## Objetivo

Construir uma pipeline sobre acidentes nas rodovias federais brasileiras, desde a organização dos registros em um banco normalizado até a disponibilização de informações para análise.

O projeto busca analisar a ocorrência e a gravidade dos acidentes em diferentes períodos e localidades. A utilidade pública está em facilitar a compreensão desses registros e apoiar discussões sobre segurança viária.

## O que está documentado

<div class="grid cards" markdown>

- **Dataset**

    Origem, período, organização dos arquivos e cuidados ao interpretar os registros.

    [Conhecer os dados](dataset.md)

- **Banco de origem**

    Visão geral das entidades e guia de normalização com SQL e modelo ER.

    [Consultar o modelo](banco-origem.md)

- **Arquitetura e pipeline**

    Papel das ferramentas, DAG do Airflow e camadas Landing, Bronze, Silver e Gold.

    [Ver o fluxo](arquitetura.md)

- **Equipe**

    Participantes do grupo e organização das contribuições no GitHub.

    [Conhecer a equipe](equipe.md)

</div>

## Fluxo do projeto

```mermaid
flowchart TD
    A["PostgreSQL: 18 tabelas normalizadas"] --> B["Landing: CSV no MinIO"]
    B --> C["Bronze: Delta Lake"]
    C --> D["Silver: dados tratados em Delta"]
    D --> E["Gold: OBT e histórico SCD2"]
    E --> F["Streamlit: quatro KPIs e duas métricas"]
```

O Airflow orquestra as cinco tarefas da pipeline com agendamento diário.
O Spark realiza a extração e as transformações; o MinIO armazena os arquivos.
O Streamlit consulta a Gold diretamente, interpretando a tabela Delta com a
biblioteca `deltalake`.

## Consultar a documentação

- [Execução e acessos](execucao.md): preparar o ambiente, rodar a DAG e abrir o painel.
- [Dicionário da Gold](dicionario-obt.md): grão, atributos e cuidados com as contagens.
- [Histórico e carga incremental](carga-incremental.md): versões dos veículos e atualização da OBT.
- [Dashboard e indicadores](dashboard.md): fórmulas, filtros e comparação anual.
- [Demonstração e validações](demonstracao.md): roteiro para apresentar a jornada dos dados.
- [Publicação do MkDocs](publicacao.md): build e publicação pelo responsável do grupo.
