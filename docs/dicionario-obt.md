# Dicionário de dados da OBT

A camada gold é uma **OBT** (One Big Table) chamada `obt_acidentes`, gravada em `s3a://gold/prf/obt_acidentes/` e particionada por `ano`. Ela é gerada pelo job `scripts/silver_para_gold.py` a partir das três tabelas da silver (`acidente`, `veiculo` e `envolvido`).

## Grão: o que é uma linha

Cada linha é **uma pessoa envolvida em um acidente**, com os dados do acidente e do veículo repetidos. Para nenhum registro se perder, há mais dois tipos de linha, indicados pela coluna `tipo_registro`:

| `tipo_registro` | Quando aparece | Colunas nulas |
|---|---|---|
| `pessoa` | Uma pessoa envolvida (o caso normal) | As de veículo, se a pessoa não estava em um veículo (pedestre, por exemplo) |
| `veiculo_sem_pessoa` | Veículo registrado sem nenhuma pessoa ligada a ele | As de pessoa |
| `acidente_sem_veiculo` | Acidente sem veículo e sem pessoa registrados | As de veículo e as de pessoa |

## Como somar sem contar duas vezes

Como os dados do acidente se repetem em todas as linhas dele, **nunca conte linhas** (`COUNT(*)`) para saber quantos acidentes houve. Use as colunas de contagem, que valem 0 ou 1:

| Para contar | Use |
|---|---|
| Acidentes | `SUM(conta_acidente)` |
| Veículos | `SUM(conta_veiculo)` |
| Pessoas envolvidas | `SUM(conta_pessoa)` |
| Ilesos / feridos leves / feridos graves / mortos | `SUM(pessoa_ilesa)` / `SUM(pessoa_ferido_leve)` / `SUM(pessoa_ferido_grave)` / `SUM(pessoa_obito)` |

As colunas `acidente_*` e `veiculo_*` são totais já prontos do acidente ou do veículo e se repetem em várias linhas. Elas servem para filtrar (por exemplo, "acidentes com mais de 3 veículos"), não para somar.

!!! note "Contagens com filtros"
    Os contadores 0/1 só preservam os totais quando a linha marcada continua no recorte.
    Filtros por pessoa ou tipo de veículo podem remover essa linha. Para esses casos,
    conte IDs distintos de acidente e veículo. O dashboard usa esse critério.


## Colunas

### Identificação e tipo da linha

| Coluna | Tipo | Descrição |
|---|---|---|
| `id_acidente` | inteiro | Identificador do acidente na PRF (coluna `id` do CSV original). |
| `id_veiculo` | inteiro | Identificador do veículo na PRF. Nulo quando a linha não tem veículo. |
| `id_pessoa` | inteiro | Identificador da pessoa na PRF (coluna `pesid` do CSV original). Nulo quando a linha não tem pessoa. |
| `tipo_registro` | texto | Tipo da linha: `pessoa`, `veiculo_sem_pessoa` ou `acidente_sem_veiculo`. |

### Contadores (0 ou 1)

| Coluna | Tipo | Descrição |
|---|---|---|
| `conta_acidente` | inteiro | 1 em exatamente uma linha de cada acidente, 0 nas demais. |
| `conta_veiculo` | inteiro | 1 em exatamente uma linha de cada veículo, 0 nas demais e nas linhas sem veículo. |
| `conta_pessoa` | inteiro | 1 quando a linha é uma pessoa. |
| `pessoa_ilesa` | inteiro | 1 quando o estado físico da pessoa é `Ileso`. |
| `pessoa_ferido_leve` | inteiro | 1 quando o estado físico da pessoa é `Lesões Leves`. |
| `pessoa_ferido_grave` | inteiro | 1 quando o estado físico da pessoa é `Lesões Graves`. |
| `pessoa_obito` | inteiro | 1 quando o estado físico da pessoa é `Óbito`. |

### Quando

| Coluna | Tipo | Descrição |
|---|---|---|
| `data_acidente` | data | Data do acidente (coluna `data_inversa` do CSV original). |
| `horario` | texto | Hora do acidente no formato `HH:mm:ss`. |
| `ano` | inteiro | Ano do acidente. É a coluna de partição da tabela. |
| `mes` | inteiro | Mês do acidente, de 1 a 12. |
| `dia_semana_num` | inteiro | Dia da semana em número: 1 = domingo, 2 = segunda-feira, ..., 7 = sábado. |
| `dia_semana` | texto | Dia da semana por extenso, em minúsculas (ex.: `quarta-feira`). |
| `hora` | inteiro | Hora cheia do acidente, de 0 a 23. |
| `fase_dia` | texto | Fase do dia informada pela PRF (ex.: `Pleno dia`, `Plena Noite`, `Amanhecer`, `Anoitecer`). |

### Onde

| Coluna | Tipo | Descrição |
|---|---|---|
| `uf` | texto | Sigla da unidade federativa (ex.: `SC`). |
| `nome_municipio` | texto | Nome do município, em maiúsculas, como vem da PRF. |
| `br` | inteiro | Número da rodovia federal (ex.: `101`). Nulo quando não informado. |
| `km` | decimal | Quilômetro da rodovia onde ocorreu o acidente, com uma casa decimal. |
| `trecho_km_inicio` | inteiro | Início do trecho de 10 km que contém o `km` (ex.: km 546,2 → 540). Usado para achar trechos críticos. |
| `latitude` | decimal | Latitude do local do acidente. |
| `longitude` | decimal | Longitude do local do acidente. |
| `regional` | texto | Código da superintendência regional da PRF (ex.: `SPRF-SC`). |
| `delegacia` | texto | Código da delegacia da PRF (ex.: `DEL01-SC`). |
| `uop` | texto | Código da unidade operacional da PRF (ex.: `UOP01-DEL01-SC`). Nulo quando não informado. |

### O acidente

| Coluna | Tipo | Descrição |
|---|---|---|
| `causa_acidente` | texto | Causa principal apontada pela PRF (ex.: `Reação tardia ou ineficiente do condutor`). |
| `tipo_acidente` | texto | Tipo do acidente (ex.: `Colisão traseira`, `Tombamento`). |
| `classificacao_acidente` | texto | Gravidade segundo a PRF: `Sem Vítimas`, `Com Vítimas Feridas` ou `Com Vítimas Fatais`. Nulo quando não informado. |
| `condicao_meteorologica` | texto | Condição do tempo no momento (ex.: `Céu Claro`, `Chuva`). |
| `sentido_via` | texto | Sentido da via: `Crescente` ou `Decrescente`. |
| `tipo_pista` | texto | Tipo da pista: `Simples`, `Dupla` ou `Múltipla`. |
| `uso_solo_urbano` | booleano | `true` quando o acidente foi em área urbana (coluna `uso_solo` = `Sim` no CSV original). |
| `tracado_via` | texto | Traçado da via. Pode ter mais de um valor, separados por `;` em ordem alfabética (ex.: `Declive;Reta`). |
| `acidente_fatal` | booleano | `true` quando o acidente teve pelo menos um morto. |
| `acidente_qtd_veiculos` | inteiro | Total de veículos do acidente. Repete em todas as linhas do acidente. |
| `acidente_qtd_envolvidos` | inteiro | Total de pessoas envolvidas no acidente. Repete em todas as linhas do acidente. |
| `acidente_ilesos` | inteiro | Total de ilesos no acidente. Repete em todas as linhas do acidente. |
| `acidente_feridos_leves` | inteiro | Total de feridos leves no acidente. Repete em todas as linhas do acidente. |
| `acidente_feridos_graves` | inteiro | Total de feridos graves no acidente. Repete em todas as linhas do acidente. |
| `acidente_mortos` | inteiro | Total de mortos no acidente. Repete em todas as linhas do acidente. |

### O veículo

| Coluna | Tipo | Descrição |
|---|---|---|
| `tipo_veiculo` | texto | Tipo do veículo (ex.: `Automóvel`, `Motocicleta`, `Caminhão`). `Sem veículo` para pessoas que não estavam em um veículo; `Não Informado` quando a PRF não informou. |
| `fabricante` | texto | Fabricante do veículo: a parte antes da primeira `/` da coluna `marca` do CSV original (ex.: `SCANIA`). |
| `modelo` | texto | Modelo do veículo: a parte depois da primeira `/` da coluna `marca` (ex.: `R500 A6X4`). |
| `ano_fabricacao` | inteiro | Ano de fabricação do veículo. Nulo quando não informado. |
| `idade_veiculo` | inteiro | Idade do veículo no ano do acidente (`ano` − `ano_fabricacao`). Nula quando não há ano de fabricação ou o resultado é negativo. |
| `faixa_idade_veiculo` | texto | Faixa da idade do veículo: `0-3 anos`, `4-10 anos`, `11-20 anos`, `21+ anos` ou `Não Informado`. |
| `veiculo_qtd_envolvidos` | inteiro | Total de pessoas ligadas ao veículo. Repete em todas as linhas do veículo. |
| `veiculo_mortos` | inteiro | Total de mortos ligados ao veículo. Repete em todas as linhas do veículo. |

### A pessoa

| Coluna | Tipo | Descrição |
|---|---|---|
| `tipo_envolvido` | texto | Papel da pessoa no acidente (ex.: `Condutor`, `Passageiro`, `Pedestre`). |
| `estado_fisico` | texto | Estado da pessoa após o acidente (ex.: `Ileso`, `Lesões Leves`, `Lesões Graves`, `Óbito`, `Não Informado`). |
| `idade` | inteiro | Idade da pessoa, de 1 a 120. Nula quando não informada. |
| `faixa_etaria` | texto | Faixa da idade: `0-17`, `18-24`, `25-34`, `35-44`, `45-59`, `60+` ou `Não Informado`. |
| `sexo` | texto | `Masculino`, `Feminino` ou `Não Informado` (o valor `Ignorado` da PRF vira `Não Informado`). |

### Controle

| Coluna | Tipo | Descrição |
|---|---|---|
| `_atualizado_em` | timestamp | Data e hora em que a linha foi gerada pelo job da gold. |

## Exemplos de consulta

Acidentes, mortos e índice de mortalidade por ano e UF:

```sql
SELECT ano, uf,
       SUM(conta_acidente) AS qtd_acidentes,
       SUM(pessoa_obito)   AS mortos,
       ROUND(SUM(pessoa_obito) * 100.0 / SUM(conta_acidente), 2) AS indice_mortalidade
FROM obt_acidentes
GROUP BY ano, uf;
```

Veículos por tipo:

```sql
SELECT tipo_veiculo, SUM(conta_veiculo) AS qtd_veiculos
FROM obt_acidentes
GROUP BY tipo_veiculo;
```


## Colunas da atualização incremental

| Coluna | Tipo | Finalidade |
|---|---|---|
| `chave_registro` | texto | Identificar uma linha da OBT pelo tipo e pelo ID de pessoa, veículo ou acidente |
| `sk_veiculo` | texto | Referenciar a versão do veículo utilizada na atualização do registro |
| `_hash_registro` | texto | Comparar os atributos e evitar regravar uma linha sem alterações |

As versões completas dos atributos ficam em `dim_veiculo`. A OBT representa o
estado corrigido dos fatos e não repete uma linha para cada versão histórica.
[Detalhes do SCD2 e do controle incremental](carga-incremental.md).
