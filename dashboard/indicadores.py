"""Cálculos do painel a partir das linhas da OBT filtradas."""
from calendar import monthrange
from datetime import date

import pandas as pd

COLUNAS = [
    "id_acidente", "id_veiculo", "id_pessoa", "data_acidente", "uf",
    "tipo_veiculo", "pessoa_obito", "pessoa_ferido_grave",
]


def preparar_dados(df):
    faltantes = set(COLUNAS) - set(df.columns)
    if faltantes:
        raise ValueError(f"Faltam colunas na Gold: {', '.join(sorted(faltantes))}")
    dados = df[COLUNAS].copy()
    dados["data_acidente"] = pd.to_datetime(dados["data_acidente"], errors="raise")
    if dados["data_acidente"].isna().any() or dados["id_acidente"].isna().any():
        raise ValueError("A Gold tem acidente sem identificador ou sem data.")
    for coluna in ["uf", "tipo_veiculo"]:
        dados[coluna] = dados[coluna].fillna("Não informado")
    return dados


def filtrar(dados, inicio, fim, ufs, tipos):
    # O fim do período também entra no filtro.
    mascara = (dados["data_acidente"] >= pd.Timestamp(inicio)) & (
        dados["data_acidente"] < pd.Timestamp(fim) + pd.Timedelta(days=1)
    )
    return dados.loc[
        mascara & dados["uf"].isin(ufs) & dados["tipo_veiculo"].isin(tipos)
    ]


def resumo(dados):
    # O mesmo acidente aparece em várias linhas. Contamos cada ID uma única vez.
    acidentes = int(dados["id_acidente"].nunique())
    pessoas = dados.loc[dados["id_pessoa"].notna()].drop_duplicates("id_pessoa")
    total_pessoas = len(pessoas)
    mortos = int(pessoas["pessoa_obito"].eq(1).sum())
    graves = int(pessoas["pessoa_ferido_grave"].eq(1).sum())
    fatais = int(pessoas.loc[pessoas["pessoa_obito"].eq(1), "id_acidente"].nunique())
    return {
        "acidentes": acidentes,
        "pessoas": total_pessoas,
        "mortos": mortos,
        "fatais": fatais,
        "mortes_por_100": mortos * 100 / acidentes if acidentes else None,
        "percentual_fatais": fatais * 100 / acidentes if acidentes else None,
        "percentual_graves": graves * 100 / total_pessoas if total_pessoas else None,
    }


def periodo_padrao(minimo, maximo):
    return minimo, maximo


def periodos_comparacao(inicio, fim):
    # O KPI usa só a parte do ano mais recente que entra na seleção.
    atual_inicio = max(inicio, date(fim.year, 1, 1))

    def ano_anterior(data):
        # Em ano não bissexto, 29 de fevereiro vira 28 de fevereiro.
        ano = data.year - 1
        dia = min(data.day, monthrange(ano, data.month)[1])
        return data.replace(year=ano, day=dia)

    return atual_inicio, fim, ano_anterior(atual_inicio), ano_anterior(fim)


def variacao(atual, anterior):
    # Uma base zero não permite calcular a variação percentual.
    return (atual - anterior) * 100 / anterior if anterior else None


def serie_mensal(dados):
    acidentes = dados.drop_duplicates("id_acidente").copy()
    acidentes["mes"] = acidentes["data_acidente"].dt.to_period("M").dt.to_timestamp()
    return acidentes.groupby("mes").size().rename("Acidentes").reset_index()


def ranking_uf(dados):
    return (dados.groupby("uf")["id_pessoa"].nunique()
            .sort_values(ascending=False).rename("Pessoas envolvidas").reset_index())
