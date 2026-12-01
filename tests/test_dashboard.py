"""Confere as contagens, os filtros e a leitura de uma tabela Delta."""
import sys
from datetime import date
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
from indicadores import filtrar, periodos_comparacao, periodo_padrao, ranking_uf, preparar_dados, resumo, variacao
from leitura import abrir_tabela, ler_versao


def exemplo():
    return pd.DataFrame([
        [1, 10, 100, date(2025, 3, 1), "SC", "Automóvel", 0, 1],
        [1, 11, 101, date(2025, 3, 1), "SC", "Motocicleta", 1, 0],
        [1, 11, 102, date(2025, 3, 1), "SC", "Motocicleta", 0, 0],
        [2, 12, None, date(2025, 3, 2), "PR", "Caminhão", 0, 0],
        [3, None, None, date(2025, 3, 3), "SC", None, 0, 0],
        [4, 13, 103, date(2025, 2, 28), "SC", "Automóvel", 0, 0],
    ], columns=["id_acidente", "id_veiculo", "id_pessoa", "data_acidente", "uf",
                "tipo_veiculo", "pessoa_obito", "pessoa_ferido_grave"])


def test_contagens_sem_duplicar_acidentes():
    dados = preparar_dados(exemplo())
    r = resumo(dados)
    assert (r["acidentes"], r["pessoas"], r["mortos"]) == (4, 4, 1)
    assert r["mortes_por_100"] == 25
    assert r["percentual_fatais"] == 25
    assert r["percentual_graves"] == 25


def test_filtro_veiculo_preserva_acidente_sem_linha_marcada():
    dados = preparar_dados(exemplo())
    recorte = filtrar(dados, date(2025, 3, 1), date(2025, 3, 1), ["SC"], ["Motocicleta"])
    r = resumo(recorte)
    assert (r["acidentes"], r["pessoas"]) == (1, 2)
    assert r["percentual_fatais"] == 100
    assert r["mortes_por_100"] == 100
    assert r["percentual_graves"] == 0


def test_filtro_vazio_e_sem_pessoas():
    dados = preparar_dados(exemplo())
    vazio = filtrar(dados, date(2025, 3, 1), date(2025, 3, 3), [], [])
    assert resumo(vazio)["mortes_por_100"] is None
    sem_pessoa = filtrar(dados, date(2025, 3, 2), date(2025, 3, 2), ["PR"], ["Caminhão"])
    assert resumo(sem_pessoa)["acidentes"] == 1
    assert resumo(sem_pessoa)["percentual_graves"] is None


def test_comparacao_periodos():
    assert periodos_comparacao(date(2023, 1, 1), date(2026, 9, 30)) == (date(2026, 1, 1), date(2026, 9, 30), date(2025, 1, 1), date(2025, 9, 30))
    assert variacao(8, 4) == 100
    assert variacao(2, 4) == -50
    assert variacao(0, 0) is None


def test_leitura_delta_ignora_arquivos_removidos(tmp_path, monkeypatch):
    caminho = str(tmp_path / "gold")
    original = exemplo()
    write_deltalake(caminho, pa.Table.from_pandas(original))
    antiga = DeltaTable(caminho).version()
    # O overwrite deixa arquivos antigos no disco, mas eles não entram na leitura atual.
    write_deltalake(caminho, pa.Table.from_pandas(original.iloc[:1]), mode="overwrite")
    monkeypatch.setenv("GOLD_TABLE_URI", caminho)
    nova = abrir_tabela().version()
    assert nova > antiga
    assert len(ler_versao(nova)) == 1
    assert len(ler_versao(antiga)) == 6


def test_interface_com_gold_local(tmp_path, monkeypatch):
    from streamlit.testing.v1 import AppTest
    caminho = str(tmp_path / "gold")
    write_deltalake(caminho, pa.Table.from_pandas(exemplo()))
    monkeypatch.setenv("GOLD_TABLE_URI", caminho)
    painel = AppTest.from_file(str(Path(__file__).resolve().parents[1] / "dashboard/app.py"))
    painel.run(timeout=30)
    assert not painel.exception
    assert not painel.error
    assert len(painel.metric) == 4
    assert len(painel.get("plotly_chart")) == 2
    painel.selectbox[1].set_value("Motocicleta").run()
    assert not painel.exception
    assert painel.metric[0].value == "100,00"
    assert painel.metric[1].value == "100,00%"


def test_periodo_padrao_toda_gold():
    assert periodo_padrao(date(2023, 1, 1), date(2026, 9, 30)) == (date(2023, 1, 1), date(2026, 9, 30))
    assert periodo_padrao(date(2025, 2, 28), date(2025, 3, 3)) == (date(2025, 2, 28), date(2025, 3, 3))


def test_pessoas_por_uf():
    dados = preparar_dados(exemplo())
    # Pessoas repetidas não podem inflar o total. Linhas sem pessoa valem zero.
    repetidos = pd.concat([dados, dados.iloc[:1]], ignore_index=True)
    totais = ranking_uf(repetidos).set_index("uf")["Pessoas envolvidas"].to_dict()
    assert totais == {"SC": 4, "PR": 0}


def test_comparacao_selecao_parcial_e_ano_bissexto():
    assert periodos_comparacao(date(2026, 4, 5), date(2026, 9, 30)) == (
        date(2026, 4, 5), date(2026, 9, 30), date(2025, 4, 5), date(2025, 9, 30))
    assert periodos_comparacao(date(2024, 2, 29), date(2024, 2, 29)) == (
        date(2024, 2, 29), date(2024, 2, 29), date(2023, 2, 28), date(2023, 2, 28))


def test_kpi_compara_ultimo_ano_e_nao_total_da_gold(tmp_path, monkeypatch):
    from streamlit.testing.v1 import AppTest
    anteriores = exemplo().iloc[[0, 3, 4]].copy()
    anteriores["id_acidente"] = [5, 6, 7]
    anteriores["id_pessoa"] = [105, None, None]
    anteriores["data_acidente"] = [date(2024, 1, 1), date(2024, 3, 1), date(2023, 1, 1)]
    dados = pd.concat([exemplo(), anteriores], ignore_index=True)
    caminho = str(tmp_path / "gold")
    write_deltalake(caminho, pa.Table.from_pandas(dados))
    monkeypatch.setenv("GOLD_TABLE_URI", caminho)
    painel = AppTest.from_file(str(Path(__file__).resolve().parents[1] / "dashboard/app.py"))
    painel.run(timeout=30)
    assert not painel.exception
    assert not painel.error
    assert painel.date_input[0].value == (date(2023, 1, 1), date(2025, 3, 3))
    # Quatro acidentes em 2025 e dois no mesmo intervalo de 2024: aumento de 100%.
    assert painel.metric[3].value == "100,00%"
