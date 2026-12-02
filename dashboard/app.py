"""Painel de uma página com os indicadores dos acidentes da PRF."""
import plotly.express as px
import streamlit as st

from indicadores import filtrar, periodo_padrao, periodos_comparacao, ranking_uf, resumo, serie_mensal, variacao
from leitura import abrir_tabela, configuracao, ler_versao

st.set_page_config(page_title="Acidentes nas rodovias | PRF", page_icon="🚦", layout="wide", initial_sidebar_state="expanded")



@st.cache_data(max_entries=2, show_spinner="Lendo a Gold...")
def carregar(caminho, versao):
    # O caminho e a versão identificam os dados guardados em cache.
    return ler_versao(versao)


with st.sidebar:
    st.header("Filtros")
    if st.button("Atualizar dados", width="stretch"):
        carregar.clear()

try:
    versao = abrir_tabela().version()
    dados = carregar(configuracao()[0], versao)
except Exception as erro:
    print(f"[dashboard] Falha na leitura: {type(erro).__name__}", flush=True)
    st.error("Não foi possível ler a Gold. Confira o MinIO, as credenciais e se a tarefa Gold terminou com sucesso.")
    st.info("Para diagnóstico no Ubuntu: docker compose -f docker-compose.yml -f docker-compose.dashboard.yml logs --tail=80 dashboard")
    st.stop()

if dados.empty:
    st.info("A Gold está vazia. Execute a pipeline para alimentar o painel.")
    st.stop()

minimo = dados["data_acidente"].min().date()
maximo = dados["data_acidente"].max().date()
with st.sidebar:
    periodo = st.date_input("Período", value=periodo_padrao(minimo, maximo),
                           min_value=minimo, max_value=maximo, format="DD/MM/YYYY")
    lista_ufs = sorted(dados["uf"].unique())
    lista_tipos = sorted(dados["tipo_veiculo"].unique())
    uf = st.selectbox("UF", ["Todas"] + lista_ufs)
    tipo = st.selectbox("Tipo de veículo", ["Todos"] + lista_tipos)
    ufs = lista_ufs if uf == "Todas" else [uf]
    tipos = lista_tipos if tipo == "Todos" else [tipo]
    st.caption(f"Cobertura: {minimo:%d/%m/%Y} a {maximo:%d/%m/%Y}")
    st.caption(f"Versão Delta consultada: {versao}")
    st.caption("N/D indica falta de base para calcular. Consulte o painel após a tarefa Gold terminar.")
    st.caption("O filtro de veículo limita as pessoas aos tipos selecionados. Cada acidente conta uma vez.")

if len(periodo) != 2:
    st.info("Selecione o início e o fim do período.")
    st.stop()
inicio, fim = periodo
selecionados = filtrar(dados, inicio, fim, ufs, tipos)
resultado = resumo(selecionados)
atual_inicio, atual_fim, anterior_inicio, anterior_fim = periodos_comparacao(inicio, fim)
atual = resumo(filtrar(dados, atual_inicio, atual_fim, ufs, tipos))
cobertura = anterior_inicio >= minimo and anterior_fim <= maximo
anterior = resumo(filtrar(dados, anterior_inicio, anterior_fim, ufs, tipos)) if cobertura else None
mudanca = variacao(atual["acidentes"], anterior["acidentes"]) if anterior else None


def decimal(valor, sufixo=""):
    return "N/D" if valor is None else f"{valor:.2f}".replace(".", ",") + sufixo


# Título e resumo ficam no mesmo bloco para não se sobreporem aos cartões.
st.markdown(f"""
<style>
[data-testid="stMainBlockContainer"] {{padding: 3.5rem 2rem 1rem; max-width: 100%;}}
[data-testid="stMetric"] {{background: #f0f4f8;}}
@media (min-width: 1000px) {{
  [data-testid="stSidebar"] {{min-width: 250px; max-width: 250px;}}
  [data-testid="stSidebarCollapseButton"] {{display: none;}}
}}
.cabecalho-prf {{padding: 0 0 8px;}}
.cabecalho-prf h1 {{font-size: 1.9rem; line-height: 1.25; margin: 0 0 10px; padding: 0;}}
.cabecalho-prf p {{font-size: .85rem; line-height: 1.5; color: #596d82; margin: 0;}}
</style>
<div class="cabecalho-prf">
  <h1>Acidentes nas rodovias federais</h1>
  <p>PRF · Gold Delta · {inicio:%d/%m/%Y} a {fim:%d/%m/%Y} ·
  {len(ufs)} UF(s) · {len(tipos)} tipo(s) de veículo</p>
</div>
""", unsafe_allow_html=True)
a, b, c, d = st.columns(4)
a.metric("Mortes por 100 acidentes", decimal(resultado["mortes_por_100"]),
         border=True, help="Pessoas mortas ÷ acidentes distintos × 100. Não é uma porcentagem de acidentes.")
b.metric("Acidentes com mortes", decimal(resultado["percentual_fatais"], "%"),
         border=True, help="Acidentes com pelo menos uma pessoa morta no recorte ÷ acidentes distintos × 100.")
c.metric("Pessoas com lesões graves", decimal(resultado["percentual_graves"], "%"),
         border=True, help="Pessoas com lesões graves ÷ pessoas envolvidas × 100.")
d.metric("Variação vs. ano anterior", decimal(mudanca, "%"),
         border=True, help="Compara apenas o trecho do ano mais recente da seleção com as mesmas datas do ano anterior, mantendo UF e tipo de veículo.")
if not cobertura:
    motivo = "N/D: período anterior fora da cobertura"
elif anterior["acidentes"] == 0:
    motivo = "N/D: período anterior sem acidentes"
else:
    motivo = "mesmos meses/dias e filtros"

if selecionados.empty:
    st.info("Não há registros para os filtros selecionados.")
else:
    mensal = px.line(serie_mensal(selecionados), x="mes", y="Acidentes", markers=True,
                     title="Acidentes por mês", labels={"mes": "Mês"},
                     color_discrete_sequence=["#2563eb"])
    mensal.update_xaxes(tickformat="%m/%Y", title_text=None)
    estados = px.bar(ranking_uf(selecionados), x="uf", y="Pessoas envolvidas",
                     title="Pessoas envolvidas por UF", labels={"uf": "UF"},
                     color_discrete_sequence=["#0d9488"])
    a, b = st.columns(2)
    for coluna, figura in [(a, mensal), (b, estados)]:
        figura.update_layout(height=350, margin=dict(l=15, r=15, t=40, b=35),
                             title_font_size=16, font_size=11)
        coluna.plotly_chart(figura, width="stretch", config={"displayModeBar": False})

st.caption(f"Variação: {atual_inicio:%d/%m/%Y}–{atual_fim:%d/%m/%Y} vs. "
           f"{anterior_inicio:%d/%m/%Y}–{anterior_fim:%d/%m/%Y}: {motivo}. "
           "Fonte: PRF • Dados disponíveis na Gold; confira a cobertura da fonte.")
