"""Leitura da Gold respeitando o log da tabela Delta."""
import os
from urllib.parse import urlparse

from deltalake import DeltaTable

from indicadores import COLUNAS, preparar_dados


def configuracao():
    caminho = os.environ.get("GOLD_TABLE_URI", "s3://gold/prf/obt_acidentes")
    opcoes = {}
    if urlparse(caminho).scheme in {"s3", "s3a"}:
        usuario = os.environ.get("AWS_ACCESS_KEY_ID")
        senha = os.environ.get("AWS_SECRET_ACCESS_KEY")
        if not usuario or not senha:
            raise ValueError("Configure as credenciais do MinIO no serviço dashboard.")
        endpoint = os.environ.get("AWS_ENDPOINT_URL", "http://minio:9000")
        opcoes = {
            "AWS_ACCESS_KEY_ID": usuario,
            "AWS_SECRET_ACCESS_KEY": senha,
            "AWS_ENDPOINT_URL": endpoint,
            "AWS_REGION": os.environ.get("AWS_REGION", "us-east-1"),
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_ALLOW_HTTP": str(urlparse(endpoint).scheme == "http").lower(),
        }
    return caminho, opcoes


def abrir_tabela():
    caminho, opcoes = configuracao()
    return DeltaTable(caminho, storage_options=opcoes)


def ler_versao(versao):
    caminho, opcoes = configuracao()
    tabela = DeltaTable(caminho, version=versao, storage_options=opcoes)
    return preparar_dados(tabela.to_pyarrow_dataset().to_table(columns=COLUNAS).to_pandas())
