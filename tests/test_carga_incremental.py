"""Testa a carga incremental com dados pequenos, usando Spark e Delta locais."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import os
import sys

import pytest
from pyspark.sql import SparkSession, functions as F, types as T

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from carga_incremental import executar_gold, atualizar_dim_veiculo
from silver_para_gold import montar_obt


@pytest.fixture(scope='module')
def spark(tmp_path_factory):
    os.environ.setdefault('SPARK_LOCAL_IP','127.0.0.1')
    jars=os.environ.get('DELTA_TEST_JARS')
    builder=(SparkSession.builder.master('local[2]').appName('teste-incremental-prf')
             .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
             .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
             .config('spark.sql.session.timeZone','UTC')
             .config('spark.sql.shuffle.partitions','2')
             .config('spark.databricks.delta.snapshotPartitions','1')
             .config('spark.ui.enabled','false')
             .config('spark.sql.warehouse.dir',str(tmp_path_factory.mktemp('warehouse'))))
    if jars:
        builder=builder.config('spark.jars',jars)
    else:
        from delta import configure_spark_with_delta_pip
        builder=configure_spark_with_delta_pip(builder)
    sessao=builder.getOrCreate()
    sessao.sparkContext.setLogLevel('ERROR')
    yield sessao
    sessao.stop()


def fontes(spark, *, modelo='Uno', pessoa_extra=False, sem_pessoas=False, sem_veiculos=False,
           mover_pessoa=False, novo_acidente=False):
    cols=['id_acidente','data_acidente','horario','ano','mes','dia_semana_num','dia_semana','hora',
          'fase_dia','uf','nome_municipio','br','km','latitude','longitude','regional','delegacia','uop',
          'causa_acidente','tipo_acidente','classificacao_acidente','condicao_meteorologica',
          'sentido_via','tipo_pista','uso_solo_urbano','tracado_via','tracado_via_lista',
          'qtd_veiculos','qtd_envolvidos','ilesos','feridos_leves','feridos_graves','mortos','acidente_fatal']
    numeric={'id_acidente','ano','mes','dia_semana_num','hora','br','qtd_veiculos','qtd_envolvidos','ilesos','feridos_leves','feridos_graves','mortos'}
    floats={'km','latitude','longitude'}
    bools={'uso_solo_urbano','acidente_fatal'}
    fields=[T.StructField(c, T.LongType() if c in numeric else T.DoubleType() if c in floats else T.BooleanType() if c in bools else T.ArrayType(T.StringType()) if c=='tracado_via_lista' else T.StringType()) for c in cols]
    acidente={c:0 if c in numeric else 0.0 if c in floats else False if c in bools else [] if c=='tracado_via_lista' else 'teste' for c in cols}
    n=0 if sem_pessoas else 2 if pessoa_extra else 1
    acidente.update(id_acidente=1,ano=2025,data_acidente='2025-01-01',horario='12:00:00',qtd_veiculos=0 if sem_veiculos else 1,qtd_envolvidos=n,ilesos=n)
    acidentes=[acidente]
    if novo_acidente:acidentes.append({**acidente,'id_acidente':2,'qtd_veiculos':0,'qtd_envolvidos':0,'ilesos':0})
    a=spark.createDataFrame(acidentes,T.StructType(fields))
    v_schema='id_veiculo long, id_acidente long, tipo_veiculo string, fabricante string, modelo string, ano_fabricacao int, idade_veiculo int, faixa_idade_veiculo string, qtd_envolvidos long, mortos long'
    v=spark.createDataFrame([] if sem_veiculos else [(10,1,'Automóvel','Fiat',modelo,2010,15,'11-20 anos',n,0)],v_schema)
    pessoas=[] if sem_pessoas else [(100,1,None if sem_veiculos else 10,'Condutor','Ileso',30,'25-34','Masculino')]
    if pessoa_extra:pessoas.append((101,1,None if sem_veiculos else 10,'Passageiro','Ileso',25,'25-34','Feminino'))
    if mover_pessoa:
        pessoas=[(x[0],2,x[2],*x[3:]) for x in pessoas]
        acidentes[0].update(qtd_envolvidos=0,ilesos=0)
        acidentes[1].update(qtd_envolvidos=n,ilesos=n)
        a=spark.createDataFrame(acidentes,T.StructType(fields))
    e=spark.createDataFrame(pessoas,'id_pessoa long, id_acidente long, id_veiculo long, tipo_envolvido string, estado_fisico string, idade int, faixa_etaria string, sexo string')
    return {'acidente':a,'veiculo':v,'envolvido':e}


def ler(spark,path):return spark.read.format('delta').load(str(path))


def test_ciclo_incremental(spark,tmp_path):
    gold=str(tmp_path/'gold')
    t=datetime(2026,12,1,tzinfo=timezone.utc)
    def rodar(dia,**kw):return executar_gold(spark,fontes(spark,**kw),gold,montar_obt,t+timedelta(days=dia))
    assert rodar(0)==1
    original=ler(spark,f'{gold}/obt_acidentes').first()
    assert original.conta_acidente==1 and original.sk_veiculo is not None
    assert rodar(1)==0
    assert ler(spark,f'{gold}/dim_veiculo').count()==1
    assert ler(spark,f'{gold}/obt_acidentes').first()._atualizado_em==original._atualizado_em
    assert rodar(2,modelo='Uno corrigido')==1
    dim=ler(spark,f'{gold}/dim_veiculo')
    assert dim.count()==2
    antiga=dim.where('NOT atual').first()
    nova=dim.where('atual').first()
    assert antiga.modelo=='Uno' and nova.modelo=='Uno corrigido'
    assert antiga.vigente_ate==nova.vigente_desde
    assert ler(spark,f'{gold}/obt_acidentes').first().sk_veiculo==nova.sk_veiculo
    assert rodar(3,modelo='Uno corrigido',pessoa_extra=True)==1
    obt=ler(spark,f'{gold}/obt_acidentes')
    assert obt.count()==2 and obt.agg(F.sum('conta_acidente')).first()[0]==1
    assert rodar(4,modelo='Uno corrigido',sem_pessoas=True)==1
    assert ler(spark,f'{gold}/obt_acidentes').first().tipo_registro=='veiculo_sem_pessoa'
    assert rodar(5,modelo='Uno corrigido',sem_pessoas=True,sem_veiculos=True)==1
    assert ler(spark,f'{gold}/obt_acidentes').first().tipo_registro=='acidente_sem_veiculo'
    assert ler(spark,f'{gold}/dim_veiculo').where('atual').count()==0
    # Quando o veículo volta, criamos outra versão e mantemos o histórico.
    assert rodar(6,modelo='Uno')==1
    assert ler(spark,f'{gold}/dim_veiculo').count()==3
    # Adicionar um acidente não deve mudar o horário dos registros que já existiam.
    anterior=ler(spark,f'{gold}/obt_acidentes').where('id_acidente=1').first()
    assert rodar(7,novo_acidente=True)==1
    assert ler(spark,f'{gold}/obt_acidentes').where('id_acidente=1').first()._atualizado_em==anterior._atualizado_em
    assert rodar(8)==1  # remover acidente 2 não o deixa órfão na Gold
    assert ler(spark,f'{gold}/obt_acidentes').count()==1


def test_rejeita_chave_duplicada(spark,tmp_path):
    v=fontes(spark)['veiculo']
    with pytest.raises(ValueError,match='duplicada'):
        atualizar_dim_veiculo(spark,v.unionByName(v),str(tmp_path/'dim'),datetime.now(timezone.utc))


def test_migracao_e_recuperacao(spark,tmp_path,monkeypatch):
    import carga_incremental as carga
    gold=str(tmp_path/'gold')
    d=fontes(spark)
    t=datetime(2026,12,1,tzinfo=timezone.utc)
    # Cria uma OBT no formato anterior, sem as colunas da carga incremental.
    montar_obt(d['acidente'],d['veiculo'],d['envolvido']).write.format('delta').partitionBy('ano').save(f'{gold}/obt_acidentes')
    assert executar_gold(spark,d,gold,montar_obt,t)==1
    from delta.tables import DeltaTable
    controle=f'{gold}/_controle/estado_silver'
    versao=DeltaTable.forPath(spark,controle).history(1).first().version
    real=carga.conferir_totais
    def falhar(*a):raise RuntimeError('falha simulada depois da gravação')
    monkeypatch.setattr(carga,'conferir_totais',falhar)
    nova=fontes(spark,modelo='Outro modelo')
    with pytest.raises(RuntimeError,match='simulada'):
        executar_gold(spark,nova,gold,montar_obt,t+timedelta(days=1))
    assert DeltaTable.forPath(spark,controle).history(1).first().version==versao
    monkeypatch.setattr(carga,'conferir_totais',real)
    assert executar_gold(spark,nova,gold,montar_obt,t+timedelta(days=2))==1
    assert ler(spark,f'{gold}/dim_veiculo').count()==2
    assert ler(spark,f'{gold}/obt_acidentes').count()==1
    assert executar_gold(spark,nova,gold,montar_obt,t+timedelta(days=3))==0
