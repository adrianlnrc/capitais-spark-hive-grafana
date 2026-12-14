"""Testes do pipeline com uma landing mínima num diretório temporário (Spark local + metastore Hive próprio)."""
import json

import pytest

from src import pipeline


def item(ente, exercicio, periodo, conta, coluna, valor):
    return {"exercicio": exercicio, "periodo": periodo, "cod_ibge": ente, "instituicao": "X", "uf": "AA", "populacao": 1000,
            "anexo": "RREO-Anexo 01", "esfera": "M", "rotulo": "Padrão", "coluna": coluna, "cod_conta": conta,
            "conta": conta, "valor": valor}


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    raiz = tmp_path_factory.mktemp("data")
    pipeline.RAIZ = raiz
    land = raiz / "landing"
    (land / "capitais.json").parent.mkdir(parents=True)
    (land / "capitais.json").write_text(json.dumps([{"id_ente": 1, "esfera": "M", "ente": "Teste", "uf": "AA", "regiao": "CO", "populacao": 1000}]))
    lotes = {
        (2025, 1): [item(1, 2025, 1, "ReceitasExcetoIntraOrcamentarias", "PREVISÃO ATUALIZADA (a)", 600),
                    item(1, 2025, 1, "ReceitasExcetoIntraOrcamentarias", "Até o Bimestre (c)", 100),
                    item(1, 2025, 1, "ReceitasExcetoIntraOrcamentarias", "PREVISÃO INICIAL", 999),
                    item(1, 2025, 1, "ReceitaTributaria", "Até o Bimestre (c)", 40),
                    item(1, 2025, 1, "DespesasExcetoIntraOrcamentarias", "DOTAÇÃO ATUALIZADA (e)", 500),
                    item(1, 2025, 1, "DespesasExcetoIntraOrcamentarias", "DESPESAS LIQUIDADAS ATÉ O BIMESTRE (h)", 80)],
        # bimestre 2 com receita acumulada MENOR (deve gerar aviso de qualidade)
        (2025, 2): [item(1, 2025, 2, "ReceitasExcetoIntraOrcamentarias", "PREVISÃO ATUALIZADA (a)", 600),
                    item(1, 2025, 2, "ReceitasExcetoIntraOrcamentarias", "Até o Bimestre (c)", 90)],
    }
    for (ano, per), itens in lotes.items():
        f = land / "rreo" / f"exercicio={ano}" / f"periodo={per}" / "ente=1.json"
        f.parent.mkdir(parents=True)
        f.write_text(json.dumps(itens))
    s = pipeline.criar_spark("teste")
    yield s
    s.stop()


def test_camadas_e_indicadores(spark):
    assert pipeline.bronze(spark) == 8
    # PREVISÃO INICIAL não tem letra mapeada e fica fora da silver
    assert pipeline.silver(spark) == 7
    assert pipeline.gold(spark) == 2
    b1 = spark.sql("SELECT * FROM fiscal.gold_capitais_bimestre WHERE periodo = 1").collect()[0]
    assert b1.receita_realizada == 100
    assert b1.pct_realizacao_receita == pytest.approx(16.67, abs=0.01)
    assert b1.pct_autonomia_tributaria == pytest.approx(40.0)
    assert b1.pct_execucao_despesa == pytest.approx(16.0)
    assert b1.resultado_orcamentario == 20
    assert b1.receita_per_capita == pytest.approx(0.1)


def test_qualidade(spark):
    dq = {r.regra: r for r in pipeline.qualidade(spark, "t1").collect()}
    assert dq["chave_duplicada_silver"].status == "OK"
    assert dq["receita_acumulada_diminuiu"].status == "AVISO"
    assert dq["receita_acumulada_diminuiu"].valor == 1
