"""Pipeline PySpark + Hive: landing (JSON) -> bronze -> silver -> gold, com qualidade de dados e métricas de execução.

As tabelas ficam no metastore Hive (database `fiscal`) e são criadas com HiveQL via spark.sql.
No fim, gold, resultados de qualidade, métricas das etapas e o log da extração vão para o Postgres,
de onde o Grafana lê os dashboards.

Uso: python -m src.pipeline            (precisa do Postgres do docker-compose rodando)
     python -m src.pipeline --sem-postgres
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

RAIZ = Path(__file__).resolve().parents[1] / "data"
PG_URL = os.getenv("PG_URL", "jdbc:postgresql://localhost:5433/fiscal")
PG_PROPS = {"user": os.getenv("PG_USER", "fiscal"), "password": os.getenv("PG_PASSWORD", "fiscal"), "driver": "org.postgresql.Driver"}

# Letra da coluna do RREO Anexo 01 -> métrica. Receitas: a, b, c. Despesas: e, f, h, j.
METRICAS = {
    "a": "previsao_atualizada", "b": "realizado_bimestre", "c": "realizado_acumulado",
    "e": "dotacao_atualizada", "f": "empenhado_acumulado", "h": "liquidado_acumulado", "j": "pago_acumulado",
}


def criar_spark(app: str = "capitais-fiscal") -> SparkSession:
    # o worker Python do Spark precisa ser o mesmo interpretador do driver
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    return (
        SparkSession.builder.appName(app)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.warehouse.dir", str(RAIZ / "warehouse"))
        .config("spark.hadoop.javax.jdo.option.ConnectionURL", f"jdbc:derby:;databaseName={RAIZ / 'metastore_db'};create=true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "America/Sao_Paulo")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.4")
        .config("spark.ui.showConsoleProgress", "false")
        .enableHiveSupport()
        .getOrCreate()
    )


class Execucao:
    """Guarda o tempo e o volume de cada etapa: vira a tabela pipeline_etapas (telemetria do pipeline)."""

    def __init__(self) -> None:
        self.run_id = uuid.uuid4().hex[:12]
        self.inicio = datetime.now(timezone.utc)
        self.etapas: list[dict] = []

    @contextmanager
    def etapa(self, nome: str):
        t0, registro = time.perf_counter(), {"etapa": nome, "linhas": None, "status": "OK", "erro": None}
        try:
            yield registro
        except Exception as exc:  # registra a falha e deixa o pipeline parar
            registro.update(status="FALHA", erro=str(exc)[:500])
            raise
        finally:
            registro.update(run_id=self.run_id, segundos=round(time.perf_counter() - t0, 3),
                            ts=datetime.now(timezone.utc).isoformat())
            self.etapas.append(registro)
            print(f"[{registro['status']}] {nome}: {registro['linhas']} linhas em {registro['segundos']}s")


def bronze(spark: SparkSession) -> int:
    """Lê os JSON da landing como vieram da API e grava a tabela Hive particionada por exercício e período."""
    bruto = (
        spark.read.option("multiLine", True).json(str(RAIZ / "landing" / "rreo"))
        .withColumn("_arquivo", F.input_file_name())
        .withColumn("_ingestao", F.current_timestamp())
    )
    spark.sql("CREATE DATABASE IF NOT EXISTS fiscal")
    (bruto.select("cod_ibge", "instituicao", "uf", "populacao", "anexo", "esfera", "rotulo", "coluna", "cod_conta",
                  "conta", "valor", "_arquivo", "_ingestao", F.col("exercicio").cast("int"), F.col("periodo").cast("int"))
     .write.mode("overwrite").format("parquet").partitionBy("exercicio", "periodo").saveAsTable("fiscal.bronze_rreo"))
    return spark.table("fiscal.bronze_rreo").count()


def silver(spark: SparkSession) -> int:
    """HiveQL: tipa, traduz a coluna do demonstrativo para uma métrica, junta a capital e remove duplicatas."""
    capitais = json.loads((RAIZ / "landing" / "capitais.json").read_text())
    spark.createDataFrame(capitais).createOrReplaceTempView("capitais")
    mapa = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in METRICAS.items())
    spark.sql("DROP TABLE IF EXISTS fiscal.silver_rreo")
    spark.sql(f"""
        CREATE TABLE fiscal.silver_rreo STORED AS PARQUET AS
        WITH tipado AS (
            SELECT CAST(b.cod_ibge AS INT) AS id_ente, c.ente, c.uf, c.regiao, CAST(c.populacao AS BIGINT) AS populacao,
                   b.exercicio, b.periodo, b.cod_conta, b.conta,
                   CASE regexp_extract(b.coluna, '\\\\(([a-j])\\\\)\\\\s*$', 1) {mapa} END AS metrica,
                   CAST(b.valor AS DOUBLE) AS valor, b._ingestao
            FROM fiscal.bronze_rreo b
            JOIN capitais c ON CAST(b.cod_ibge AS INT) = c.id_ente
        ),
        ordenado AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY id_ente, exercicio, periodo, cod_conta, metrica
                                         ORDER BY _ingestao DESC) AS rn
            FROM tipado WHERE metrica IS NOT NULL AND valor IS NOT NULL
        )
        SELECT id_ente, ente, uf, regiao, populacao, exercicio, periodo, cod_conta, conta, metrica, valor
        FROM ordenado WHERE rn = 1
    """)
    return spark.table("fiscal.silver_rreo").count()


def gold(spark: SparkSession) -> int:
    """HiveQL: indicadores por capital e bimestre (realização da receita, execução da despesa, autonomia, per capita)."""
    spark.sql("DROP TABLE IF EXISTS fiscal.gold_capitais_bimestre")
    spark.sql("""
        CREATE TABLE fiscal.gold_capitais_bimestre STORED AS PARQUET AS
        WITH p AS (
            SELECT id_ente, ente, uf, regiao, populacao, exercicio, periodo,
              MAX(CASE WHEN cod_conta='ReceitasExcetoIntraOrcamentarias' AND metrica='previsao_atualizada' THEN valor END) AS receita_prevista,
              MAX(CASE WHEN cod_conta='ReceitasExcetoIntraOrcamentarias' AND metrica='realizado_acumulado' THEN valor END) AS receita_realizada,
              MAX(CASE WHEN cod_conta='ReceitaTributaria' AND metrica='realizado_acumulado' THEN valor END) AS receita_tributaria,
              MAX(CASE WHEN cod_conta='DespesasExcetoIntraOrcamentarias' AND metrica='dotacao_atualizada' THEN valor END) AS despesa_dotacao,
              MAX(CASE WHEN cod_conta='DespesasExcetoIntraOrcamentarias' AND metrica='liquidado_acumulado' THEN valor END) AS despesa_liquidada,
              MAX(CASE WHEN cod_conta='DespesasExcetoIntraOrcamentarias' AND metrica='pago_acumulado' THEN valor END) AS despesa_paga
            FROM fiscal.silver_rreo
            GROUP BY id_ente, ente, uf, regiao, populacao, exercicio, periodo
        )
        SELECT *,
               ROUND(100 * receita_realizada / NULLIF(receita_prevista, 0), 2)  AS pct_realizacao_receita,
               ROUND(100 * periodo / 6.0, 2)                                       AS pct_ritmo_esperado,
               ROUND(100 * receita_tributaria / NULLIF(receita_realizada, 0), 2) AS pct_autonomia_tributaria,
               ROUND(100 * despesa_liquidada / NULLIF(despesa_dotacao, 0), 2)    AS pct_execucao_despesa,
               receita_realizada - despesa_liquidada                               AS resultado_orcamentario,
               ROUND(receita_realizada / NULLIF(populacao, 0), 2)                 AS receita_per_capita,
               TO_DATE(CONCAT(exercicio, '-', LPAD(periodo * 2, 2, '0'), '-01'))   AS mes_referencia
        FROM p
    """)
    return spark.table("fiscal.gold_capitais_bimestre").count()


def qualidade(spark: SparkSession, run_id: str) -> DataFrame:
    """Regras de qualidade: cada uma vira uma linha OK / AVISO / FALHA na tabela fiscal.dq_resultados."""
    def valor(sql: str) -> float:
        return float(spark.sql(sql).collect()[0][0] or 0)

    ultimo = spark.sql("SELECT MAX(exercicio * 10 + periodo) FROM fiscal.gold_capitais_bimestre").collect()[0][0]
    regras = [
        ("chave_duplicada_silver", "fiscal.silver_rreo", "== 0", valor("""
            SELECT COUNT(*) FROM (SELECT 1 FROM fiscal.silver_rreo
            GROUP BY id_ente, exercicio, periodo, cod_conta, metrica HAVING COUNT(*) > 1) d""")),
        ("receita_realizada_nula", "fiscal.gold_capitais_bimestre", "== 0",
         valor("SELECT COUNT(*) FROM fiscal.gold_capitais_bimestre WHERE receita_realizada IS NULL")),
        ("pct_realizacao_fora_0_200", "fiscal.gold_capitais_bimestre", "== 0",
         valor("SELECT COUNT(*) FROM fiscal.gold_capitais_bimestre WHERE pct_realizacao_receita NOT BETWEEN 0 AND 200")),
        ("receita_acumulada_diminuiu", "fiscal.gold_capitais_bimestre", "== 0 (aviso)", valor("""
            SELECT COUNT(*) FROM (SELECT receita_realizada,
                   LAG(receita_realizada) OVER (PARTITION BY id_ente, exercicio ORDER BY periodo) AS anterior
                   FROM fiscal.gold_capitais_bimestre) t WHERE receita_realizada < anterior""")),
        ("capitais_no_ultimo_periodo", "fiscal.gold_capitais_bimestre", ">= 20 de 27", valor(
            f"SELECT COUNT(DISTINCT id_ente) FROM fiscal.gold_capitais_bimestre WHERE exercicio * 10 + periodo = {ultimo}")),
    ]
    linhas = []
    for nome, tabela, regra, v in regras:
        if regra.startswith(">="):
            status = "OK" if v >= 20 else "AVISO"
        elif "aviso" in regra:
            status = "OK" if v == 0 else "AVISO"
        else:
            status = "OK" if v == 0 else "FALHA"
        linhas.append((run_id, nome, tabela, regra, v, status, datetime.now(timezone.utc).isoformat()))
    df = spark.createDataFrame(linhas, "run_id string, regra string, tabela string, criterio string, valor double, status string, ts string")
    df.write.mode("append").format("parquet").saveAsTable("fiscal.dq_resultados")
    return df


def publicar_postgres(spark: SparkSession, ex: Execucao, dq: DataFrame) -> None:
    """Camada de serviço: o Grafana lê estas tabelas do Postgres."""
    def jdbc(df: DataFrame, tabela: str, modo: str) -> None:
        df.write.jdbc(PG_URL, tabela, mode=modo, properties=PG_PROPS)

    jdbc(spark.table("fiscal.gold_capitais_bimestre"), "gold_capitais_bimestre", "overwrite")
    jdbc(dq, "dq_resultados", "append")
    log = RAIZ / "logs" / "extracao.jsonl"
    if log.exists():
        jdbc(spark.read.json(str(log)), "extracao_log", "overwrite")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sem-postgres", action="store_true")
    args = ap.parse_args()

    spark = criar_spark()
    spark.sparkContext.setLogLevel("WARN")
    ex = Execucao()
    status = "OK"
    try:
        with ex.etapa("bronze") as r:
            r["linhas"] = bronze(spark)
        with ex.etapa("silver") as r:
            r["linhas"] = silver(spark)
        with ex.etapa("gold") as r:
            r["linhas"] = gold(spark)
        with ex.etapa("qualidade") as r:
            dq = qualidade(spark, ex.run_id)
            r["linhas"] = dq.count()
            falhas = dq.filter("status = 'FALHA'").count()
            if falhas:
                r["status"] = "FALHA"
                status = "FALHA"
        if not args.sem_postgres:
            with ex.etapa("publicar_postgres") as r:
                publicar_postgres(spark, ex, dq)
                r["linhas"] = spark.table("fiscal.gold_capitais_bimestre").count()
    except Exception:
        status = "FALHA"
        raise
    finally:
        fim = datetime.now(timezone.utc)
        etapas = spark.createDataFrame(
            [(e["run_id"], e["etapa"], e["linhas"], e["segundos"], e["status"], e["erro"], e["ts"]) for e in ex.etapas],
            "run_id string, etapa string, linhas long, segundos double, status string, erro string, ts string")
        run = spark.createDataFrame(
            [(ex.run_id, ex.inicio.isoformat(), fim.isoformat(), round((fim - ex.inicio).total_seconds(), 3), status)],
            "run_id string, inicio string, fim string, segundos double, status string")
        etapas.write.mode("append").format("parquet").saveAsTable("fiscal.pipeline_etapas")
        run.write.mode("append").format("parquet").saveAsTable("fiscal.pipeline_runs")
        if not args.sem_postgres:
            etapas.write.jdbc(PG_URL, "pipeline_etapas", mode="append", properties=PG_PROPS)
            run.write.jdbc(PG_URL, "pipeline_runs", mode="append", properties=PG_PROPS)
        print(f"run {ex.run_id}: {status} em {round((fim - ex.inicio).total_seconds(), 1)}s")
        spark.stop()


if __name__ == "__main__":
    main()
