"""Gera os JSON dos dashboards do Grafana (provisionados pelo docker-compose).

Uso: python grafana/gerar_dashboards.py
"""
import json
from pathlib import Path

DS = {"type": "grafana-postgresql-datasource", "uid": "fiscal-pg"}
OUT = Path(__file__).parent / "dashboards"
FILTRO = "exercicio = $exercicio AND periodo = $periodo"


def alvo(sql: str, fmt: str = "table") -> dict:
    return {"datasource": DS, "refId": "A", "rawQuery": True, "editorMode": "code", "format": fmt, "rawSql": sql}


def painel(pid, titulo, tipo, sql, pos, fmt="table", unit=None, decimals=None, opts=None, field=None, desc=None):
    defaults = {"color": {"mode": "thresholds"}, "thresholds": {"mode": "absolute", "steps": [{"color": "blue", "value": None}]}}
    if unit:
        defaults["unit"] = unit
    if decimals is not None:
        defaults["decimals"] = decimals
    if field:
        defaults.update(field)
    p = {"id": pid, "title": titulo, "type": tipo, "datasource": DS, "gridPos": dict(zip("xywh", pos)),
         "targets": [alvo(sql, fmt)], "fieldConfig": {"defaults": defaults, "overrides": []}, "options": opts or {}}
    if desc:
        p["description"] = desc
    return p


def variavel(nome, rotulo, sql, multi=False):
    return {"name": nome, "label": rotulo, "type": "query", "datasource": DS, "query": sql, "refresh": 1,
            "multi": multi, "includeAll": multi, "sort": 3 if nome != "uf" else 1,
            "current": {"selected": True, "text": ["All"], "value": ["$__all"]} if multi else {}}


def dashboard(uid, titulo, paineis, variaveis=None, desc=""):
    return {"uid": uid, "title": titulo, "description": desc, "tags": ["siconfi", "spark", "hive"], "timezone": "browser",
            "schemaVersion": 39, "version": 1, "editable": True, "refresh": "", "time": {"from": "2025-01-01", "to": "now"},
            "templating": {"list": variaveis or []}, "panels": paineis}


STAT = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}, "colorMode": "value",
        "graphMode": "none", "textMode": "value", "justifyMode": "center"}

financas = dashboard(
    "financas-capitais", "Finanças das capitais (SICONFI)",
    variaveis=[
        variavel("exercicio", "Exercício", "SELECT exercicio FROM gold_capitais_bimestre GROUP BY exercicio HAVING COUNT(*) >= 20 ORDER BY 1 DESC"),
        variavel("periodo", "Bimestre", "SELECT periodo FROM gold_capitais_bimestre WHERE exercicio = $exercicio GROUP BY periodo HAVING COUNT(*) >= 20 ORDER BY 1 DESC"),
        variavel("uf", "Capital (UF)", "SELECT DISTINCT uf FROM gold_capitais_bimestre ORDER BY 1", multi=True),
    ],
    desc="Receita e despesa das 27 capitais a partir do RREO Anexo 01 (Tesouro Nacional). Pipeline PySpark + Hive.",
    paineis=[
        painel(1, "Receita realizada (capitais selecionadas)", "stat",
               f"SELECT SUM(receita_realizada) AS valor FROM gold_capitais_bimestre WHERE {FILTRO} AND uf IN ($uf)",
               (0, 0, 6, 4), unit="currencyBRL", decimals=0, opts=STAT),
        painel(2, "% da receita prevista já realizada", "stat",
               f"SELECT ROUND((100 * SUM(receita_realizada) / SUM(receita_prevista))::numeric, 1) AS valor FROM gold_capitais_bimestre WHERE {FILTRO} AND uf IN ($uf)",
               (6, 0, 6, 4), unit="percent", opts=STAT,
               desc="Ritmo esperado = bimestre / 6. Ex.: no 3º bimestre, 50%."),
        painel(3, "Ritmo esperado no bimestre", "stat",
               f"SELECT MAX(pct_ritmo_esperado) AS valor FROM gold_capitais_bimestre WHERE {FILTRO}",
               (12, 0, 6, 4), unit="percent", opts=STAT),
        painel(4, "Capitais com dados no bimestre", "stat",
               f"SELECT COUNT(DISTINCT id_ente) AS valor FROM gold_capitais_bimestre WHERE {FILTRO}",
               (18, 0, 6, 4), opts=STAT,
               field={"thresholds": {"mode": "absolute", "steps": [{"color": "orange", "value": None}, {"color": "green", "value": 25}]}}),
        painel(5, "Realização da receita por capital (%)", "bargauge",
               f"SELECT ente || ' (' || uf || ')' AS capital, pct_realizacao_receita FROM gold_capitais_bimestre "
               f"WHERE {FILTRO} AND uf IN ($uf) ORDER BY pct_realizacao_receita DESC",
               (0, 4, 12, 14), unit="percent", decimals=1,
               opts={"orientation": "horizontal", "displayMode": "basic", "showUnfilled": True, "valueMode": "color",
                     "reduceOptions": {"calcs": [], "fields": "", "values": True}, "minVizHeight": 14, "maxVizHeight": 18},
               field={"min": 0, "max": 120, "thresholds": {"mode": "absolute", "steps": [
                   {"color": "red", "value": None}, {"color": "orange", "value": 30}, {"color": "green", "value": 45}]}}),
        painel(6, "Receita per capita no ano (R$)", "barchart",
               f"SELECT uf, receita_per_capita FROM gold_capitais_bimestre WHERE {FILTRO} AND uf IN ($uf) ORDER BY receita_per_capita DESC",
               (12, 4, 12, 14), unit="currencyBRL", decimals=0,
               opts={"orientation": "vertical", "xField": "uf", "showValue": "never", "legend": {"showLegend": False},
                     "xTickLabelRotation": -45, "barWidth": 0.8}),
        painel(7, "% da receita prevista realizada ao longo dos bimestres", "timeseries",
               "SELECT mes_referencia::timestamp AS time, uf AS metric, pct_realizacao_receita AS value FROM gold_capitais_bimestre "
               "WHERE uf IN ($uf) ORDER BY 1, 2",
               (0, 18, 24, 9), fmt="time_series", unit="percent",
               opts={"legend": {"displayMode": "list", "placement": "right", "showLegend": True}, "tooltip": {"mode": "multi"}},
               field={"color": {"mode": "palette-classic"}, "custom": {"drawStyle": "line", "lineWidth": 2, "showPoints": "always"}}),
        painel(8, "Indicadores por capital", "table",
               f"SELECT ente AS \"Capital\", uf AS \"UF\", receita_prevista AS \"Receita prevista\", receita_realizada AS \"Receita realizada\", "
               f"pct_realizacao_receita AS \"% realizado\", pct_autonomia_tributaria AS \"% autonomia tributária\", "
               f"despesa_liquidada AS \"Despesa liquidada\", pct_execucao_despesa AS \"% despesa executada\", "
               f"resultado_orcamentario AS \"Resultado\" FROM gold_capitais_bimestre WHERE {FILTRO} AND uf IN ($uf) ORDER BY receita_realizada DESC",
               (0, 27, 24, 12), opts={"showHeader": True, "cellHeight": "sm"},
               field={"custom": {"align": "auto", "filterable": True}}),
    ],
)
# formatação de moeda e percentual nas colunas da tabela
financas["panels"][-1]["fieldConfig"]["overrides"] = [
    {"matcher": {"id": "byRegexp", "options": "Receita.*|Despesa.*|Resultado"},
     "properties": [{"id": "unit", "value": "currencyBRL"}, {"id": "decimals", "value": 0}]},
    {"matcher": {"id": "byRegexp", "options": "%.*"}, "properties": [{"id": "unit", "value": "percent"}, {"id": "decimals", "value": 1}]},
]

ULT = "(SELECT run_id FROM pipeline_runs ORDER BY fim DESC LIMIT 1)"
saude = dashboard(
    "saude-pipeline", "Saúde do pipeline (observabilidade)",
    desc="Telemetria da extração e do pipeline PySpark + Hive: duração, volume, qualidade de dados e chamadas à API.",
    paineis=[
        painel(1, "Status da última execução", "stat", "SELECT status AS valor FROM pipeline_runs ORDER BY fim DESC LIMIT 1",
               (0, 0, 6, 4), opts={**STAT, "reduceOptions": {"calcs": ["lastNotNull"], "fields": "/.*/", "values": False}},
               field={"mappings": [{"type": "value", "options": {"OK": {"color": "green", "index": 0}, "FALHA": {"color": "red", "index": 1}}}]}),
        painel(2, "Duração da última execução", "stat", "SELECT segundos AS valor FROM pipeline_runs ORDER BY fim DESC LIMIT 1",
               (6, 0, 6, 4), unit="s", decimals=1, opts=STAT),
        painel(3, "Linhas na camada gold", "stat", "SELECT COUNT(*) AS valor FROM gold_capitais_bimestre",
               (12, 0, 6, 4), opts=STAT),
        painel(4, "Regras de qualidade OK (última execução)", "stat",
               f"SELECT COUNT(*) FILTER (WHERE status = 'OK') || ' de ' || COUNT(*) AS valor FROM dq_resultados WHERE run_id = {ULT}",
               (18, 0, 6, 4), opts={**STAT, "reduceOptions": {"calcs": ["lastNotNull"], "fields": "/.*/", "values": False}}),
        painel(5, "Tempo por etapa (última execução)", "barchart",
               f"SELECT etapa, segundos FROM pipeline_etapas WHERE run_id = {ULT} ORDER BY ts",
               (0, 4, 12, 9), unit="s", decimals=1,
               opts={"orientation": "horizontal", "xField": "etapa", "showValue": "always", "legend": {"showLegend": False}}),
        painel(6, "Duração das últimas execuções", "barchart",
               "SELECT \"execução\", \"duração (s)\" FROM (SELECT to_char(fim::timestamptz AT TIME ZONE 'America/Sao_Paulo', 'DD/MM HH24:MI') AS \"execução\", "
               "segundos AS \"duração (s)\", fim FROM pipeline_runs ORDER BY fim DESC LIMIT 15) r ORDER BY fim",
               (12, 4, 12, 9), unit="s", decimals=1,
               opts={"orientation": "vertical", "xField": "execução", "showValue": "always", "legend": {"showLegend": False}}),
        painel(7, "Regras de qualidade de dados", "table",
               f"SELECT regra AS \"Regra\", tabela AS \"Tabela\", criterio AS \"Critério\", valor AS \"Valor\", status AS \"Status\" "
               f"FROM dq_resultados WHERE run_id = {ULT} ORDER BY regra",
               (0, 13, 12, 8), opts={"showHeader": True, "cellHeight": "sm"}),
        painel(8, "Linhas por etapa (última execução)", "table",
               f"SELECT etapa AS \"Etapa\", linhas AS \"Linhas\", segundos AS \"Segundos\", status AS \"Status\" "
               f"FROM pipeline_etapas WHERE run_id = {ULT} ORDER BY ts",
               (12, 13, 12, 8), opts={"showHeader": True, "cellHeight": "sm"}),
        painel(9, "Chamadas à API do SICONFI por status HTTP", "piechart",
               "SELECT CASE WHEN http_status = 200 AND linhas > 0 THEN '200 com dados' WHEN http_status = 200 THEN '200 sem entrega' "
               "ELSE 'HTTP ' || http_status END AS status, COUNT(*) AS chamadas FROM extracao_log GROUP BY 1",
               (0, 21, 8, 9), opts={"reduceOptions": {"calcs": [], "fields": "", "values": True}, "pieType": "donut",
                                     "legend": {"displayMode": "table", "placement": "right", "values": ["value"]}},
               field={"color": {"mode": "palette-classic"}}),
        painel(10, "Latência da API (segundos por chamada)", "stat",
               "SELECT ROUND(AVG(segundos)::numeric, 2) AS \"média\", ROUND(percentile_cont(0.95) WITHIN GROUP (ORDER BY segundos)::numeric, 2) AS \"p95\", "
               "SUM(CASE WHEN tentativas > 1 THEN 1 ELSE 0 END) AS \"com retry\" FROM extracao_log",
               (8, 21, 8, 9), opts={**STAT, "textMode": "value_and_name", "reduceOptions": {"calcs": ["lastNotNull"], "fields": "/.*/", "values": False}}),
        painel(11, "Bimestres entregues por capital", "table",
               "SELECT uf AS \"UF\", ente AS \"Capital\", SUM(CASE WHEN linhas > 0 THEN 1 ELSE 0 END) AS \"Bimestres com dados\", "
               "COUNT(*) AS \"Chamadas\" FROM extracao_log GROUP BY uf, ente ORDER BY 3, 1",
               (16, 21, 8, 9), opts={"showHeader": True, "cellHeight": "sm"},
               field={"custom": {"minWidth": 60}}),
    ],
)

OUT.mkdir(exist_ok=True)
for nome, d in [("financas_capitais.json", financas), ("saude_pipeline.json", saude)]:
    (OUT / nome).write_text(json.dumps(d, ensure_ascii=False, indent=2))
    print("ok", nome, len(d["panels"]), "painéis")
