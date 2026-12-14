# Finanças das capitais: PySpark + Hive + Grafana

Pipeline de engenharia de dados que coleta o **RREO (Relatório Resumido da Execução Orçamentária)** das **27 capitais brasileiras** na API pública do Tesouro Nacional (SICONFI), processa com **PySpark** em tabelas **Hive** (bronze, silver e gold), aplica regras de **qualidade de dados** e publica indicadores e **telemetria do pipeline** em dashboards do **Grafana**.

![Dashboard de finanças](docs/financas.jpg)
![Dashboard de saúde do pipeline](docs/saude_pipeline.jpg)

## Arquitetura

```
API SICONFI (Tesouro)                    PySpark + Hive (metastore, database `fiscal`)                 Serviço            Visualização
──────────────────────    ┌────────────────────────────────────────────────────────────────────┐   ─────────────     ─────────────────────────
src/extrair.py      ──►   │ landing JSON ─► bronze_rreo ─► silver_rreo ─► gold_capitais_bimestre │──► Postgres  ──►  Grafana
 incremental, retry,      │  (particionada    (HiveQL: tipagem,  (HiveQL: indicadores por        │   (JDBC)          · Finanças das capitais
 log por chamada          │   por exercício    tradução da coluna, capital e bimestre)           │                   · Saúde do pipeline
 (extracao.jsonl)         │   e período)       deduplicação)                                     │
                          │ dq_resultados (regras de qualidade) · pipeline_etapas / pipeline_runs │
                          └────────────────────────────────────────────────────────────────────┘
```

| Camada | Tabela Hive | O que tem |
|---|---|---|
| Bronze | `fiscal.bronze_rreo` | Linhas como vieram da API, particionadas por `exercicio` e `periodo`, com arquivo de origem e hora da ingestão |
| Silver | `fiscal.silver_rreo` | Valores tipados, coluna do demonstrativo traduzida para métrica (`previsao_atualizada`, `realizado_acumulado`, `liquidado_acumulado`…), capital e região, sem duplicatas |
| Gold | `fiscal.gold_capitais_bimestre` | Por capital e bimestre: receita prevista e realizada, % de realização x ritmo esperado, autonomia tributária, execução da despesa, resultado orçamentário, receita per capita |
| Qualidade | `fiscal.dq_resultados` | Resultado de cada regra por execução (OK, AVISO, FALHA) |
| Telemetria | `fiscal.pipeline_etapas`, `fiscal.pipeline_runs` | Tempo, volume e status de cada etapa e de cada execução |

## Monitoramento e observabilidade

- **Log da extração**: cada chamada à API vira uma linha (`data/logs/extracao.jsonl`) com capital, período, status HTTP, linhas, segundos e tentativas.
- **Resiliência**: pausa entre chamadas e novas tentativas com backoff em HTTP 429 e 5xx; a extração é incremental (só baixa o que falta).
- **Regras de qualidade**: chave duplicada na silver, receita nula, percentual fora da faixa, receita acumulada que diminui entre bimestres e cobertura de capitais no último período. Uma FALHA marca a execução como falha.
- **Dashboard "Saúde do pipeline"**: status e duração da última execução, tempo e linhas por etapa, histórico de duração, regras de qualidade, chamadas à API por status HTTP, latência média e p95 e bimestres entregues por capital.

## Como rodar

Requisitos: Python 3.12, Java 17 ou 21, Docker e [uv](https://docs.astral.sh/uv/).

```bash
make setup      # ambiente Python com PySpark
make up         # Postgres (porta 5433) e Grafana (porta 3001)
make extrair    # baixa o RREO das 27 capitais (2025 e 2026)
make pipeline   # bronze -> silver -> gold -> Postgres
make testes     # testes do pipeline com Spark local
```

Grafana: <http://localhost:3001> (acesso anônimo de leitura; admin/admin para editar).

## Decisões

- **Hive com metastore embutido (Derby)**: as tabelas são criadas com HiveQL (`CREATE TABLE … STORED AS PARQUET AS SELECT`) e ficam registradas no metastore, o que permite consultá-las por nome entre execuções sem infraestrutura extra. Num ambiente real, o mesmo código aponta para um metastore Hive externo trocando a configuração `javax.jdo.option.ConnectionURL`.
- **Postgres como camada de serviço**: o Grafana não lê Parquet; a camada gold, a qualidade e a telemetria são publicadas via JDBC.
- **DF**: Brasília não aparece como município no SICONFI; o DF entra como ente estadual (`id_ente=53`, esfera `E`).

## Fonte

Tesouro Nacional, API de Dados Abertos do SICONFI: <https://apidatalake.tesouro.gov.br/docs/siconfi/>. Dados públicos.
