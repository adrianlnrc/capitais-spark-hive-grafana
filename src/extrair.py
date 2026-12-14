"""Extração: baixa o RREO Anexo 01 (receitas e despesas) das 27 capitais na API pública do SICONFI.

- Incremental: arquivos já baixados são pulados (use --forcar para baixar de novo).
- Respeita o limite da API: espera entre chamadas e tenta de novo em HTTP 429/5xx com backoff.
- Telemetria: cada chamada vira uma linha em data/logs/extracao.jsonl (ente, período, status, linhas, segundos).

Uso: python -m src.extrair --anos 2025 2026
"""
from __future__ import annotations

import argparse
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests

API = "https://apidatalake.tesouro.gov.br/ords/siconfi/tt"
RAIZ = Path(__file__).resolve().parents[1] / "data"
LANDING = RAIZ / "landing" / "rreo"
LOGS = RAIZ / "logs"
PAUSA_S = 0.7
TENTATIVAS = 4


def capitais() -> list[dict]:
    """Lista as 27 capitais. O DF não tem município no SICONFI: entra como ente estadual (id 53, esfera E)."""
    itens = requests.get(f"{API}/entes", timeout=60).json()["items"]
    caps = [
        {"id_ente": e["cod_ibge"], "esfera": "M", "ente": e["ente"], "uf": e["uf"], "regiao": e["regiao"], "populacao": e["populacao"]}
        for e in itens
        if str(e.get("capital", "")).strip() == "1" and e["esfera"] == "M" and e["uf"] != "DF"
    ]
    df = next(e for e in itens if e["cod_ibge"] == 5300108)
    caps.append({"id_ente": 53, "esfera": "E", "ente": "Brasília", "uf": "DF", "regiao": "CO", "populacao": df["populacao"]})
    return sorted(caps, key=lambda c: c["uf"])


def baixar(ente: dict, ano: int, periodo: int, sessao: requests.Session) -> tuple[int, list, int]:
    params = {
        "an_exercicio": ano, "nr_periodo": periodo, "co_tipo_demonstrativo": "RREO",
        "no_anexo": "RREO-Anexo 01", "co_esfera": ente["esfera"], "id_ente": ente["id_ente"],
    }
    for tentativa in range(1, TENTATIVAS + 1):
        resp = sessao.get(f"{API}/rreo", params=params, timeout=60)
        if resp.status_code == 200:
            return 200, resp.json().get("items", []), tentativa
        if resp.status_code in (429, 500, 502, 503, 504) and tentativa < TENTATIVAS:
            time.sleep(PAUSA_S * 2 ** tentativa)
            continue
        return resp.status_code, [], tentativa
    return 0, [], TENTATIVAS


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--anos", type=int, nargs="+", default=[2025, 2026])
    ap.add_argument("--forcar", action="store_true")
    args = ap.parse_args()

    LOGS.mkdir(parents=True, exist_ok=True)
    run_id = uuid.uuid4().hex[:12]
    caps = capitais()
    (RAIZ / "landing").mkdir(parents=True, exist_ok=True)
    (RAIZ / "landing" / "capitais.json").write_text(json.dumps(caps, ensure_ascii=False, indent=1))

    sessao = requests.Session()
    novos = pulados = vazios = erros = 0
    with open(LOGS / "extracao.jsonl", "a", encoding="utf-8") as log:
        for ano in args.anos:
            for periodo in range(1, 7):
                for ente in caps:
                    destino = LANDING / f"exercicio={ano}" / f"periodo={periodo}" / f"ente={ente['id_ente']}.json"
                    if destino.exists() and not args.forcar:
                        pulados += 1
                        continue
                    t0 = time.perf_counter()
                    status, itens, tentativas = baixar(ente, ano, periodo, sessao)
                    seg = round(time.perf_counter() - t0, 3)
                    if status == 200 and itens:
                        destino.parent.mkdir(parents=True, exist_ok=True)
                        destino.write_text(json.dumps(itens, ensure_ascii=False))
                        novos += 1
                    elif status == 200:
                        vazios += 1  # período ainda não entregue pelo ente
                    else:
                        erros += 1
                    log.write(json.dumps({
                        "run_id": run_id, "ts": datetime.now(timezone.utc).isoformat(), "id_ente": ente["id_ente"],
                        "ente": ente["ente"], "uf": ente["uf"], "exercicio": ano, "periodo": periodo,
                        "http_status": status, "linhas": len(itens), "segundos": seg, "tentativas": tentativas,
                    }, ensure_ascii=False) + "\n")
                    time.sleep(PAUSA_S)
    print(f"run {run_id}: {novos} novos, {pulados} já existentes, {vazios} sem entrega, {erros} erros")


if __name__ == "__main__":
    main()
