"""Gera docs/VALIDACAO.md com evidências reais tiradas do workspace Databricks.

Usa o Databricks CLI já autenticado (perfil "dev"): lê o último run do Job pelo Jobs API e
consulta as tabelas por um SQL warehouse. Nada aqui altera dados: só leitura.

Uso (na raiz do projeto):
    python scripts/gerar_validacao.py
"""

from __future__ import annotations

import json
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path

PERFIL = "dev"
JOB_NOME = "pipeline_indicadores"
SAIDA = Path(__file__).resolve().parent.parent / "docs" / "VALIDACAO.md"
CLI = shutil.which("databricks") or "databricks"


def cli(*args: str) -> object:
    resultado = subprocess.run(
        [CLI, *args, "-p", PERFIL, "-o", "json"], capture_output=True, text=True, encoding="utf-8", check=True
    )
    return json.loads(resultado.stdout)


def sql(warehouse: str, consulta: str) -> tuple[list[str], list[list]]:
    corpo = json.dumps({"warehouse_id": warehouse, "statement": consulta, "wait_timeout": "50s"})
    resultado = subprocess.run(
        [CLI, "api", "post", "/api/2.0/sql/statements", "--json", corpo, "-p", PERFIL],
        capture_output=True, text=True, encoding="utf-8", check=True,
    )
    resposta = json.loads(resultado.stdout)
    if resposta["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(f"Consulta falhou: {resposta['status']}\n{consulta}")
    colunas = [c["name"] for c in resposta["manifest"]["schema"]["columns"]]
    return colunas, resposta.get("result", {}).get("data_array", [])


def tabela_md(colunas: list[str], linhas: list[list]) -> str:
    def celula(v):
        return "—" if v is None else str(v)

    saida = ["| " + " | ".join(colunas) + " |", "|" + "---|" * len(colunas)]
    saida += ["| " + " | ".join(celula(v) for v in linha) + " |" for linha in linhas]
    return "\n".join(saida)


def hora(ms: int | None) -> str:
    if not ms:
        return "—"
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%d/%m/%Y %H:%M:%S UTC")


def main() -> None:
    warehouse = cli("warehouses", "list")[0]["id"]
    job = next(j for j in cli("jobs", "list") if j["settings"]["name"].endswith(JOB_NOME))
    runs = cli("jobs", "list-runs", "--job-id", str(job["job_id"]), "--limit", "25")
    sucesso = [r for r in runs if r["state"].get("result_state") == "SUCCESS"]
    ultimo = cli("jobs", "get-run", str(sucesso[0]["run_id"]))

    partes: list[str] = []
    add = partes.append

    add("# Validação — evidências reais do pipeline\n")
    add(f"Gerado em **{datetime.now(timezone.utc):%d/%m/%Y %H:%M UTC}** pelo script `scripts/gerar_validacao.py`, "
        "que lê o workspace Databricks (Jobs API e SQL warehouse) sem alterar nada. "
        "Para regenerar: `python scripts/gerar_validacao.py`.\n")

    # 1. Run do Job
    add("## 1. Execução completa do Job (requisito 8)\n")
    add(f"- Job: `{JOB_NOME}` · run `{ultimo['run_id']}` · resultado **{ultimo['state']['result_state']}**")
    add(f"- Início: {hora(ultimo.get('start_time'))} · fim: {hora(ultimo.get('end_time'))}")
    parametros = {p["name"]: p.get("value", p.get("default")) for p in ultimo.get("job_parameters", [])}
    add(f"- Parâmetros do Job: `{json.dumps(parametros, ensure_ascii=False)}`\n")
    tarefas = sorted(ultimo["tasks"], key=lambda t: t.get("start_time") or 0)
    add(tabela_md(
        ["task", "depende de", "parâmetro da task", "resultado", "início"],
        [[t["task_key"],
          ", ".join(d["task_key"] for d in t.get("depends_on", [])) or "—",
          json.dumps(t.get("notebook_task", {}).get("base_parameters", {}), ensure_ascii=False),
          t["state"].get("result_state"),
          hora(t.get("start_time"))] for t in tarefas],
    ))
    add("\nPrint da mesma execução na interface: [`images/job_run.png`](images/job_run.png).\n")
    add("Últimas execuções do Job:\n")
    add(tabela_md(["run", "início", "resultado"],
                  [[r["run_id"], hora(r.get("start_time")), r["state"].get("result_state")] for r in runs[:10]]))

    # 2. Landing e Bronze
    add("\n## 2. Landing e Bronze (requisitos 1, 2 e 3)\n")
    add("Estrutura do catálogo:\n")
    add(tabela_md(*sql(warehouse, "SELECT table_schema AS schema, table_name AS tabela, table_type AS tipo "
                                  "FROM sgs_bcb.information_schema.tables WHERE table_schema <> 'information_schema' "
                                  "ORDER BY 1, 2")))
    add("\n")
    add(tabela_md(*sql(warehouse, "SELECT volume_schema AS schema, volume_name AS volume "
                                  "FROM sgs_bcb.information_schema.volumes ORDER BY 1, 2")))
    add("\nArquivos na landing e linhas na Bronze, por série (cada arquivo é uma extração do ano inteiro):\n")
    add(tabela_md(*sql(warehouse, """
        SELECT '1' AS serie, 'sgs_bcb.bronze.sgs_1_raw' AS tabela, count(DISTINCT arquivo_origem) AS arquivos,
               count(*) AS linhas FROM sgs_bcb.bronze.sgs_1_raw
        UNION ALL SELECT '432', 'sgs_bcb.bronze.sgs_432_raw', count(DISTINCT arquivo_origem), count(*) FROM sgs_bcb.bronze.sgs_432_raw
        UNION ALL SELECT '433', 'sgs_bcb.bronze.sgs_433_raw', count(DISTINCT arquivo_origem), count(*) FROM sgs_bcb.bronze.sgs_433_raw""")))
    add("\nLinhas por arquivo da landing (cada extração trouxe o ano completo):\n")
    add(tabela_md(*sql(warehouse, """
        SELECT '1' AS serie, regexp_extract(arquivo_origem, '[^/]+$', 0) AS arquivo, ano, count(*) AS linhas,
               min(ingerido_em) AS ingerido_em FROM sgs_bcb.bronze.sgs_1_raw GROUP BY ALL
        UNION ALL SELECT '432', regexp_extract(arquivo_origem, '[^/]+$', 0), ano, count(*), min(ingerido_em)
               FROM sgs_bcb.bronze.sgs_432_raw GROUP BY ALL
        UNION ALL SELECT '433', regexp_extract(arquivo_origem, '[^/]+$', 0), ano, count(*), min(ingerido_em)
               FROM sgs_bcb.bronze.sgs_433_raw GROUP BY ALL
        ORDER BY 1, 2""")))
    add("\nNa Bronze nada é tipado: `data` e `valor` continuam texto, como a API mandou.\n")
    add(tabela_md(*sql(warehouse, "SELECT data, valor, ano, regexp_extract(arquivo_origem, '[^/]+$', 0) AS arquivo_origem, "
                                  "ingerido_em FROM sgs_bcb.bronze.sgs_433_raw ORDER BY ingerido_em, data LIMIT 3")))

    # 3. Silver: DQ
    add("\n## 3. Silver: data quality e escopo (requisitos 4 e 5)\n")
    add("Mesmas regras do notebook `02_silver.py`, medidas sobre a Bronze atual:\n")
    regras = []
    for serie, minimo, maximo in (("1", 1, 20), ("432", 0, 100), ("433", -5, 5)):
        regras.append(f"""
        SELECT '{serie}' AS serie, count(*) AS linhas_bronze,
          count_if(d IS NULL OR v IS NULL) AS r1_obrigatorios_saem,
          count_if(d IS NOT NULL AND v IS NOT NULL AND year(d) <> ano) AS escopo_fora_do_ano_saem,
          count_if(d IS NOT NULL AND v IS NOT NULL AND year(d) = ano)
            - count(DISTINCT CASE WHEN d IS NOT NULL AND v IS NOT NULL AND year(d) = ano THEN d END) AS r2_repetidas_fica_a_mais_nova,
          count_if(d > current_date()) AS r3_futuro_job_falha,
          count_if(d IS NOT NULL AND v IS NOT NULL AND NOT v BETWEEN {minimo} AND {maximo}) AS r4_fora_da_faixa_marcadas,
          count(DISTINCT CASE WHEN d IS NOT NULL AND v IS NOT NULL AND year(d) = ano THEN d END) AS chaves_para_o_merge
        FROM (SELECT to_date(try_to_timestamp(data, 'dd/MM/yyyy')) AS d, try_cast(valor AS DECIMAL(18,6)) AS v,
                     CAST(ano AS INT) AS ano FROM sgs_bcb.bronze.sgs_{serie}_raw)""")
    add(tabela_md(*sql(warehouse, " UNION ALL ".join(regras) + " ORDER BY 1")))
    add("\nR2 conta as cópias das extrações repetidas: fica só a mais nova de cada chave.\n")

    add("\n### Silver × Bronze\n")
    add(tabela_md(*sql(warehouse, """
        SELECT codigo_serie, nome_serie, count(*) AS linhas_silver, count_if(dq_valor_fora_faixa) AS marcadas_r4,
               min(data) AS primeira_data, max(data) AS ultima_data,
               count(*) - count(DISTINCT data) AS chaves_repetidas
        FROM sgs_bcb.silver.indicadores GROUP BY ALL ORDER BY 1""")))
    add("\n`linhas_silver` = `chaves_para_o_merge` da tabela anterior, e não há chave repetida.\n")

    add("\n### Contrato da Silver: schema e comentários\n")
    add(tabela_md(*sql(warehouse, "SELECT column_name AS coluna, full_data_type AS tipo, is_nullable AS aceita_nulo, comment AS comentario "
                                  "FROM sgs_bcb.information_schema.columns WHERE table_schema = 'silver' "
                                  "AND table_name = 'indicadores' ORDER BY ordinal_position")))

    # 4. MERGE
    add("\n## 4. Idempotência: o MERGE na Silver (requisito 4)\n")
    add("Saída do `DESCRIBE HISTORY sgs_bcb.silver.indicadores` (só as operações MERGE). "
        "A primeira carga insere, e as execuções seguintes, sem dado novo, mexem em **0 linhas**.\n")
    add(tabela_md(*sql(warehouse, """
        SELECT version, timestamp, operation,
               operationMetrics.numTargetRowsInserted AS inseridas,
               operationMetrics.numTargetRowsUpdated AS atualizadas,
               operationMetrics.numTargetRowsDeleted AS apagadas
        FROM (DESCRIBE HISTORY sgs_bcb.silver.indicadores) WHERE operation = 'MERGE' ORDER BY version""")))
    add("\nPrint do mesmo histórico na interface: [`images/silver_describe_history.png`](images/silver_describe_history.png).\n")

    # 5. Gold
    add("\n## 5. Gold e conferência contra a Silver (requisito 6)\n")
    add(tabela_md(*sql(warehouse, """
        SELECT 'indicadores_mensal' AS tabela, (SELECT sum(qtd_observacoes) FROM sgs_bcb.gold.indicadores_mensal) AS soma_gold,
               (SELECT count(*) FROM sgs_bcb.silver.indicadores WHERE NOT dq_valor_fora_faixa) AS linhas_silver_validas
        UNION ALL
        SELECT 'resumo_anual', (SELECT sum(qtd_observacoes) FROM sgs_bcb.gold.resumo_anual),
               (SELECT count(*) FROM sgs_bcb.silver.indicadores WHERE NOT dq_valor_fora_faixa)""")))
    add("\n### `gold.resumo_anual`: a resposta da pergunta de negócio\n")
    add(tabela_md(*sql(warehouse, "SELECT * FROM sgs_bcb.gold.resumo_anual ORDER BY ano, codigo_serie")))
    add("\n### `gold.indicadores_mensal`\n")
    add(tabela_md(*sql(warehouse, "SELECT codigo_serie, mes, qtd_observacoes, valor_medio, valor_minimo, valor_maximo, valor_fim_mes "
                                  "FROM sgs_bcb.gold.indicadores_mensal ORDER BY codigo_serie, mes")))
    add("\n### Comentários das tabelas Gold\n")
    add(tabela_md(*sql(warehouse, "SELECT table_name AS tabela, comment AS comentario FROM sgs_bcb.information_schema.tables "
                                  "WHERE table_schema = 'gold' ORDER BY 1")))

    SAIDA.parent.mkdir(parents=True, exist_ok=True)
    SAIDA.write_text("\n".join(partes) + "\n", encoding="utf-8")
    print(f"Escrito: {SAIDA}")


if __name__ == "__main__":
    main()
