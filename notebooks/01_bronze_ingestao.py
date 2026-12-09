# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze — ingestão parametrizada do SGS (Banco Central)
# MAGIC
# MAGIC Um notebook só para todas as séries. A série é a "fatia" da API e vira o parâmetro:
# MAGIC a pasta da landing, o checkpoint e o nome da tabela saem dela, ninguém escolhe à mão.
# MAGIC
# MAGIC | Parâmetro | O que é | Valores |
# MAGIC |---|---|---|
# MAGIC | `serie` | Código da série no SGS | `1` = dólar comercial (venda), `432` = meta Selic, `433` = IPCA mensal |
# MAGIC | `ano` | Ano a extrair da API (01/01 a 31/12) | ex.: `2025` |
# MAGIC | `extrair` | `sim` baixa da API para a landing antes de carregar; `nao` só carrega o que já está na landing | `sim` / `nao` |
# MAGIC
# MAGIC Fluxo: **API → landing** (arquivo JSON cru, conferido) **→ Bronze** (Auto Loader, dado do jeito que chegou + colunas de controle).

# COMMAND ----------

dbutils.widgets.dropdown("serie", "1", ["1", "432", "433"], "Código da série SGS")
dbutils.widgets.text("ano", "2025", "Ano")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"], "Baixar da API?")

SERIE = dbutils.widgets.get("serie")
ANO = int(dbutils.widgets.get("ano"))
EXTRAIR = dbutils.widgets.get("extrair") == "sim"

CATALOGO = "sgs_bcb"
LANDING = f"/Volumes/{CATALOGO}/bronze/landing/serie={SERIE}"
PASTA_ANO = f"{LANDING}/ano={ANO}"
CHECKPOINT = f"/Volumes/{CATALOGO}/bronze/checkpoints/sgs_{SERIE}_raw"
TABELA = f"{CATALOGO}.bronze.sgs_{SERIE}_raw"

print(f"serie={SERIE} ano={ANO} extrair={EXTRAIR}")
print(f"landing={PASTA_ANO}\ntabela={TABELA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Garantir a estrutura
# MAGIC Tudo que o notebook usa é criado se ainda não existir: catálogo, schemas e volumes.

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
for schema in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.checkpoints")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Extração: API → landing
# MAGIC - Endpoint: `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{serie}/dados?formato=json&dataInicial=..&dataFinal=..`
# MAGIC - Sem chave. Para séries diárias o SGS aceita no máximo 10 anos por pedido: um ano por chamada fica bem dentro do limite.
# MAGIC - Resposta: lista JSON `[{"data": "dd/MM/yyyy", "valor": "texto"}]`. A API não informa um total.
# MAGIC   Por isso a conferência contra a API tem duas partes:
# MAGIC   1. **Completude pelo calendário:** cada série tem uma frequência conhecida, então dá para saber se faltou data.
# MAGIC      - Selic (diária): nenhum dia pode faltar entre a primeira e a última data.
# MAGIC      - IPCA (mensal): um registro por mês, sempre no dia 1, sem pular mês.
# MAGIC      - Dólar (dias úteis): nenhuma data em fim de semana e nenhum buraco maior que 5 dias
# MAGIC        (o maior intervalo normal é o Carnaval: sexta → quarta).
# MAGIC        **Limitação:** sem um calendário de feriados, um único dia útil faltando não é detectado,
# MAGIC        porque ele parece um feriado. A regra pega buracos grandes e datas impossíveis.
# MAGIC      - Ano já fechado: a série tem que começar no início de janeiro e terminar no fim de dezembro.
# MAGIC   2. **Contagem do que veio:** o arquivo gravado tem o mesmo número de registros da resposta, e depois a Bronze tem o arquivo inteiro.
# MAGIC - **Só grava arquivo novo se a resposta mudou.** O pedido é sempre do ano inteiro, porque o SGS pode revisar valores antigos
# MAGIC   e o volume é pequeno (centenas de linhas). A resposta é comparada com o último arquivo do mesmo ano:
# MAGIC   - igual: nada é gravado, e a Bronze recebe 0 linhas;
# MAGIC   - diferente (dia novo publicado ou valor revisado): grava um arquivo novo com o horário no nome.
# MAGIC   O arquivo antigo nunca é sobrescrito, porque o Auto Loader não relê arquivo que já processou.
# MAGIC - 429 (limite) e 5xx (erro do servidor) tentam de novo com espera crescente. 4xx é erro nosso e para o notebook.

# COMMAND ----------

import json
import os
import time
from datetime import datetime, timezone

import requests

URL = f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{SERIE}/dados"
PARAMS = {"formato": "json", "dataInicial": f"01/01/{ANO}", "dataFinal": f"31/12/{ANO}"}


def baixar(tentativas: int = 5) -> list:
    for tentativa in range(1, tentativas + 1):
        resp = requests.get(URL, params=PARAMS, timeout=60, headers={"Accept": "application/json"})
        if resp.status_code == 200:
            return resp.json()
        if resp.status_code == 429 or resp.status_code >= 500:
            espera = 2 ** tentativa
            print(f"HTTP {resp.status_code}, tentativa {tentativa}/{tentativas}, esperando {espera}s")
            time.sleep(espera)
            continue
        resp.raise_for_status()
    raise RuntimeError(f"API não respondeu 200 depois de {tentativas} tentativas")


# Frequência de cada série: base da conferência de completude
FREQUENCIA = {"1": "dias_uteis", "432": "diaria", "433": "mensal"}


def conferir_completude(registros: list) -> None:
    datas = sorted(datetime.strptime(r["data"], "%d/%m/%Y").date() for r in registros)
    freq = FREQUENCIA[SERIE]
    ano_fechado = ANO < datetime.now(timezone.utc).year
    problemas = []

    if freq == "diaria":
        buracos = [(a, b) for a, b in zip(datas, datas[1:]) if (b - a).days != 1]
        if buracos:
            problemas.append(f"{len(buracos)} buraco(s) entre dias, ex.: {buracos[0]}")
        if ano_fechado and (datas[0].strftime("%m-%d") != "01-01" or datas[-1].strftime("%m-%d") != "12-31"):
            problemas.append(f"ano fechado deveria ir de 01/01 a 31/12, veio {datas[0]} a {datas[-1]}")
    elif freq == "mensal":
        if any(d.day != 1 for d in datas):
            problemas.append("existe data mensal fora do dia 1")
        meses = [d.month for d in datas]
        if meses != list(range(meses[0], meses[0] + len(meses))):
            problemas.append(f"meses pulados: {meses}")
        if ano_fechado and len(datas) != 12:
            problemas.append(f"ano fechado deveria ter 12 meses, veio {len(datas)}")
    else:  # dias úteis
        fds = [d for d in datas if d.weekday() >= 5]
        if fds:
            problemas.append(f"{len(fds)} data(s) em fim de semana, ex.: {fds[0]}")
        buracos = [(a, b) for a, b in zip(datas, datas[1:]) if (b - a).days > 5]
        if buracos:
            problemas.append(f"{len(buracos)} intervalo(s) maior(es) que 5 dias, ex.: {buracos[0]}")
        if ano_fechado and (datas[0].day > 7 or datas[0].month != 1 or datas[-1] < datas[-1].replace(month=12, day=24)):
            problemas.append(f"ano fechado deveria cobrir o começo de janeiro e o fim de dezembro, veio {datas[0]} a {datas[-1]}")

    if problemas:
        raise ValueError(f"Completude da série {SERIE} em {ANO} falhou: " + " | ".join(problemas))
    print(f"Conferência de completude ({freq}): {len(datas)} registros de {datas[0]} a {datas[-1]} -> OK")


arquivo_novo = None
if EXTRAIR:
    registros = baixar()
    if not registros:
        raise ValueError(f"A API devolveu 0 registros para a série {SERIE} em {ANO}")
    conferir_completude(registros)

    os.makedirs(PASTA_ANO, exist_ok=True)
    anteriores = sorted(n for n in os.listdir(PASTA_ANO) if n.endswith(".json"))
    ultimo = None
    if anteriores:
        with open(f"{PASTA_ANO}/{anteriores[-1]}", encoding="utf-8") as f:
            ultimo = json.load(f)

    if registros == ultimo:
        print(f"Resposta igual ao último arquivo ({anteriores[-1]}): nada novo gravado na landing")
    else:
        carimbo = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        arquivo_novo = f"{PASTA_ANO}/sgs_{SERIE}_{ANO}_{carimbo}.json"
        with open(arquivo_novo, "w", encoding="utf-8") as f:
            json.dump(registros, f, ensure_ascii=False)

        # Conferência landing x API: o arquivo gravado tem exatamente o que a API mandou
        with open(arquivo_novo, encoding="utf-8") as f:
            no_arquivo = len(json.load(f))
        assert no_arquivo == len(registros), f"API={len(registros)} arquivo={no_arquivo}"
        print(f"Conferência landing x API: API={len(registros)} | arquivo={no_arquivo} -> OK")
        print(f"Arquivo novo: {arquivo_novo}")
else:
    print("extrair=nao: nada baixado, só carrega o que já está na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Landing → Bronze com Auto Loader
# MAGIC - O checkpoint guarda quais arquivos já foram lidos: rodar de novo sem arquivo novo carrega **0 linhas**.
# MAGIC - `multiLine`: o arquivo é uma lista JSON. Cada item da lista vira uma linha.
# MAGIC - Na Bronze nada é tipado nem corrigido: `data` e `valor` continuam texto, como vieram.
# MAGIC - A pasta `ano=AAAA` vira a coluna `ano` (partição chave=valor).
# MAGIC - Colunas de controle: `ingerido_em` (quando entrou) e `arquivo_origem` (de qual arquivo veio).

# COMMAND ----------

from pyspark.sql import functions as F

antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0

fluxo = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT}/schema")
    .option("cloudFiles.schemaHints", "data STRING, valor STRING")
    .option("cloudFiles.partitionColumns", "ano")
    .load(LANDING)
    .withColumn("ingerido_em", F.current_timestamp())
    .withColumn("arquivo_origem", F.col("_metadata.file_path"))
)

consulta = (
    fluxo.writeStream
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(TABELA)
)
consulta.awaitTermination()

depois = spark.table(TABELA).count()
print(f"Linhas novas na Bronze nesta execução: {depois - antes} (antes={antes}, depois={depois})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Conferência Bronze x landing
# MAGIC O arquivo baixado agora tem que estar inteiro na Bronze.

# COMMAND ----------

if arquivo_novo:
    nome = os.path.basename(arquivo_novo)
    na_bronze = spark.table(TABELA).filter(F.col("arquivo_origem").endswith(nome)).count()
    assert na_bronze == len(registros), f"arquivo={len(registros)} bronze={na_bronze}"
    print(f"Conferência Bronze x landing: arquivo={len(registros)} | bronze={na_bronze} -> OK")

print(f"Total na tabela {TABELA}: {spark.table(TABELA).count()} linhas")
