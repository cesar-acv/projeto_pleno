# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver — indicadores tipados, com contrato e data quality
# MAGIC
# MAGIC **Grão: uma linha por série e por data** (chave = `codigo_serie` + `data`).
# MAGIC As três Bronze (`sgs_1_raw`, `sgs_432_raw`, `sgs_433_raw`) caem numa Silver só, `sgs_bcb.silver.indicadores`,
# MAGIC com a coluna `codigo_serie` dizendo de onde veio cada linha.
# MAGIC
# MAGIC | Parâmetro | O que é | Valores |
# MAGIC |---|---|---|
# MAGIC | `serie` | Qual Bronze entra no MERGE desta execução | `1`, `432`, `433` |
# MAGIC
# MAGIC Escrita por **MERGE** com condição de versão. O SGS não tem campo de "última atualização",
# MAGIC então a versão é `ingerido_em`: a linha da Silver só muda se chegou uma extração **mais nova** e com **valor diferente**.
# MAGIC Rodar de novo sem dado novo mexe em **0 linhas**.

# COMMAND ----------

dbutils.widgets.dropdown("serie", "1", ["1", "432", "433"], "Código da série SGS")
SERIE = int(dbutils.widgets.get("serie"))

CATALOGO = "sgs_bcb"
BRONZE = f"{CATALOGO}.bronze.sgs_{SERIE}_raw"
SILVER = f"{CATALOGO}.silver.indicadores"

# Catálogo das séries: nome, unidade e a faixa plausível usada na regra de data quality 4.
# As faixas saíram de olhar o dado de 2025 (dólar 5,27 a 6,21; Selic 12,25 a 15,00; IPCA -0,11 a 1,31)
# com folga larga, porque a regra existe para pegar valor absurdo, não para vigiar o mercado.
# O IPCA pode ser negativo (deflação): por isso a faixa dele começa abaixo de zero.
SERIES = {
    1: ("Dólar comercial (venda)", "R$ por US$", 1.0, 20.0),
    432: ("Meta Selic", "% ao ano", 0.0, 100.0),
    433: ("IPCA - variação mensal", "% ao mês", -5.0, 5.0),
}
NOME, UNIDADE, FAIXA_MIN, FAIXA_MAX = SERIES[SERIE]
print(f"serie={SERIE} ({NOME}) | bronze={BRONZE} -> silver={SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Contrato da Silver
# MAGIC Schema explícito, com comentário em cada coluna. A tabela é criada uma vez e só recebe MERGE.

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  codigo_serie          INT            NOT NULL COMMENT 'Código da série no SGS do Banco Central (1 = dólar, 432 = Selic, 433 = IPCA). Parte da chave.',
  nome_serie            STRING                  COMMENT 'Nome legível da série.',
  unidade               STRING                  COMMENT 'Unidade do valor: R$ por US$, % ao ano ou % ao mês.',
  data                  DATE           NOT NULL COMMENT 'Data de referência do valor (veio como texto dd/MM/yyyy). Parte da chave. Para o IPCA é o 1º dia do mês.',
  valor                 DECIMAL(18,6)           COMMENT 'Valor da série na data (veio como texto, convertido para decimal).',
  dq_valor_fora_faixa   BOOLEAN                 COMMENT 'Regra de DQ 4: TRUE quando o valor está fora da faixa plausível da série. A linha fica, mas a Gold não usa.',
  arquivo_origem        STRING                  COMMENT 'Arquivo da landing de onde a linha veio.',
  ingerido_em           TIMESTAMP               COMMENT 'Quando a linha entrou na Bronze. É a VERSÃO usada no MERGE.',
  atualizado_silver_em  TIMESTAMP               COMMENT 'Quando a linha foi inserida ou alterada na Silver.'
)
COMMENT 'Indicadores econômicos do SGS/Banco Central. Grão: uma linha por série e data.'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Tipar
# MAGIC `try_` nas conversões: o que não converte vira nulo e é contado pela regra 1, em vez de derrubar o notebook.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

bronze = spark.table(BRONZE)
n_bronze = bronze.count()

tipado = bronze.select(
    F.lit(SERIE).cast("int").alias("codigo_serie"),
    F.lit(NOME).alias("nome_serie"),
    F.lit(UNIDADE).alias("unidade"),
    F.expr("to_date(try_to_timestamp(data, 'dd/MM/yyyy'))").alias("data"),
    F.expr("try_cast(valor AS DECIMAL(18,6))").alias("valor"),
    F.col("ano").cast("int").alias("ano_pasta"),
    "arquivo_origem",
    "ingerido_em",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Data quality e escopo
# MAGIC
# MAGIC | # | Regra | O que acontece com quem viola |
# MAGIC |---|---|---|
# MAGIC | 1 | `data` e `valor` obrigatórios e conversíveis | **sai** da Silver (sem chave ou sem valor não há o que guardar) |
# MAGIC | 2 | chave (`codigo_serie`, `data`) sem repetição | repetição vem de reextração: **fica só a versão mais nova** (`ingerido_em`) |
# MAGIC | 3 | `data` não pode estar no futuro | **o Job falha**: data futura significa erro na API ou no parse, ninguém deve consumir |
# MAGIC | 4 | `valor` dentro da faixa plausível da série | a linha **fica com uma marca** (`dq_valor_fora_faixa`) e a Gold não a usa |
# MAGIC
# MAGIC **Escopo:** só entram datas do mesmo ano da pasta (`ano=`) de onde o arquivo veio.
# MAGIC Pedimos 01/01 a 31/12 de um ano, então uma data de outro ano é sinal de pedido errado.

# COMMAND ----------

# Regra 1: obrigatórios
viola_1 = tipado.filter(F.col("data").isNull() | F.col("valor").isNull())
n_viola_1 = viola_1.count()
valido = tipado.filter(F.col("data").isNotNull() & F.col("valor").isNotNull())

# Escopo: data do mesmo ano da pasta
fora_escopo = valido.filter(F.year("data") != F.col("ano_pasta"))
n_fora_escopo = fora_escopo.count()
no_escopo = valido.filter(F.year("data") == F.col("ano_pasta"))

# Regra 2: chave repetida (reextrações) -> fica a versão mais nova
n_antes_dedup = no_escopo.count()
janela = Window.partitionBy("codigo_serie", "data").orderBy(F.col("ingerido_em").desc())
dedup = no_escopo.withColumn("_rn", F.row_number().over(janela)).filter("_rn = 1").drop("_rn")
n_dedup = dedup.count()
n_viola_2 = n_antes_dedup - n_dedup

# Regra 3: data no futuro -> falha
n_viola_3 = dedup.filter(F.col("data") > F.current_date()).count()

# Regra 4: faixa plausível -> marca
origem = dedup.withColumn(
    "dq_valor_fora_faixa", ~F.col("valor").between(FAIXA_MIN, FAIXA_MAX)
).withColumn("atualizado_silver_em", F.current_timestamp())
n_viola_4 = origem.filter("dq_valor_fora_faixa").count()

resumo = spark.createDataFrame(
    [
        ("linhas na Bronze", n_bronze, "-"),
        ("1. data/valor obrigatórios", n_viola_1, "saem"),
        ("escopo: data fora do ano da pasta", n_fora_escopo, "saem"),
        ("2. chave repetida (reextração)", n_viola_2, "fica a versão mais nova"),
        ("3. data no futuro", n_viola_3, "Job falha"),
        (f"4. valor fora de [{FAIXA_MIN}, {FAIXA_MAX}]", n_viola_4, "ficam marcadas"),
        ("linhas que vão para o MERGE", n_dedup, "-"),
    ],
    "regra string, linhas long, decisao string",
)
display(resumo)

if n_viola_3 > 0:
    raise ValueError(f"Regra 3: {n_viola_3} linha(s) com data no futuro na série {SERIE}. Pipeline interrompido.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. MERGE por chave com condição de versão
# MAGIC - Chave nova → **INSERT**
# MAGIC - Chave existe, extração mais nova **e** valor diferente → **UPDATE**
# MAGIC - Chave existe e nada mudou → **não mexe**

# COMMAND ----------

colunas = [
    "codigo_serie", "nome_serie", "unidade", "data", "valor",
    "dq_valor_fora_faixa", "arquivo_origem", "ingerido_em", "atualizado_silver_em",
]
origem.select(*colunas).createOrReplaceTempView("origem")

resultado = spark.sql(f"""
MERGE INTO {SILVER} AS t
USING origem AS s
  ON t.codigo_serie = s.codigo_serie AND t.data = s.data
WHEN MATCHED AND s.ingerido_em > t.ingerido_em AND s.valor <> t.valor THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""").first()

print(
    f"MERGE série {SERIE}: afetadas={resultado['num_affected_rows']} | "
    f"atualizadas={resultado['num_updated_rows']} | inseridas={resultado['num_inserted_rows']}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Conferência Silver x Bronze
# MAGIC Depois do MERGE, a Silver tem que ter exatamente uma linha para cada chave válida da Bronze.

# COMMAND ----------

n_silver = spark.table(SILVER).filter(F.col("codigo_serie") == SERIE).count()
assert n_silver == n_dedup, f"bronze válida={n_dedup} silver={n_silver}"
print(
    f"Conferência Silver x Bronze (série {SERIE}): bronze={n_bronze} | "
    f"saíram={n_viola_1 + n_fora_escopo} | duplicadas={n_viola_2} | "
    f"chaves válidas={n_dedup} | silver={n_silver} -> OK"
)
