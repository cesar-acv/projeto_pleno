-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Gold — KPIs dos indicadores
-- MAGIC
-- MAGIC **Pergunta de negócio:** em 2025, como o dólar, a Selic e a inflação (IPCA) se moveram mês a mês,
-- MAGIC e quanto cada um variou no ano?
-- MAGIC
-- MAGIC Duas tabelas, cada uma respondendo uma parte da pergunta. A Gold só usa linhas da Silver
-- MAGIC **sem** a marca `dq_valor_fora_faixa`, e cada tabela confere a soma contra a Silver no fim.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS sgs_bcb.gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. `indicadores_mensal`: como cada indicador se moveu mês a mês
-- MAGIC Grão: uma linha por série e por mês.

-- COMMAND ----------

CREATE OR REPLACE TABLE sgs_bcb.gold.indicadores_mensal
COMMENT 'Gold: indicadores do SGS por série e mês. Grão: série x mês.'
AS
SELECT
  codigo_serie,
  nome_serie,
  unidade,
  CAST(date_trunc('MONTH', data) AS DATE) AS mes,
  COUNT(*)                                AS qtd_observacoes,
  ROUND(AVG(valor), 4)                    AS valor_medio,
  MIN(valor)                              AS valor_minimo,
  MAX(valor)                              AS valor_maximo,
  max_by(valor, data)                     AS valor_fim_mes
FROM sgs_bcb.silver.indicadores
WHERE NOT dq_valor_fora_faixa
GROUP BY codigo_serie, nome_serie, unidade, CAST(date_trunc('MONTH', data) AS DATE);

-- COMMAND ----------

ALTER TABLE sgs_bcb.gold.indicadores_mensal ALTER COLUMN codigo_serie    COMMENT 'Código da série no SGS (1 = dólar, 432 = Selic, 433 = IPCA).';
ALTER TABLE sgs_bcb.gold.indicadores_mensal ALTER COLUMN nome_serie      COMMENT 'Nome da série.';
ALTER TABLE sgs_bcb.gold.indicadores_mensal ALTER COLUMN unidade         COMMENT 'Unidade do valor.';
ALTER TABLE sgs_bcb.gold.indicadores_mensal ALTER COLUMN mes             COMMENT 'Primeiro dia do mês de referência.';
ALTER TABLE sgs_bcb.gold.indicadores_mensal ALTER COLUMN qtd_observacoes COMMENT 'Quantas datas da Silver entraram no mês (dias úteis no dólar, dias corridos na Selic, 1 no IPCA).';
ALTER TABLE sgs_bcb.gold.indicadores_mensal ALTER COLUMN valor_medio     COMMENT 'Média dos valores do mês.';
ALTER TABLE sgs_bcb.gold.indicadores_mensal ALTER COLUMN valor_minimo    COMMENT 'Menor valor do mês.';
ALTER TABLE sgs_bcb.gold.indicadores_mensal ALTER COLUMN valor_maximo    COMMENT 'Maior valor do mês.';
ALTER TABLE sgs_bcb.gold.indicadores_mensal ALTER COLUMN valor_fim_mes   COMMENT 'Valor da última data disponível no mês.';

-- COMMAND ----------

-- Conferência Gold x Silver: a soma das observações bate com as linhas válidas da Silver
SELECT assert_true(
  (SELECT SUM(qtd_observacoes) FROM sgs_bcb.gold.indicadores_mensal)
    = (SELECT COUNT(*) FROM sgs_bcb.silver.indicadores WHERE NOT dq_valor_fora_faixa),
  'indicadores_mensal não bate com a Silver'
) AS conferencia_mensal_ok;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. `resumo_anual`: quanto cada indicador variou no ano
-- MAGIC Grão: uma linha por série e por ano.
-- MAGIC - Dólar: variação % entre o primeiro e o último valor do ano.
-- MAGIC - Selic: a série já é uma taxa, então a variação vai em **pontos percentuais** (fim − início).
-- MAGIC   Dizer que a Selic "subiu 22%" confunde: ela foi de 12,25% para 15,00%, ou seja, +2,75 p.p.
-- MAGIC - IPCA: a série já é variação mensal, então o que interessa é o **acumulado no ano**,
-- MAGIC   que é composto (produto de `1 + taxa`), e não a soma das taxas.

-- COMMAND ----------

CREATE OR REPLACE TABLE sgs_bcb.gold.resumo_anual
COMMENT 'Gold: resumo de cada indicador do SGS no ano. Grão: série x ano.'
AS
SELECT
  codigo_serie,
  nome_serie,
  unidade,
  YEAR(data)                   AS ano,
  COUNT(*)                     AS qtd_observacoes,
  min_by(valor, data)          AS valor_inicio_ano,
  max_by(valor, data)          AS valor_fim_ano,
  ROUND(AVG(valor), 4)         AS valor_medio,
  CASE WHEN codigo_serie = 1
       THEN ROUND((max_by(valor, data) / min_by(valor, data) - 1) * 100, 2) END AS variacao_pct,
  CASE WHEN codigo_serie = 432
       THEN ROUND(max_by(valor, data) - min_by(valor, data), 2) END AS variacao_pp,
  CASE WHEN codigo_serie = 433
       THEN ROUND((EXP(SUM(LN(1 + valor / 100))) - 1) * 100, 2) END AS ipca_acumulado_pct
FROM sgs_bcb.silver.indicadores
WHERE NOT dq_valor_fora_faixa
GROUP BY codigo_serie, nome_serie, unidade, YEAR(data);

-- COMMAND ----------

ALTER TABLE sgs_bcb.gold.resumo_anual ALTER COLUMN codigo_serie       COMMENT 'Código da série no SGS.';
ALTER TABLE sgs_bcb.gold.resumo_anual ALTER COLUMN nome_serie         COMMENT 'Nome da série.';
ALTER TABLE sgs_bcb.gold.resumo_anual ALTER COLUMN unidade            COMMENT 'Unidade do valor.';
ALTER TABLE sgs_bcb.gold.resumo_anual ALTER COLUMN ano                COMMENT 'Ano de referência.';
ALTER TABLE sgs_bcb.gold.resumo_anual ALTER COLUMN qtd_observacoes    COMMENT 'Quantas datas da Silver entraram no ano.';
ALTER TABLE sgs_bcb.gold.resumo_anual ALTER COLUMN valor_inicio_ano   COMMENT 'Valor da primeira data do ano.';
ALTER TABLE sgs_bcb.gold.resumo_anual ALTER COLUMN valor_fim_ano      COMMENT 'Valor da última data do ano.';
ALTER TABLE sgs_bcb.gold.resumo_anual ALTER COLUMN valor_medio        COMMENT 'Média dos valores do ano.';
ALTER TABLE sgs_bcb.gold.resumo_anual ALTER COLUMN variacao_pct       COMMENT 'Só dólar: (fim / início - 1) x 100, em %. Nulo para as outras séries.';
ALTER TABLE sgs_bcb.gold.resumo_anual ALTER COLUMN variacao_pp        COMMENT 'Só Selic: fim - início, em pontos percentuais. Nulo para as outras séries.';
ALTER TABLE sgs_bcb.gold.resumo_anual ALTER COLUMN ipca_acumulado_pct COMMENT 'Só IPCA: inflação acumulada no ano, composta mês a mês, em %. Nulo para as outras séries.';

-- COMMAND ----------

-- Conferência Gold x Silver
SELECT assert_true(
  (SELECT SUM(qtd_observacoes) FROM sgs_bcb.gold.resumo_anual)
    = (SELECT COUNT(*) FROM sgs_bcb.silver.indicadores WHERE NOT dq_valor_fora_faixa),
  'resumo_anual não bate com a Silver'
) AS conferencia_anual_ok;
