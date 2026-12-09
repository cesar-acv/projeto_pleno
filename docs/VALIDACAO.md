# Validação — evidências reais do pipeline

Gerado em **09/12/2026 21:54 UTC** pelo script `scripts/gerar_validacao.py`, que lê o workspace Databricks (Jobs API e SQL warehouse) sem alterar nada. Para regenerar: `python scripts/gerar_validacao.py`.

## 1. Execução completa do Job (requisito 8)

- Job: `pipeline_indicadores` · run `965364508097091` · resultado **SUCCESS**
- Início: 09/12/2026 16:12:33 UTC · fim: 09/12/2026 16:14:27 UTC
- Parâmetros do Job: `{"ano": "2025", "extrair": "sim"}`

| task | depende de | parâmetro da task | resultado | início |
|---|---|---|---|---|
| bronze_dolar | — | {"serie": "1"} | SUCCESS | 09/12/2026 16:12:33 UTC |
| bronze_ipca | — | {"serie": "433"} | SUCCESS | 09/12/2026 16:12:33 UTC |
| bronze_selic | — | {"serie": "432"} | SUCCESS | 09/12/2026 16:12:33 UTC |
| silver_dolar | bronze_dolar | {"serie": "1"} | SUCCESS | 09/12/2026 16:13:04 UTC |
| silver_selic | bronze_selic, silver_dolar | {"serie": "432"} | SUCCESS | 09/12/2026 16:13:24 UTC |
| silver_ipca | bronze_ipca, silver_selic | {"serie": "433"} | SUCCESS | 09/12/2026 16:13:40 UTC |
| gold | silver_ipca | {} | SUCCESS | 09/12/2026 16:13:56 UTC |

Print da mesma execução na interface: [`images/job_run.png`](images/job_run.png).

Últimas execuções do Job:

| run | início | resultado |
|---|---|---|
| 965364508097091 | 09/12/2026 16:12:33 UTC | SUCCESS |
| 273491155019572 | 09/12/2026 16:09:59 UTC | SUCCESS |
| 1060072072067058 | 09/12/2026 13:12:58 UTC | SUCCESS |
| 829598037575988 | 09/12/2026 13:10:13 UTC | FAILED |
| 193492842034712 | 09/12/2026 13:08:07 UTC | FAILED |

## 2. Landing e Bronze (requisitos 1, 2 e 3)

Estrutura do catálogo:

| schema | tabela | tipo |
|---|---|---|
| bronze | sgs_1_raw | MANAGED |
| bronze | sgs_432_raw | MANAGED |
| bronze | sgs_433_raw | MANAGED |
| gold | indicadores_mensal | MANAGED |
| gold | resumo_anual | MANAGED |
| silver | indicadores | MANAGED |


| schema | volume |
|---|---|
| bronze | checkpoints |
| bronze | landing |

Arquivos na landing e linhas na Bronze, por série (cada arquivo é uma extração do ano inteiro):

| serie | tabela | arquivos | linhas |
|---|---|---|---|
| 1 | sgs_bcb.bronze.sgs_1_raw | 4 | 1008 |
| 432 | sgs_bcb.bronze.sgs_432_raw | 4 | 1460 |
| 433 | sgs_bcb.bronze.sgs_433_raw | 4 | 48 |

Linhas por arquivo da landing (cada extração trouxe o ano completo):

| serie | arquivo | ano | linhas | ingerido_em |
|---|---|---|---|---|
| 1 | sgs_1_2025_20261209T130838Z.json | 2025 | 252 | 2026-12-09T13:08:59.497Z |
| 1 | sgs_1_2025_20261209T130934Z.json | 2025 | 252 | 2026-12-09T13:09:40.362Z |
| 1 | sgs_1_2025_20261209T131033Z.json | 2025 | 252 | 2026-12-09T13:10:41.257Z |
| 1 | sgs_1_2025_20261209T131314Z.json | 2025 | 252 | 2026-12-09T13:13:20.823Z |
| 432 | sgs_432_2025_20261209T130838Z.json | 2025 | 365 | 2026-12-09T13:08:59.497Z |
| 432 | sgs_432_2025_20261209T130934Z.json | 2025 | 365 | 2026-12-09T13:09:40.497Z |
| 432 | sgs_432_2025_20261209T131033Z.json | 2025 | 365 | 2026-12-09T13:10:41.415Z |
| 432 | sgs_432_2025_20261209T131314Z.json | 2025 | 365 | 2026-12-09T13:13:21.113Z |
| 433 | sgs_433_2025_20261209T130838Z.json | 2025 | 12 | 2026-12-09T13:08:59.497Z |
| 433 | sgs_433_2025_20261209T130934Z.json | 2025 | 12 | 2026-12-09T13:09:40.400Z |
| 433 | sgs_433_2025_20261209T131034Z.json | 2025 | 12 | 2026-12-09T13:10:41.081Z |
| 433 | sgs_433_2025_20261209T131314Z.json | 2025 | 12 | 2026-12-09T13:13:20.639Z |

Na Bronze nada é tipado: `data` e `valor` continuam texto, como a API mandou.

| data | valor | ano | arquivo_origem | ingerido_em |
|---|---|---|---|---|
| 01/01/2025 | 0.16 | 2025 | sgs_433_2025_20261209T130838Z.json | 2026-12-09T13:08:59.497Z |
| 01/02/2025 | 1.31 | 2025 | sgs_433_2025_20261209T130838Z.json | 2026-12-09T13:08:59.497Z |
| 01/03/2025 | 0.56 | 2025 | sgs_433_2025_20261209T130838Z.json | 2026-12-09T13:08:59.497Z |

## 3. Silver: data quality e escopo (requisitos 4 e 5)

Mesmas regras do notebook `02_silver.py`, medidas sobre a Bronze atual:

| serie | linhas_bronze | r1_obrigatorios_saem | escopo_fora_do_ano_saem | r2_repetidas_fica_a_mais_nova | r3_futuro_job_falha | r4_fora_da_faixa_marcadas | chaves_para_o_merge |
|---|---|---|---|---|---|---|---|
| 1 | 1008 | 0 | 0 | 756 | 0 | 0 | 252 |
| 432 | 1460 | 0 | 0 | 1095 | 0 | 0 | 365 |
| 433 | 48 | 0 | 0 | 36 | 0 | 0 | 12 |

R2 conta as cópias das extrações repetidas: fica só a mais nova de cada chave.


### Silver × Bronze

| codigo_serie | nome_serie | linhas_silver | marcadas_r4 | primeira_data | ultima_data | chaves_repetidas |
|---|---|---|---|---|---|---|
| 1 | Dólar comercial (venda) | 252 | 0 | 2025-01-02 | 2025-12-31 | 0 |
| 432 | Meta Selic | 365 | 0 | 2025-01-01 | 2025-12-31 | 0 |
| 433 | IPCA - variação mensal | 12 | 0 | 2025-01-01 | 2025-12-01 | 0 |

`linhas_silver` = `chaves_para_o_merge` da tabela anterior, e não há chave repetida.


### Contrato da Silver: schema e comentários

| coluna | tipo | aceita_nulo | comentario |
|---|---|---|---|
| codigo_serie | int | NO | Código da série no SGS do Banco Central (1 = dólar, 432 = Selic, 433 = IPCA). Parte da chave. |
| nome_serie | string | YES | Nome legível da série. |
| unidade | string | YES | Unidade do valor: R$ por US$, % ao ano ou % ao mês. |
| data | date | NO | Data de referência do valor (veio como texto dd/MM/yyyy). Parte da chave. Para o IPCA é o 1º dia do mês. |
| valor | decimal(18,6) | YES | Valor da série na data (veio como texto, convertido para decimal). |
| dq_valor_fora_faixa | boolean | YES | Regra de DQ 4: TRUE quando o valor está fora da faixa plausível da série. A linha fica, mas a Gold não usa. |
| arquivo_origem | string | YES | Arquivo da landing de onde a linha veio. |
| ingerido_em | timestamp | YES | Quando a linha entrou na Bronze. É a VERSÃO usada no MERGE. |
| atualizado_silver_em | timestamp | YES | Quando a linha foi inserida ou alterada na Silver. |

## 4. Idempotência: o MERGE na Silver (requisito 4)

Saída do `DESCRIBE HISTORY sgs_bcb.silver.indicadores` (só as operações MERGE). A primeira carga insere, e as execuções seguintes, sem dado novo, mexem em **0 linhas**.

| version | timestamp | operation | inseridas | atualizadas | apagadas |
|---|---|---|---|---|---|
| 1 | 2026-12-09T13:11:12.898Z | MERGE | 252 | 0 | 0 |
| 2 | 2026-12-09T13:11:30.412Z | MERGE | 365 | 0 | 0 |
| 3 | 2026-12-09T13:11:47.580Z | MERGE | 12 | 0 | 0 |
| 4 | 2026-12-09T13:13:44.048Z | MERGE | 0 | 0 | 0 |
| 5 | 2026-12-09T13:14:00.876Z | MERGE | 0 | 0 | 0 |
| 6 | 2026-12-09T13:14:18.449Z | MERGE | 0 | 0 | 0 |
| 7 | 2026-12-09T16:11:00.491Z | MERGE | 0 | 0 | 0 |
| 8 | 2026-12-09T16:11:19.287Z | MERGE | 0 | 0 | 0 |
| 9 | 2026-12-09T16:11:35.801Z | MERGE | 0 | 0 | 0 |
| 10 | 2026-12-09T16:13:19.777Z | MERGE | 0 | 0 | 0 |
| 11 | 2026-12-09T16:13:36.185Z | MERGE | 0 | 0 | 0 |
| 12 | 2026-12-09T16:13:52.019Z | MERGE | 0 | 0 | 0 |

Print do mesmo histórico na interface: [`images/silver_describe_history.png`](images/silver_describe_history.png).


## 5. Gold e conferência contra a Silver (requisito 6)

| tabela | soma_gold | linhas_silver_validas |
|---|---|---|
| indicadores_mensal | 629 | 629 |
| resumo_anual | 629 | 629 |

### `gold.resumo_anual`: a resposta da pergunta de negócio

| codigo_serie | nome_serie | unidade | ano | qtd_observacoes | valor_inicio_ano | valor_fim_ano | valor_medio | variacao_pct | variacao_pp | ipca_acumulado_pct |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | Dólar comercial (venda) | R$ por US$ | 2025 | 252 | 6.208600 | 5.502400 | 5.5855 | -11.37 | — | — |
| 432 | Meta Selic | % ao ano | 2025 | 365 | 12.250000 | 15.000000 | 14.4171 | — | 2.75 | — |
| 433 | IPCA - variação mensal | % ao mês | 2025 | 12 | 0.160000 | 0.330000 | 0.3492 | — | — | 4.26 |

### `gold.indicadores_mensal`

| codigo_serie | mes | qtd_observacoes | valor_medio | valor_minimo | valor_maximo | valor_fim_mes |
|---|---|---|---|---|---|---|
| 1 | 2025-01-01 | 22 | 6.0218 | 5.830100 | 6.208600 | 5.830100 |
| 1 | 2025-02-01 | 20 | 5.7656 | 5.697900 | 5.868700 | 5.848800 |
| 1 | 2025-03-01 | 19 | 5.7468 | 5.662800 | 5.834600 | 5.742200 |
| 1 | 2025-04-01 | 20 | 5.7837 | 5.606700 | 6.060500 | 5.660800 |
| 1 | 2025-05-01 | 21 | 5.6674 | 5.610000 | 5.737500 | 5.708700 |
| 1 | 2025-06-01 | 20 | 5.5471 | 5.457100 | 5.693700 | 5.457100 |
| 1 | 2025-07-01 | 23 | 5.5285 | 5.409000 | 5.603400 | 5.602100 |
| 1 | 2025-08-01 | 21 | 5.4469 | 5.392800 | 5.543600 | 5.426400 |
| 1 | 2025-09-01 | 22 | 5.3674 | 5.301000 | 5.468000 | 5.318600 |
| 1 | 2025-10-01 | 23 | 5.3855 | 5.320800 | 5.498200 | 5.384300 |
| 1 | 2025-11-01 | 19 | 5.3409 | 5.272900 | 5.394800 | 5.333800 |
| 1 | 2025-12-01 | 22 | 5.4531 | 5.295200 | 5.573900 | 5.502400 |
| 432 | 2025-01-01 | 31 | 12.3145 | 12.250000 | 13.250000 | 13.250000 |
| 432 | 2025-02-01 | 28 | 13.2500 | 13.250000 | 13.250000 | 13.250000 |
| 432 | 2025-03-01 | 31 | 13.6371 | 13.250000 | 14.250000 | 14.250000 |
| 432 | 2025-04-01 | 30 | 14.2500 | 14.250000 | 14.250000 | 14.250000 |
| 432 | 2025-05-01 | 31 | 14.6371 | 14.250000 | 14.750000 | 14.750000 |
| 432 | 2025-06-01 | 30 | 14.8500 | 14.750000 | 15.000000 | 15.000000 |
| 432 | 2025-07-01 | 31 | 15.0000 | 15.000000 | 15.000000 | 15.000000 |
| 432 | 2025-08-01 | 31 | 15.0000 | 15.000000 | 15.000000 | 15.000000 |
| 432 | 2025-09-01 | 30 | 15.0000 | 15.000000 | 15.000000 | 15.000000 |
| 432 | 2025-10-01 | 31 | 15.0000 | 15.000000 | 15.000000 | 15.000000 |
| 432 | 2025-11-01 | 30 | 15.0000 | 15.000000 | 15.000000 | 15.000000 |
| 432 | 2025-12-01 | 31 | 15.0000 | 15.000000 | 15.000000 | 15.000000 |
| 433 | 2025-01-01 | 1 | 0.1600 | 0.160000 | 0.160000 | 0.160000 |
| 433 | 2025-02-01 | 1 | 1.3100 | 1.310000 | 1.310000 | 1.310000 |
| 433 | 2025-03-01 | 1 | 0.5600 | 0.560000 | 0.560000 | 0.560000 |
| 433 | 2025-04-01 | 1 | 0.4300 | 0.430000 | 0.430000 | 0.430000 |
| 433 | 2025-05-01 | 1 | 0.2600 | 0.260000 | 0.260000 | 0.260000 |
| 433 | 2025-06-01 | 1 | 0.2400 | 0.240000 | 0.240000 | 0.240000 |
| 433 | 2025-07-01 | 1 | 0.2600 | 0.260000 | 0.260000 | 0.260000 |
| 433 | 2025-08-01 | 1 | -0.1100 | -0.110000 | -0.110000 | -0.110000 |
| 433 | 2025-09-01 | 1 | 0.4800 | 0.480000 | 0.480000 | 0.480000 |
| 433 | 2025-10-01 | 1 | 0.0900 | 0.090000 | 0.090000 | 0.090000 |
| 433 | 2025-11-01 | 1 | 0.1800 | 0.180000 | 0.180000 | 0.180000 |
| 433 | 2025-12-01 | 1 | 0.3300 | 0.330000 | 0.330000 | 0.330000 |

### Comentários das tabelas Gold

| tabela | comentario |
|---|---|
| indicadores_mensal | Gold: indicadores do SGS por série e mês. Grão: série x mês. |
| resumo_anual | Gold: resumo de cada indicador do SGS no ano. Grão: série x ano. |
