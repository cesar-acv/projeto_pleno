# Lakehouse de indicadores econômicos (SGS / Banco Central) no Databricks

Projeto final da fase Pleno (Empregadados · Lakehouse Sísmico). Leva séries do **SGS do Banco Central**
da API até a camada Gold no **Databricks Free Edition**, com arquitetura medalhão, MERGE idempotente,
data quality e um Job descrito no `databricks.yml` (Databricks Asset Bundles).

## A API e a pergunta

- **API:** SGS (Sistema Gerenciador de Séries Temporais) do Banco Central, sem chave.
  `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados?formato=json&dataInicial=dd/MM/yyyy&dataFinal=dd/MM/yyyy`
- **Séries usadas (a "fatia" da Bronze):**

  | Código | Série | Unidade | Frequência |
  |---|---|---|---|
  | `1` | Dólar comercial (venda) | R$ por US$ | dias úteis |
  | `432` | Meta Selic | % ao ano | diária |
  | `433` | IPCA, variação mensal | % ao mês | mensal |

- **Pergunta de negócio:** *em 2025, como o dólar, a Selic e a inflação (IPCA) se moveram mês a mês, e quanto cada um variou no ano?*

## Desenho das camadas

```
API SGS ──► landing (volume)                 ──► Bronze                      ──► Silver                    ──► Gold
            /Volumes/sgs_bcb/bronze/landing/     sgs_bcb.bronze.sgs_{serie}_raw   sgs_bcb.silver.indicadores    sgs_bcb.gold.indicadores_mensal
            serie={codigo}/ano={ano}/*.json      (Auto Loader, dado cru)          (tipada, DQ, MERGE)           sgs_bcb.gold.resumo_anual
```

| Camada | Notebook | O que faz |
|---|---|---|
| landing + Bronze | `notebooks/01_bronze_ingestao.py` | **Um notebook para todas as séries**, parametrizado por `serie`, `ano` e `extrair`. Baixa da API, confere o arquivo contra a resposta e carrega com **Auto Loader** (checkpoint por série). Nada é tipado: `data` e `valor` continuam texto. Colunas de controle: `ingerido_em` e `arquivo_origem`. |
| Silver | `notebooks/02_silver.py` | Tipa, aplica escopo e data quality, junta as três séries numa tabela só com schema explícito e `COMMENT` em todas as colunas, e grava por **MERGE**. |
| Gold | `notebooks/03_gold.sql` | Duas tabelas em SQL, cada uma respondendo uma parte da pergunta, com `CREATE OR REPLACE`, comentários e **conferência da soma contra a Silver** (`assert_true`). |

Catálogo `sgs_bcb` no Unity Catalog, com os schemas `bronze`, `silver` e `gold` e os volumes `landing` e `checkpoints`.
Cada notebook cria o que usa (`IF NOT EXISTS`) antes de começar.

## Decisões

- **Grão da Silver:** uma linha por série e por data.
- **Chave do MERGE:** `codigo_serie` + `data`.
- **Versão:** o SGS **não tem campo de última atualização**. A versão adotada é `ingerido_em`, o momento em que a linha entrou na Bronze.
  O MERGE só atualiza quando chega uma extração **mais nova e com valor diferente**.
  Sem dado novo, rodar de novo mexe em **0 linhas**.
- **Escopo:** cada pedido à API é de 01/01 a 31/12 de um ano. Entram na Silver só as datas do mesmo ano da pasta `ano=` de onde o arquivo veio.
  Em 2025: **0 linhas** fora do escopo.
- **Extrações repetidas:** cada execução com `extrair=sim` grava um arquivo novo, com o horário no nome, em vez de sobrescrever,
  porque o Auto Loader não relê arquivo já processado. A Bronze guarda todas as extrações, como dado cru.
  A Silver fica só com a mais nova de cada chave (regra 2).
- **Tipos:** `data` vem como texto `dd/MM/yyyy` e vira `DATE`. `valor` vem como texto e vira `DECIMAL(18,6)`.
  As conversões usam `try_`: o que não converte vira nulo e é contado pela regra 1, em vez de derrubar o notebook.

## Data quality (Silver)

As regras saíram de olhar o dado de 2025 antes de escrevê-las.
Valores observados: dólar de 5,27 a 6,21; Selic de 12,25 a 15,00; IPCA de **−0,11** a 1,31.
**O IPCA negativo é dado bom (deflação)**, por isso a faixa do IPCA começa abaixo de zero.

| # | Regra | Decisão para quem viola | Linhas que violam (2025) |
|---|---|---|---|
| 1 | `data` e `valor` obrigatórios e conversíveis | saem da Silver | 0 |
| 2 | chave (`codigo_serie`, `data`) sem repetição | fica só a versão mais nova (`ingerido_em`) | as repetições das reextrações: 756 (dólar), 1.095 (Selic) e 36 (IPCA), com 4 extrações por série |
| 3 | `data` não pode estar no futuro | **o Job falha** | 0 |
| 4 | `valor` dentro da faixa plausível (dólar 1–20; Selic 0–100; IPCA −5 a 5) | fica com a marca `dq_valor_fora_faixa`, e a Gold não usa | 0 |

O notebook mostra uma tabela com a contagem de cada regra a cada execução.

## Conferências

| Onde | O que confere | Resultado em 2025 |
|---|---|---|
| landing × API | o arquivo gravado tem o mesmo número de registros que a API devolveu | dólar 252 · Selic 365 · IPCA 12 |
| Bronze × landing | o arquivo novo está inteiro na Bronze | ok |
| Silver × Bronze | linhas na Silver = chaves válidas da Bronze | 252 · 365 · 12 |
| Gold × Silver | `SUM(qtd_observacoes)` de cada Gold = linhas válidas da Silver | 629 = 629 |
| Idempotência | o segundo MERGE de cada série mexe em 0 linhas | 1ª carga: 252 / 365 / 12 inseridas → execução seguinte: **0 / 0 / 0** |

## Resultado (Gold, 2025)

| Série | Início do ano | Fim do ano | Variação no ano |
|---|---|---|---|
| Dólar comercial (venda) | R$ 6,2086 | R$ 5,5024 | **−11,37%** |
| Meta Selic | 12,25% a.a. | 15,00% a.a. | **+22,45%** |
| IPCA | 0,16% (jan) | 0,33% (dez) | **4,26% acumulado** |

`sgs_bcb.gold.indicadores_mensal` traz média, mínimo, máximo e valor de fim de mês de cada série (36 linhas = 3 séries × 12 meses).

## O Job

Definido em `databricks.yml` como `pipeline_indicadores`:

```
bronze_dolar ──► silver_dolar ──► silver_selic ──► silver_ipca ──► gold
bronze_selic ─────────────────────┘                │
bronze_ipca ───────────────────────────────────────┘
```

- **Parâmetros do Job:** `ano` (padrão `2025`) e `extrair` (padrão `sim`).
- **Parâmetro da task:** `serie`. As três Bronze usam o mesmo notebook, e as três Silver também.
- As Silver rodam uma de cada vez porque fazem MERGE na mesma tabela.
- Agendamento diário às 08h (America/Sao_Paulo). No target `dev`, o bundle deixa o agendamento pausado.

## Como rodar

Pré-requisitos: uma conta no Databricks Free Edition, o [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) e o Git.

```bash
# 1. clonar
git clone https://github.com/cesar-acv/projeto_pleno.git
cd projeto_pleno

# 2. autenticar o CLI no seu workspace (cria o profile "dev" usado pelo databricks.yml)
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile dev

# 3. validar, publicar e rodar o Job
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev pipeline_indicadores
```

Para outro ano, rode com `--params ano=2026`. Para recarregar sem chamar a API, use `--params extrair=nao`.

## Estrutura

```
databricks.yml               # bundle + Job (tasks, parâmetros, dependências)
notebooks/
  01_bronze_ingestao.py      # API -> landing -> Bronze (parametrizado por série)
  02_silver.py               # Bronze -> Silver (contrato, DQ, MERGE)
  03_gold.sql                # Silver -> Gold (KPIs em SQL + conferências)
```

A API não usa chave. Não há segredo em nenhum arquivo do repositório, e `.databricks/` (estado local do CLI) está no `.gitignore`.
