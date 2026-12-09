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
| landing + Bronze | `notebooks/01_bronze_ingestao.py` | **Um notebook para todas as séries**, parametrizado por `serie`, `ano` e `extrair`. Baixa da API, confere a **completude pelo calendário** da série, grava na landing **só se a resposta mudou** e carrega com **Auto Loader** (checkpoint por série). Nada é tipado: `data` e `valor` continuam texto. Colunas de controle: `ingerido_em` e `arquivo_origem`. |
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
- **Por que pedir o ano inteiro a cada execução:** o SGS pode revisar valores antigos, e o volume é pequeno (centenas de linhas por série).
  Para a Bronze não crescer à toa, a resposta é comparada com o último arquivo do mesmo ano:
  - se for igual, nada é gravado e a Bronze recebe 0 linhas;
  - se for diferente (dia novo publicado ou valor revisado), grava um arquivo novo com o horário no nome.

  Arquivo antigo nunca é sobrescrito, porque o Auto Loader não relê arquivo já processado.
  A Silver fica só com a extração mais nova de cada chave (regra 2).
- **Linhagem quando nada mudou:** a condição do MERGE exige versão mais nova **e** valor diferente.
  Quando chega uma reextração com o mesmo valor, a linha da Silver não é tocada e `arquivo_origem` continua apontando
  para o arquivo que trouxe aquele valor pela primeira vez. A decisão foi de propósito: a Silver só muda quando o dado muda.
- **Tipos:** `data` vem como texto `dd/MM/yyyy` e vira `DATE`. `valor` vem como texto e vira `DECIMAL(18,6)`.
  As conversões usam `try_`: o que não converte vira nulo e é contado pela regra 1, em vez de derrubar o notebook.

## Data quality (Silver)

As regras saíram de olhar o dado de 2025 antes de escrevê-las.
Valores observados: dólar de 5,27 a 6,21; Selic de 12,25 a 15,00; IPCA de **−0,11** a 1,31.
**O IPCA negativo é dado bom (deflação)**, por isso a faixa do IPCA começa abaixo de zero.

Os números abaixo e os das próximas seções são **de 09/12/2026**, dados de 2025. Eles mudam conforme o Job roda.

| # | Regra | Decisão para quem viola | Linhas que violam (2025) |
|---|---|---|---|
| 1 | `data` e `valor` obrigatórios e conversíveis | saem da Silver | 0 |
| 2 | chave (`codigo_serie`, `data`) sem repetição | fica só a versão mais nova (`ingerido_em`) | 756 (dólar), 1.095 (Selic) e 36 (IPCA): a Bronze tem 4 extrações iguais de cada série, de execuções feitas antes da regra "só grava se a resposta mudou" |
| 3 | `data` não pode estar no futuro | **o Job falha** | 0 |
| 4 | `valor` dentro da faixa plausível (dólar 1–20; Selic 0–100; IPCA −5 a 5) | fica com a marca `dq_valor_fora_faixa`, e a Gold não usa | 0 |

O notebook mostra uma tabela com a contagem de cada regra a cada execução.

## Conferências

| Onde | O que confere | Resultado em 2025 |
|---|---|---|
| landing × API: completude | pelo calendário da série. Selic: nenhum dia faltando. IPCA: 12 meses, sempre no dia 1. Dólar: nenhuma data em fim de semana e nenhum buraco maior que 5 dias. Ano fechado: de janeiro a dezembro. Se falhar, o Job para. | dólar 252 · Selic 365 · IPCA 12 → ok |
| landing × API: contagem | o arquivo gravado tem o mesmo número de registros que a API devolveu | ok |
| Bronze × landing | o arquivo novo está inteiro na Bronze | ok |
| Sem mudança na API | uma resposta igual à última não gera arquivo, e a Bronze recebe 0 linhas | 2 execuções seguidas: Bronze parada em 4 arquivos por série |
| Silver × Bronze | linhas na Silver = chaves válidas da Bronze | 252 · 365 · 12 |
| Gold × Silver | `SUM(qtd_observacoes)` de cada Gold = linhas válidas da Silver | 629 = 629 |
| Idempotência | o segundo MERGE de cada série mexe em 0 linhas | 1ª carga: 252 / 365 / 12 inseridas → as 3 execuções seguintes: **0 / 0 / 0** |

**Limitação conhecida:** no dólar (dias úteis), sem um calendário de feriados, um único dia útil faltando não é detectado,
porque parece um feriado. A conferência pega buracos grandes e datas impossíveis.

## Resultado (Gold, 2025)

| Série | Início do ano | Fim do ano | Variação no ano |
|---|---|---|---|
| Dólar comercial (venda) | R$ 6,2086 | R$ 5,5024 | **−11,37%** |
| Meta Selic | 12,25% a.a. | 15,00% a.a. | **+2,75 p.p.** (taxa: a variação vai em pontos percentuais) |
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

## Evidências e mapa dos requisitos

As saídas reais do workspace estão em [`docs/VALIDACAO.md`](docs/VALIDACAO.md). O arquivo é gerado por
`scripts/gerar_validacao.py`, que só lê o Databricks (Jobs API e SQL warehouse). Os prints da interface ficam em `docs/images/`.

| # | Requisito | Onde está | Evidência |
|---|---|---|---|
| 1 | Catálogo com bronze, silver, gold e volume landing | `01_bronze_ingestao.py`, seção 1 | VALIDACAO §2: tabelas e volumes |
| 2 | Landing em pastas, conferida contra a API | `01_bronze_ingestao.py`, seção 2 (completude + contagem) | VALIDACAO §2: linhas por arquivo |
| 3 | Bronze parametrizada; landing e tabela saem do parâmetro | `01_bronze_ingestao.py` (widget `serie`) + 3 tasks no `databricks.yml` | VALIDACAO §1: parâmetro de cada task |
| 4 | Silver com contrato e MERGE com versão; o 2º MERGE mexe em 0 linhas | `02_silver.py`, seções 1 e 4 | VALIDACAO §3 (schema e comentários) e §4 (`DESCRIBE HISTORY`) + `images/silver_describe_history.png` |
| 5 | Data quality com contagem e decisão | `02_silver.py`, seção 3 | VALIDACAO §3: contagem por regra |
| 6 | Gold com CREATE OR REPLACE, COMMENT e soma contra a Silver | `03_gold.sql` | VALIDACAO §5: 629 = 629 |
| 7 | Repositório pelo Git folder, commits ao longo do trabalho | Git folder `projeto_pleno` no workspace, branch `main` | histórico de commits e PR #1 |
| 8 | Job no bundle, com parâmetros, depends_on, deploy e run verde | `databricks.yml` | VALIDACAO §1: as 7 tasks com SUCCESS + `images/job_run.png` |
| 9 | README com API, pergunta, camadas e decisões | este arquivo | — |
| 10 | Nenhuma chave no repositório | a API não usa chave; `.databricks/` no `.gitignore` | — |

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
scripts/
  gerar_validacao.py         # gera docs/VALIDACAO.md lendo o workspace (só leitura)
docs/
  VALIDACAO.md               # evidências reais: run do Job, MERGE, DQ, Gold
  images/                    # prints da interface (run do Job e DESCRIBE HISTORY)
```

A API não usa chave. Não há segredo em nenhum arquivo do repositório, e `.databricks/` (estado local do CLI) está no `.gitignore`.
