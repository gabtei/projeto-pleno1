# 🛡️ SanitaLake OpenFDA — Inteligência Regulatória de Recalls

> *"Transformando dados públicos de vigilância sanitária em inteligência confiável, auditável e pronta para decisões de risco e compliance."*

[![Databricks Serverless](https://img.shields.io/badge/Databricks-Serverless%20%7C%20DABs-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-Governan%C3%A7a-0F766E?style=for-the-badge)](https://docs.databricks.com/data-governance/unity-catalog/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-ACID%20%2B%20CDF-00ADD8?style=for-the-badge)](https://delta.io/)
[![OpenFDA API](https://img.shields.io/badge/Fonte-OpenFDA%20API%20(Sem%20Chave)-1D4ED8?style=for-the-badge)](https://open.fda.gov/)
[![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![CI](https://github.com/gabtei/projeto-pleno1/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/gabtei/projeto-pleno1/actions/workflows/ci.yml)

---

## 🔎 Visão Geral do Projeto

O **SanitaLake OpenFDA** é um **Data Lakehouse ponta a ponta (Landing → Bronze → Silver → Gold)** desenvolvido no **Databricks Free Edition (100% Serverless)** para coletar, auditar, qualificar e disponibilizar os dados oficiais de recalls sanitários da **OpenFDA Enforcement API**.

O projeto foi construído sob padrões reais de Engenharia de Dados Pleno:
- 🏛️ **Governança centralizada** no **Unity Catalog** (`regulacao_fda`) com schemas dedicados por camada e volumes governados (`landing` e `checkpoints`).
- 🔁 **Idempotência verificável** em todo o ciclo de vida: reprocessar o pipeline gera **0 linhas novas na Bronze** (via Auto Loader) e **0 linhas afetadas no 2º `MERGE` da Silver**.
- 🧮 **Reconciliação quantitativa 100% exata** em todas as etapas (`API = Landing = Bronze = Silver = Gold = 5.290 recalls`).
- 🧪 **Data Quality orientado por evidências reais** (5 regras com contagem explícita de violações e decisões documentadas por escrito).
- ⚙️ **Orquestração como código** via **Databricks Asset Bundles (`databricks.yml`)**, com CI/CD de qualidade/cibersegurança no GitHub Actions e **5 relatórios HTML interativos em Português/BR** publicados via GitHub Pages.

---

## 🎯 Contexto de Negócio e Fonte de Dados

### 🌐 A API Escolhida: OpenFDA Enforcement API
A **OpenFDA Enforcement API** (`https://api.fda.gov`) é a API pública oficial da *U.S. Food and Drug Administration* (FDA) que publica os relatórios semanais de **recalls sanitários** em três verticais regulatórias:
- 🍎 **Alimentos (`food`)**: `https://api.fda.gov/food/enforcement.json`
- 💊 **Medicamentos (`drug`)**: `https://api.fda.gov/drug/enforcement.json`
- 🩺 **Dispositivos Médicos (`device`)**: `https://api.fda.gov/device/enforcement.json`

**Por que esta API é excelente para Engenharia de Dados?**
- 🔓 **100% pública e sem autenticação (zero chaves/segredos):** limite de `240 req/min` e `1.000 req/dia` sem chave (este pipeline executa apenas **36 chamadas** para o ano inteiro).
- 📦 **JSON nativo com metadados de reconciliação:** cada resposta informa `meta.results.total`, permitindo validar `len(results) == meta.results.total` **antes** de gravar na Landing (proteção total contra carga parcial).
- 🔪 **Fatiamento natural em 2 dimensões + Snapshots Imutáveis:** por **categoria** (`food`, `drug`, `device`) e por **mês** (`ano=2025/mes=01..12/coleta=YYYY-MM-DD_<hash12>.json`), onde o maior mês tem **395 registros** (39,5% do limite de 1.000 por chamada).
- 🆔 **Chave estável, proveniência e detecção de revisões:** cada snapshot carrega hash canônico SHA-256 e data de coleta (`coleta_em`), e cada item na Silver possui `hash_conteudo` — garantindo que revisões publicadas pela FDA em meses já carregados cheguem até a Silver e a Gold mesmo mantendo a mesma data de cabeçalho.

### 💼 Perguntas de Negócio Respondidas (Persona: Risco Sanitário, Qualidade & Compliance)
1. **Panorama e Sazonalidade:** *Qual é o volume mensal de recalls por categoria regulatória em 2025, qual a proporção de recalls críticos (`Class I`) e como se distribui o status publicado pela FDA?*
2. **Severidade, Iniciativa e Intervalos de Tempo:** *Como os recalls se distribuem por classificação de risco (`Class I`, `Class II`, `Class III`), qual a participação de ações voluntárias versus mandatárias pela FDA e quantos dias decorrem entre o início do recall e a emissão do relatório oficial / data de encerramento?*
3. **Localização da Empresa Responsável e Exposição Corporativa:** *Quais estados-sede nos EUA, países estrangeiros e empresas responsáveis (`recalling_firm`) concentram mais recalls totais e críticos (`Class I`)?*

---

## 📊 Relatórios Interativos de Negócio (`reports/`)

Todos os relatórios abaixo foram gerados de forma reprodutível a partir das tabelas **Gold** e **Silver** reais do Unity Catalog (`scripts/gerar_relatorios.py`), com **datas no formato `DD/MM/AAAA`** e **valores no padrão brasileiro (`5.290`, `47,8%`, `180,3 dias`)**.

> 🌐 **Acesso Online Interativo (GitHub Pages):** **[Abrir Portal de Relatórios](https://gabtei.github.io/projeto-pleno1/)** *(publicado automaticamente a partir da pasta `reports/` via `.github/workflows/pages.yml` na branch `main`)*

| # | Relatório | Pergunta Respondida | Acesso Online (Renderizado) | Arquivo Local no Repo |
| :-: | :--- | :--- | :---: | :---: |
| 🏠 | **Portal Executivo (Hub)** | Visão geral de KPIs e navegação entre os 5 relatórios | [Abrir Portal](https://gabtei.github.io/projeto-pleno1/) | [reports/index.html](./reports/index.html) |
| **01** | **Panorama Executivo (2025)** | Volume total, divisão por categoria, severidade `Class I` e status publicado pela FDA | [Abrir Relatório 01](https://gabtei.github.io/projeto-pleno1/01_panorama_executivo_recalls.html) | [reports/01_panorama_executivo_recalls.html](./reports/01_panorama_executivo_recalls.html) |
| **02** | **Evolução Mensal e Sazonalidade** | Cadência mensal (`Jan/2025`–`Dez/2025`) e picos críticos `Class I` | [Abrir Relatório 02](https://gabtei.github.io/projeto-pleno1/02_evolucao_mensal_sazonalidade.html) | [reports/02_evolucao_mensal_sazonalidade.html](./reports/02_evolucao_mensal_sazonalidade.html) |
| **03** | **Matriz de Risco e Intervalos de Relatório** | Distribuição `Class I/II/III`, voluntários vs. mandatários FDA e dias entre início e relatório | [Abrir Relatório 03](https://gabtei.github.io/projeto-pleno1/03_matriz_risco_e_sla_regulatorio.html) | [reports/03_matriz_risco_e_sla_regulatorio.html](./reports/03_matriz_risco_e_sla_regulatorio.html) |
| **04** | **Localização da Empresa e Top Empresas** | Estados-sede (EUA), países internacionais da `recalling_firm` e Top 10 empresas `Class I` | [Abrir Relatório 04](https://gabtei.github.io/projeto-pleno1/04_concentracao_geografica_e_empresas.html) | [reports/04_concentracao_geografica_e_empresas.html](./reports/04_concentracao_geografica_e_empresas.html) |
| **05** | **Qualidade, Reconciliação e Idempotência** | Conferência API → Gold, 5 regras de Data Quality e prova do `2º MERGE = 0` | [Abrir Relatório 05](https://gabtei.github.io/projeto-pleno1/05_qualidade_reconciliacao_lakehouse.html) | [reports/05_qualidade_reconciliacao_lakehouse.html](./reports/05_qualidade_reconciliacao_lakehouse.html) |

---

## 🏗️ Arquitetura Medalhão e Orquestração (DAG)

### 🔷 Fluxo de Dados no Unity Catalog (`regulacao_fda`)

```mermaid
flowchart LR
    API["🌐 OpenFDA Enforcement API\n(food · drug · device)\nJSON público · sem chave"]
    -->|01_bronze_ingestao.py\nValidação meta.results.total + SHA-256| LANDING["📦 Volume Landing\n/Volumes/regulacao_fda/bronze/landing/\nrecalls/<cat>/ano=2025/mes=01..12/\ncoleta=YYYY-MM-DD_<hash>.json"]
    LANDING -->|Auto Loader cloudFiles\navailableNow=True + checkpoint isolado| BRONZE["🥉 Camada Bronze\nbronze.food_raw\nbronze.drug_raw\nbronze.device_raw"]
    BRONZE -->|02_silver_recalls.py\nContrato + DQ + hash_conteudo + MERGE| SILVER["🥈 Camada Silver\nsilver.recalls\nPK: categoria + numero_recall\nChange Data Feed ativo"]
    SILVER -->|03_gold_analitico.sql\n100% SQL + assert_true bloqueante| GOLD["🥇 Camada Gold\ngold.recalls_por_mes\ngold.recalls_por_classificacao_risco\ngold.recalls_por_geografia_e_empresas"]
    GOLD -->|exportar_gold_para_relatorios.py\n+ gerar_relatorios.py| REPORTS["📊 Portal + 5 Relatórios HTML\nreports/index.html\nGitHub Pages"]
```

### ⚙️ DAG do Job Serverless (`pipeline_recalls_fda` no `databricks.yml`)

```mermaid
flowchart TD
    BF["🥉 bronze_food\ncategoria=food"] --> SF["🥈 silver_food\ncategoria=food"]
    BD["🥉 bronze_drug\ncategoria=drug"] --> SD["🥈 silver_drug\ncategoria=drug"]
    BV["🥉 bronze_device\ncategoria=device"] --> SV["🥈 silver_device\ncategoria=device"]
    SF -->|"sequencial: evita ConcurrentAppendException"| SD
    SD -->|"sequencial: evita ConcurrentAppendException"| SV
    SV --> G["🥇 gold_analitico\n3 tabelas Gold + conferência SQL"]
```

- **Por que as 3 Bronze rodam em paralelo?** Cada categoria possui pasta Landing, checkpoint (`checkpoints/recalls/<categoria>`) e tabela Delta (`<categoria>_raw`) 100% isolados — zero risco de conflito ou `LOCATION_OVERLAP`.
- **Por que as 3 Silver rodam em cadeia (`food → drug → device`)?** Todas executam `MERGE INTO` na mesma tabela unificada `regulacao_fda.silver.recalls`. O encadeamento via `depends_on` elimina qualquer chance de `ConcurrentAppendException`.
- **Hierarquia de Parâmetros:** `ano`, `extrair` e `catalogo` ficam no nível do **Job** (`parameters`), enquanto `categoria` fica estritamente no nível da **task** (`base_parameters`), garantindo que parâmetros globais nunca sobrescrevam a fatia de cada task.

---

## 🧠 Decisões de Engenharia Documentadas

| Dimensão | Decisão Técnica | Justificativa Baseada nos Dados |
| :--- | :--- | :--- |
| **Grão da Silver** | **1 linha = 1 item de recall** (`categoria`, `numero_recall`) | Um único `event_id` agrupa múltiplos produtos/lotes (em 2025, **5.290 recalls** pertencem a **1.874 eventos distintos**). Por isso `numero_recall` (`recall_number`) compõe a PK e `id_evento` permanece como atributo analítico. |
| **Chave Primária** | `PRIMARY KEY (categoria, numero_recall)` | Declarada no `CREATE TABLE` para documentação no Unity Catalog e reforçada por deduplicação (`row_number()`) + `MERGE INTO`. |
| **Snapshots Imutáveis e Revisões (`MERGE`)** | Landing `ano=YYYY/mes=MM/coleta=YYYY-MM-DD_<hash12>.json` + `hash_conteudo` e `coleta_em` na Silver | Se o conteúdo não mudou, nenhum arquivo novo é gravado. Se a FDA revisar qualquer item de um mês já carregado (mesmo na mesma data `meta.last_updated`), um novo snapshot imutável entra na Landing → Auto Loader ingere na Bronze → Silver detecta `s.hash_conteudo <> t.hash_conteudo` respeitando a ordem dos snapshots e atualiza apenas os registros alterados. Reprocessamentos antigos nunca sobrescrevem versões mais recentes. |
| **Reconciliação Bloqueante na Gold** | `LEFT JOIN` a partir das 3 categorias esperadas (`food`, `drug`, `device`) + `assert_true(...)` em SQL | Garante que nenhuma categoria ausente seja ocultada por `INNER JOIN` e **interrompe o Job com erro explicativo** caso qualquer tabela Gold divirja da Silver. |
| **Decisão de Escopo** | **Manter 100% dos recalls válidos** na Silver (`Ongoing`, `Completed`, `Terminated`; EUA e Internacional) | Preserva a rastreabilidade completa para análises de risco ativo e cadeia global de suprimentos. Recortes específicos ficam transparentes nas consultas da Gold. |
| **Schema Opcional (`device`)** | `cloudFiles.schemaHints` na Bronze + inspeção dinâmica de struct na Silver | Em meses de `device` sem recalls encerrados, o JSON da OpenFDA omite completamente o campo `termination_date` (24 chaves vs. 25). O tratamento defensivo evita `UnknownFieldException` e `UNRESOLVED_COLUMN`. |
| **Armazenamento vs. Apresentação** | ISO/Nativo nas tabelas Delta (`DATE`, `INT`, `DOUBLE`) · **pt-BR nos relatórios** (`DD/MM/AAAA`, `1.234,5`) | Mantém ordenação, índices e compatibilidade total com SQL/BI nas tabelas, entregando leitura executiva brasileira na camada de apresentação. |
| **Computação** | **100% Serverless (`performance_target: STANDARD`)** | Compatível nativamente com Databricks Free Edition, sem gerenciamento manual de clusters e otimizado para batch analítico. |

---

## ✅ Conferências Reais Ponta a Ponta e Prova de Idempotência

Período analisado: **`01/01/2025` a `31/12/2025`** · Última atualização oficial da FDA: **`02/12/2026`**.

### 1. Reconciliação API → Landing → Bronze → Silver → Gold (100% Igual)

| Categoria | Arquivos Mensais | API (`meta.results.total`) | Bronze (`size(results)`) | Silver (`recalls`) | Eventos Distintos | Gold Mês | Gold Risco | Gold Geo/Empresas | Conferência |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| 🍎 **Alimentos (`food`)** | 12 | 1.617 | 1.617 | 1.617 | 575 | 1.617 | 1.617 | 1.617 | ✅ `true` |
| 💊 **Medicamentos (`drug`)** | 12 | 765 | 765 | 765 | 327 | 765 | 765 | 765 | ✅ `true` |
| 🩺 **Dispositivos (`device`)** | 12 | 2.908 | 2.908 | 2.908 | 972 | 2.908 | 2.908 | 2.908 | ✅ `true` |
| **TOTAL GERAL** | **36** | **5.290** | **5.290** | **5.290** | **1.874** | **5.290** | **5.290** | **5.290** | ✅ **100,0%** |

### 2. Prova de Idempotência (`DESCRIBE HISTORY regulacao_fda.silver.recalls`)

| Versão Delta | Operação | Categoria | Linhas Origem | Inseridas | Atualizadas | Afetadas | Resultado |
| :-: | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| `v0` | `CREATE TABLE` | — | — | — | — | — | Contrato criado com CDF ativo |
| `v1` | `MERGE` (1ª execução) | `food` | 1.617 | **1.617** | 0 | 1.617 | Carga inicial |
| `v2` | `MERGE` (1ª execução) | `drug` | 765 | **765** | 0 | 765 | Carga inicial |
| `v3` | `MERGE` (1ª execução) | `device` | 2.908 | **2.908** | 0 | 2.908 | Carga inicial |
| `v4` | `MERGE` (2ª execução) | `food` | 1.617 | **0** | **0** | **0** | ✅ **Idempotente (0 linhas mexidas)** |
| `v5` | `MERGE` (2ª execução) | `drug` | 765 | **0** | **0** | **0** | ✅ **Idempotente (0 linhas mexidas)** |
| `v6` | `MERGE` (2ª execução) | `device` | 2.908 | **0** | **0** | **0** | ✅ **Idempotente (0 linhas mexidas)** |

> Na camada **Bronze**, a 2ª execução com **`extrair=sim`** (`run_id: 300549887846689`, após a carga inicial `run_id: 585823631221469`) validou o hash canônico SHA-256 dos 36 meses, gravou **0 novos snapshots** na Landing e **0 linhas novas** na Bronze, comprovando idempotência ponta a ponta desde a chamada à API.

### 3. Auditoria das 5 Regras de Data Quality (Baseadas nos Dados Reais)

| Regra | Descrição | Avaliadas | Violações Reais | Conformidade | Ação Formalizada no Notebook |
| :-: | :--- | ---: | ---: | ---: | :--- |
| **DQ-1** | Chave primária `(categoria, numero_recall)` sem nulos e sem duplicatas | 5.290 | **0** | 100,00% | **Bloquear Job** (`raise ValueError`) |
| **DQ-2** | `classificacao_risco` dentro do domínio oficial FDA | 5.290 | **0** | 100,00% | **Bloquear Job** (`raise ValueError`) |
| **DQ-3** | Coerência cronológica (sem datas futuras; `inicio <= relatorio`; `encerramento >= inicio`) | 5.290 | **0** | 100,00% | **Manter + Marcar** (`dq_flag_alerta = true`) |
| **DQ-4** | `origem_iniciativa` (`voluntary_mandated`) preenchida | 5.290 | **1** *(em `device`)* | 99,98% | **Normalizar** (`'Não Informado'`) + **Marcar** |
| **DQ-5** | `estado` preenchido **apenas quando `eh_eua = true`** | 5.290 | **0** | 100,00% | **Manter + Marcar** (`dq_flag_alerta = true`) |

> 🔎 **Por que olhar o dado real antes de criar regras?**
> - **428 registros** (`358 device`, `43 drug`, `27 food`) têm `estado = NULL` porque pertencem a fabricantes **fora dos EUA** (Suécia, Países Baixos, Índia, Reino Unido, Nova Zelândia etc.) — **dado legítimo**, não erro!
> - **685 registros** (`455 device`, `55 drug`, `175 food`) possuem `data_inicio_recall` anterior a `01/01/2025` (recalls iniciados no final de 2024 e reportados pela FDA em 2025) — **dado legítimo**, preservado integralmente.

---

## 💡 Principais Insights de Negócio (2025)

- **Volume, Severidade e Status Publicado pela FDA:** Dispositivos Médicos concentram **55,0%** do volume total (`2.908` recalls) e **100% dos 38 recalls mandatários pela FDA**, com **98,1%** apresentando status publicado pela FDA como `Ongoing`. Já Alimentos respondem por **47,8% de criticidade `Class I`** (`773` recalls), com **91,7%** apresentando status publicado `Terminated`/`Completed` (média de **180,3 dias** entre início e data de encerramento publicada em `Class I`). *(Nota metodológica: conforme documentação da OpenFDA, o campo `status` publicado no Enforcement Report pode permanecer inalterado após a classificação inicial.)*
- **Localização da Empresa Responsável (`recalling_firm`):** **86,5%** dos recalls (`4.578`) pertencem a empresas sediadas nos EUA — lideradas por **CA (`672`)**, **PA (`491`)**, **IL (`438`)** e **NJ (`418`)** — e **13,5%** (`712`) a empresas sediadas fora dos EUA (lideradas por **Suécia: `127`**, **Países Baixos: `96`**, **Índia: `63`** e **Reino Unido: `57`**). *(Nota: país e estado representam a sede da empresa responsável; a abrangência de distribuição dos produtos é preservada na Silver no campo `padrao_distribuicao`.)*
- **Exposição Corporativa Crítica (`Class I`):** em Alimentos, destacam-se *Fresh & Ready Foods LLC* (`89 Class I`, 100,0% status encerrado) e *Harris Teeter* (`85 Class I`, 100,0% status encerrado); em Dispositivos Médicos, *Boston Scientific Corporation* (`48 Class I`, 0,0% status encerrado) e *Olympus Corporation of the Americas* (`27 Class I`, 0,0% status encerrado).

---

## 📁 Estrutura do Repositório

```text
projeto-pleno1/
├── .github/
│   └── workflows/
│       ├── ci.yml                               # CI/CD: ruff lint/format, pytest, YAML check e security scan
│       └── pages.yml                            # Deploy automático de reports/ no GitHub Pages (branch main)
├── notebooks/
│   ├── 00_setup_e_teste_api.py                  # Diagnóstico OpenFDA + criação idempotente no Unity Catalog
│   ├── 01_bronze_ingestao.py                    # Extração validada -> Landing (Hive) -> Bronze Auto Loader
│   ├── 02_silver_recalls.py                     # Contrato Silver, 5 regras DQ reais, dedup e MERGE idempotente
│   └── 03_gold_analitico.sql                    # 100% SQL: 3 tabelas Gold + reconciliação contra Silver
├── reports/                                     # 📊 Portal + 5 relatórios HTML interativos (padrão pt-BR)
│   ├── index.html
│   ├── 01_panorama_executivo_recalls.html
│   ├── 02_evolucao_mensal_sazonalidade.html
│   ├── 03_matriz_risco_e_sla_regulatorio.html
│   ├── 04_concentracao_geografica_e_empresas.html
│   └── 05_qualidade_reconciliacao_lakehouse.html
├── scripts/
│   ├── exportar_gold_para_relatorios.py         # Exporta Gold/Silver do Databricks para JSON (via SQL Statements API)
│   └── gerar_relatorios.py                      # Gerador reprodutível dos relatórios HTML (pt-BR + anti-XSS)
├── src/
│   ├── __init__.py
│   └── openfda_utils.py                         # Validações allowlist/regex, snapshots SHA-256 e formatação pt-BR
├── tests/
│   └── test_openfda_utils.py                    # Suíte pytest (27 testes de segurança, snapshots, extração e pt-BR)
├── databricks.yml                               # Databricks Asset Bundle (Job serverless com 7 tasks)
├── pyproject.toml                               # Configuração de pytest e ruff
├── .gitignore                                   # Bloqueia local/, .databricks/, .env*, chaves e caches
└── README.md                                    # Esta documentação
```

---

## 🚀 Passo a Passo: Como Clonar e Executar do Zero

Qualquer pessoa consegue reproduzir este projeto em poucos minutos em sua própria conta do **Databricks Free Edition** (sem cartão de crédito e sem chaves de API):

### 1. Pré-requisitos
- [Git](https://git-scm.com/)
- [Databricks CLI (`>= v1.0.0`)](https://docs.databricks.com/dev-tools/cli/install.html):
  ```powershell
  # Windows (PowerShell)
  winget install Databricks.DatabricksCLI
  # macOS
  brew tap databricks/tap && brew install databricks
  ```
- [uv](https://docs.astral.sh/uv/) (opcional, para rodar testes locais e linter)

### 2. Clonar o Repositório
```bash
git clone https://github.com/gabtei/projeto-pleno1.git
cd projeto-pleno1
```

### 3. Autenticar na sua Conta Databricks (Sem Expor URL ou Token no Código)
```bash
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile meu-perfil
databricks current-user me -p meu-perfil
```
> O endereço do seu workspace fica salvo localmente em `~/.databrickscfg` e **nunca** entra no `databricks.yml`.

### 4. Validar e Publicar o Databricks Asset Bundle (DABs)
```bash
# Validar sintaxe, caminhos e schema em modo estrito
databricks bundle validate --strict -t dev -p meu-perfil

# Publicar os notebooks e criar o Job Serverless de 7 tasks
databricks bundle deploy -t dev -p meu-perfil
```
> 💡 Se a sua conta Free Edition tiver permissão restrita para `CREATE CATALOG`, passe `--var catalogo=workspace` no `deploy` e no `run`.

### 5. Executar o Pipeline Completo e Comprovar Idempotência
```bash
# 1ª Execução: extrai os 36 meses da OpenFDA -> Landing -> Bronze -> Silver -> Gold
databricks bundle run pipeline_recalls_fda -t dev -p meu-perfil --params ano=2025,extrair=sim

# 2ª Execução: comprova idempotência (0 linhas novas na Bronze e 0 linhas mexidas no MERGE da Silver)
databricks bundle run pipeline_recalls_fda -t dev -p meu-perfil --params ano=2025,extrair=nao
```

### 6. Regenerar o Portal e os 5 Relatórios HTML a partir da sua Gold
```bash
# 1. Descobrir o ID do seu SQL Warehouse
databricks warehouses list -p meu-perfil

# 2. Exportar as tabelas Gold/Silver para JSON (em local/, ignorado pelo Git)
python scripts/exportar_gold_para_relatorios.py --warehouse-id <WAREHOUSE_ID> --profile meu-perfil --catalogo regulacao_fda --saida local/dados_lakehouse.json

# 3. Gerar o portal reports/index.html e os 5 relatórios HTML interativos em pt-BR
python scripts/gerar_relatorios.py --entrada local/dados_lakehouse.json --saida reports
```

### 7. Rodar Testes Unitários e Linter Localmente
```bash
uv run --with pytest pytest
uv run --with ruff ruff check src tests scripts
uv run --with ruff ruff format --check src tests scripts
```

---

## 🔒 Segurança, Cibersegurança e CI/CD

Este repositório foi projetado e auditado sob práticas rigorosas de segurança:
- ✅ **Zero credenciais ou URLs privadas:** nenhuma chave de API, PAT, token GitHub, e-mail pessoal ou URL de workspace hardcoded no código ou no histórico Git.
- ✅ **Defesa contra SQL Injection e Path Traversal:** validação estrita por *allowlist* (`categoria in ('food', 'drug', 'device')`) e regex (`^[a-zA-Z_][a-zA-Z0-9_]{0,63}$` para `catalogo`) em `src/openfda_utils.py`.
- ✅ **Proteção anti-XSS nos relatórios HTML:** todo conteúdo textual originado da API é sanitizado via `html.escape()` e serialização segura (`</` escapado) antes da renderização.
- ✅ **Isolamento total de arquivos privados (`local/`):** protegido no `.gitignore` e verificado automaticamente a cada commit no CI.
- ✅ **Princípio do menor privilégio no GitHub Actions:** `ci.yml` executa com `permissions: contents: read`; `pages.yml` roda apenas na `main` com permissões estritamente limitadas ao Pages.

---

## 📋 Matriz de Atendimento aos Requisitos Técnicos

| # | Requisito | Status | Evidência no Projeto |
| :-: | :--- | :-: | :--- |
| **1** | Catálogo próprio no Unity Catalog (`bronze`, `silver`, `gold` + volume `landing`) | ✅ | Catálogo `regulacao_fda` + volumes `landing` e `checkpoints` (`00_setup_e_teste_api.py`) |
| **2** | Extração para Landing organizada em pastas e conferida contra a API | ✅ | `ano=2025/mes=01..12.json` byte a byte + validação `len(results) == meta.results.total` |
| **3** | Bronze parametrizada (1 notebook só, caminhos e tabela derivados do widget) | ✅ | `01_bronze_ingestao.py` com `categoria` derivando endpoint, Landing, checkpoint e tabela |
| **4** | Silver com contrato explícito, `COMMENT`, grão, escopo e `2º MERGE = 0 linhas` | ✅ | `02_silver_recalls.py` + `DESCRIBE HISTORY` comprovando 0 linhas nas versões `v4..v6` |
| **5** | Data Quality na Silver (≥ 3 regras baseadas nos dados reais + contagem + ação) | ✅ | 5 regras reais (`DQ-1`..`DQ-5`), 1 violação real (`DQ-4`), 428 internacionais preservados |
| **6** | Gold (≥ 2 tabelas com `CREATE OR REPLACE`, `COMMENT` e soma vs. Silver) | ✅ | `03_gold_analitico.sql` (100% SQL): 3 tabelas Gold reconciliadas 100% (`5.290 = 5.290`) |
| **7** | Repositório público no GitHub com commits progressivos (`develop` → PR `main`) | ✅ | Histórico granular na branch `develop` + Pull Request documentado para `main` |
| **8** | Job no Databricks Asset Bundle (`databricks.yml`), `depends_on`, deploy e run verde | ✅ | `pipeline_recalls_fda` com 7 tasks Serverless (`TERMINATED SUCCESS`) |
| **9** | `README.md` completo com arquitetura, decisões, passo a passo e links dos relatórios | ✅ | Este documento + 5 relatórios HTML interativos em `reports/` |
| **10** | Segurança / Zero exposição de chaves ou segredos no repositório e histórico Git | ✅ | API sem chave + auditoria automática no GitHub Actions (`ci.yml`) |

---

## 🎓 Competências e Conceitos Praticados

- **🌐 Ingestão de APIs REST & Resiliência:** consumo defensivo da OpenFDA Enforcement API com backoff exponencial (`429`/`5xx`), fail-fast em erros `4xx`, trava anti-carga parcial (`meta.results.total`) e armazenamento imutável byte a byte em pastas no padrão Hive (`ano=YYYY/mes=MM.json`).
- **🏛️ Databricks Serverless & Unity Catalog:** provisionamento idempotente de catálogo, schemas (`bronze`, `silver`, `gold`), volumes governados (`landing` e `checkpoints`), `COMMENT` em tabelas/colunas, chave primária declarativa e linhagem automática.
- **🥉🥈🥇 Arquitetura Medalhão & Delta Lake:** ingestão incremental com **Auto Loader (`cloudFiles` + `availableNow=True`)**, isolamento de checkpoints, evolução segura de schema opcional (`schemaHints`), **Change Data Feed (`CDF`)**, `DESCRIBE HISTORY`, `RESTORE TABLE` e `MERGE INTO` idempotente com condição de versão.
- **🧪 Engenharia de Data Quality:** profiling real antes de criar regras, distinção entre anomalia real (`DQ-4`) e dados legítimos ("anti-palpite"), ações formais por regra (bloqueio vs. normalização/marcação) e reconciliação quantitativa ponta a ponta.
- **⚙️ Orquestração & Infraestrutura como Código (DABs):** definição declarativa de Jobs e DAGs em `databricks.yml`, hierarquia de parâmetros (`Job parameters` vs. `base_parameters`), prevenção de `ConcurrentAppendException` via `depends_on` e validação estrita (`bundle validate --strict`).
- **🔒 Engenharia de Software, CI/CD & Cibersegurança:** testes unitários com `pytest`, linting/formatação com `ruff`, proteção contra SQL Injection, Path Traversal e XSS, workflows no GitHub Actions (`ci.yml` e `pages.yml`), branching (`develop` → PR `main`) e entrega visual de relatórios HTML em padrão pt-BR.

---

## 👤 Autor

- **Desenvolvedor:** Gabriel Teixeira
- **Trilha:** Desafio Engenheiro de Dados Pleno (API | Databricks | Medalhão | Unity Catalog | Delta Lake | Bundle | CI/CD)
