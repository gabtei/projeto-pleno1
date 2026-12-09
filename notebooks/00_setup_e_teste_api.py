# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup do Unity Catalog e Diagnóstico da OpenFDA API
# MAGIC
# MAGIC Este notebook prepara toda a infraestrutura lógica do Lakehouse no **Unity Catalog** e executa um teste rápido de conectividade contra os três endpoints oficiais da **OpenFDA Enforcement API** (`food`, `drug` e `device`), **sem necessidade de chave de API**.
# MAGIC
# MAGIC ### O que este notebook faz
# MAGIC 1. Lê e valida o parâmetro `catalogo` via `dbutils.widgets` (padrão: `regulacao_fda`).
# MAGIC 2. Cria de forma idempotente (`IF NOT EXISTS`) o catálogo, os schemas `bronze`, `silver` e `gold`, e os volumes governados `landing` e `checkpoints`.
# MAGIC 3. Executa uma chamada leve (`limit=1`) para cada categoria em 2025 confirmando `HTTP 200` e exibindo a volumetria total informada pela API.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parâmetros e Validação de Segurança

# COMMAND ----------

import re
import requests

dbutils.widgets.text("catalogo", "regulacao_fda", "Catálogo Unity Catalog")
CATALOGO = dbutils.widgets.get("catalogo").strip()

if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$", CATALOGO):
    raise ValueError(f"Nome de catálogo inválido: '{CATALOGO}'.")

print(f"Catálogo selecionado: {CATALOGO}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Provisionamento Idempotente no Unity Catalog
# MAGIC
# MAGIC > **Nota sobre o Databricks Free Edition:** caso sua conta tenha restrição de permissão para `CREATE CATALOG`, basta informar `catalogo = workspace` no widget acima; todos os schemas e volumes serão criados automaticamente dentro de `workspace`.

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.bronze COMMENT 'Camada Bronze: dados brutos OpenFDA em Delta e volumes governados'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver COMMENT 'Camada Silver: dados tipados, validados (Data Quality) e deduplicados'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.gold COMMENT 'Camada Gold: tabelas analíticas de negócio prontas para BI e relatórios'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.landing COMMENT 'Arquivos JSON originais recebidos da OpenFDA API (byte a byte)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.checkpoints COMMENT 'Checkpoints e schemas do Auto Loader isolados por categoria'")

display(spark.sql(f"SHOW VOLUMES IN {CATALOGO}.bronze"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Teste de Conectividade com a OpenFDA Enforcement API

# COMMAND ----------

CATEGORIAS = {
    "food": "https://api.fda.gov/food/enforcement.json",
    "drug": "https://api.fda.gov/drug/enforcement.json",
    "device": "https://api.fda.gov/device/enforcement.json",
}

resultados_teste = []
for categoria, url in CATEGORIAS.items():
    resposta = requests.get(
        url,
        params={
            "search": "report_date:[20250101 TO 20251231]",
            "limit": 1,
        },
        headers={"User-Agent": "lakehouse-regulatorio-openfda/1.0"},
        timeout=30,
    )
    resposta.raise_for_status()
    corpo = resposta.json()
    total_2025 = corpo["meta"]["results"]["total"]
    ultima_atualizacao = corpo["meta"]["last_updated"]
    resultados_teste.append(
        (categoria, resposta.status_code, total_2025, ultima_atualizacao)
    )
    print(f"✓ {categoria:<6} | HTTP {resposta.status_code} | total 2025 = {total_2025:>5} | last_updated = {ultima_atualizacao}")

df_diagnostico = spark.createDataFrame(
    resultados_teste,
    schema=["categoria", "status_http", "total_recalls_2025", "ultima_atualizacao_api"],
)
display(df_diagnostico)
