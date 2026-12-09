# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingestão Landing & Camada Bronze — OpenFDA Enforcement API
# MAGIC
# MAGIC Este notebook implementa um pipeline **parametrizado, defensivo, imutável e idempotente** que leva os dados de recalls sanitários da **OpenFDA Enforcement API** até a camada **Bronze** em formato **Delta Lake**.
# MAGIC
# MAGIC ### Arquitetura e Garantias desta Camada
# MAGIC 1. **Nenhuma escolha manual de caminho ou tabela:** o parâmetro `categoria` (`food`, `drug` ou `device`) deriva automaticamente o endpoint da API, o diretório da Landing, o diretório exclusivo de checkpoint e a tabela Delta de destino.
# MAGIC 2. **Extração defensiva contra carga parcial:** antes de salvar cada mês na Landing (byte a byte), validamos `meta.results.total <= 1000` e `len(results) == meta.results.total`. Se houver qualquer divergência, o arquivo não é gravado e o Job falha explicitamente.
# MAGIC 3. **Snapshots mensais imutáveis em pastas Hive (`ano=YYYY/mes=MM/coleta=YYYY-MM-DD_<hash12>.json`):**
# MAGIC    - Se o conteúdo retornado pela API **não mudou** (mesmo hash canônico SHA-256), nenhum arquivo duplicado é gravado.
# MAGIC    - Se a FDA **revisar qualquer registro** de um mês já carregado, o hash muda e um **novo snapshot imutável** é gravado — garantindo que o **Auto Loader** ingira a revisão automaticamente na Bronze sem sobrescrever o histórico anterior.
# MAGIC 4. **Auto Loader com memória (`cloudFiles` + `availableNow=True`):** processa apenas snapshots novos, grava colunas de auditoria (`_categoria`, `_coleta_em`, `_hash_snapshot`, `_ingerido_em`, `_arquivo_origem`) e garante **0 linhas novas** na segunda execução sem novidades.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Importações e Parâmetros (`dbutils.widgets`)

# COMMAND ----------

import os
import sys
import time
from datetime import date

import requests
from pyspark.sql import functions as F

# Garante acesso ao módulo compartilhado `src/openfda_utils.py` no bundle/repositório
RAIZ_PROJETO = os.path.abspath("..")
if RAIZ_PROJETO not in sys.path:
    sys.path.insert(0, RAIZ_PROJETO)

from src.openfda_utils import (  # noqa: E402
    CATEGORIAS_OPENFDA,
    LIMITE_MAXIMO_OPENFDA,
    calcular_hash_payload,
    caminho_snapshot_landing,
    derivar_configuracao_categoria,
    montar_filtro_report_date,
    pasta_mensal_landing,
    snapshot_ja_existe,
    validar_ano,
    validar_catalogo,
    validar_categoria,
    validar_payload_openfda,
    validar_sim_nao,
)

dbutils.widgets.dropdown("categoria", "food", sorted(CATEGORIAS_OPENFDA), "Categoria FDA")
dbutils.widgets.text("ano", "2025", "Ano de Extração")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"], "Chamar API OpenFDA?")
dbutils.widgets.text("catalogo", "regulacao_fda", "Catálogo Unity Catalog")

CATEGORIA = validar_categoria(dbutils.widgets.get("categoria"))
ANO = validar_ano(dbutils.widgets.get("ano"))
EXTRAIR = validar_sim_nao(dbutils.widgets.get("extrair"), "extrair")
CATALOGO = validar_catalogo(dbutils.widgets.get("catalogo"))

CFG = derivar_configuracao_categoria(CATALOGO, CATEGORIA)
ENDPOINT = CFG["endpoint"]
LANDING_DIR = CFG["landing_dir"]
CHECKPOINT_DIR = CFG["checkpoint_dir"]
TABELA_BRONZE = CFG["tabela_bronze"]

print(f"Parâmetros validados -> categoria={CATEGORIA} | ano={ANO} | extrair={EXTRAIR} | catalogo={CATALOGO}")
print(f"  Endpoint   : {ENDPOINT}")
print(f"  Landing    : {LANDING_DIR}")
print(f"  Checkpoint : {CHECKPOINT_DIR}")
print(f"  Tabela     : {TABELA_BRONZE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Garantir Estrutura no Unity Catalog (Idempotente)

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.bronze")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.checkpoints")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Extração Defensiva para Snapshots Mensais Imutáveis na Landing
# MAGIC
# MAGIC - **Backoff exponencial (`1s, 2s, 4s, 8s, 16s`)** aplicado **somente** para `HTTP 429` e `5xx`.
# MAGIC - **Trava anti-carga parcial:** nenhum snapshot é gravado se `len(results) != meta.results.total` ou se `total > 1000`.
# MAGIC - **Imutabilidade por hash:** se a pasta `ano=YYYY/mes=MM/` já possui um arquivo com o mesmo hash canônico SHA-256, o mês é pulado sem reescrita. Se a FDA revisar qualquer item do mês, um novo arquivo `coleta=YYYY-MM-DD_<novo_hash>.json` é criado para ingestão incremental pelo Auto Loader.

# COMMAND ----------


def chamar_api_openfda(url: str, params: dict, tentativas: int = 5) -> requests.Response | None:
    """Executa requisição GET com backoff exponencial em 429/5xx e tratamento explícito de 404 NOT_FOUND."""
    headers = {"User-Agent": "sanitalake-openfda/1.1"}
    ultimo_erro = None

    for tentativa in range(tentativas):
        try:
            resp = requests.get(url, params=params, headers=headers, timeout=60)
        except requests.RequestException as exc:
            ultimo_erro = exc
            if tentativa < tentativas - 1:
                time.sleep(2**tentativa)
                continue
            raise

        if resp.status_code == 404:
            try:
                codigo_erro = resp.json().get("error", {}).get("code")
            except ValueError:
                codigo_erro = None
            if codigo_erro == "NOT_FOUND":
                return None

        if resp.status_code == 429 or resp.status_code >= 500:
            if tentativa < tentativas - 1:
                time.sleep(2**tentativa)
                continue
            resp.raise_for_status()

        resp.raise_for_status()
        return resp

    if ultimo_erro is not None:
        raise ultimo_erro
    raise RuntimeError("Falha inesperada ao chamar a OpenFDA API.")


def extrair_ano_para_landing(ano: int) -> list[tuple[int, int, int, int, str, str]]:
    """Extrai os 12 meses do ano-base como snapshots imutáveis na Landing com conferência pré-gravação."""
    data_coleta = date.today()
    resumo_meses: list[tuple[int, int, int, int, str, str]] = []
    falhas: list[tuple[str, str]] = []

    print(f"Iniciando extração de '{CATEGORIA}' ({CFG['rotulo_pt']}) para {ano} (coleta={data_coleta})...")
    print(f"{'Mês':<10} {'Total API':>10} {'Recebidos':>10} {'Hash':<14} Status")
    print("-" * 74)

    for mes in range(1, 13):
        filtro = montar_filtro_report_date(ano, mes)
        params = {"search": filtro, "limit": LIMITE_MAXIMO_OPENFDA}
        rotulo_mes = f"{ano}-{mes:02d}"

        try:
            resp = chamar_api_openfda(ENDPOINT, params)
            if resp is None:
                resumo_meses.append((ano, mes, 0, 0, "—", "SEM_REGISTROS"))
                print(f"{rotulo_mes:<10} {0:>10} {0:>10} {'—':<14} (sem registros publicados)")
                continue

            payload = resp.json()
            total_api, recebidos = validar_payload_openfda(payload, LIMITE_MAXIMO_OPENFDA)
            hash_payload = calcular_hash_payload(payload)

            pasta_mes = pasta_mensal_landing(LANDING_DIR, ano, mes)
            os.makedirs(pasta_mes, exist_ok=True)
            arquivos_existentes = os.listdir(pasta_mes)

            if snapshot_ja_existe(arquivos_existentes, hash_payload):
                resumo_meses.append((ano, mes, total_api, recebidos, hash_payload, "INALTERADO"))
                print(f"{rotulo_mes:<10} {total_api:>10} {recebidos:>10} {hash_payload:<14} ✓ snapshot idêntico já existe")
            else:
                caminho_destino = caminho_snapshot_landing(
                    LANDING_DIR, ano, mes, hash_payload, data_coleta=data_coleta
                )
                with open(caminho_destino, "wb") as arquivo:
                    arquivo.write(resp.content)

                resumo_meses.append((ano, mes, total_api, recebidos, hash_payload, "NOVO_SNAPSHOT"))
                print(f"{rotulo_mes:<10} {total_api:>10} {recebidos:>10} {hash_payload:<14} ✓ novo snapshot gravado")

        except Exception as erro:
            falhas.append((rotulo_mes, str(erro)))
            resumo_meses.append((ano, mes, -1, -1, "ERRO", f"ERRO: {erro}"))
            print(f"{rotulo_mes:<10} {'ERRO':>10} {'ERRO':>10} {'ERRO':<14} ✗ {erro}")

        time.sleep(0.5)

    total_conferido = sum(item[3] for item in resumo_meses if item[3] >= 0)
    novos = sum(1 for item in resumo_meses if item[5] == "NOVO_SNAPSHOT")
    print("-" * 74)
    print(
        f"Total conferido ({CATEGORIA}/{ano}): {total_conferido:,} registros | "
        f"novos snapshots gravados: {novos}".replace(",", ".")
    )

    if falhas:
        raise RuntimeError(f"{len(falhas)} mês(es) falharam na extração de '{CATEGORIA}': {falhas}")

    return resumo_meses


if EXTRAIR:
    resumo_extracao = extrair_ano_para_landing(ANO)
    df_conferencia_landing = spark.createDataFrame(
        resumo_extracao,
        schema=[
            "ano",
            "mes",
            "total_informado_api",
            "total_gravado_landing",
            "hash_snapshot",
            "status_extracao",
        ],
    )
    display(df_conferencia_landing)
else:
    print(f"Extração desativada (extrair=nao). Reutilizando snapshots já existentes em {LANDING_DIR}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Carga Incremental na Camada Bronze com Auto Loader (`cloudFiles`)
# MAGIC
# MAGIC - **`cloudFiles.partitionColumns = "ano,mes"`:** extrai automaticamente as colunas de partição `ano` e `mes` das pastas Hive `ano=YYYY/mes=MM/`.
# MAGIC - **`_coleta_em` e `_hash_snapshot`:** metadados de proveniência extraídos do nome imutável do snapshot para ordenação temporal na Silver.
# MAGIC - **`trigger(availableNow=True)`:** processa apenas snapshots ainda não registrados no checkpoint e encerra.

# COMMAND ----------

linhas_antes = spark.table(TABELA_BRONZE).count() if spark.catalog.tableExists(TABELA_BRONZE) else 0

SCHEMA_HINTS_OPENFDA = (
    "results.element.termination_date STRING, "
    "results.element.more_code_info STRING, "
    "results.element.address_2 STRING, "
    "results.element.center_classification_date STRING, "
    "results.element.postal_code STRING, "
    "results.element.state STRING"
)


def executar_auto_loader() -> None:
    """Executa ingestão incremental dos snapshots imutáveis da Landing para a Bronze Delta."""
    consulta = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints", SCHEMA_HINTS_OPENFDA)
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_DIR}/_schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.partitionColumns", "ano,mes")
        .load(LANDING_DIR)
        .withColumn("_categoria", F.lit(CATEGORIA))
        .withColumn("_ingerido_em", F.current_timestamp())
        .withColumn("_arquivo_origem", F.col("_metadata.file_path"))
        .withColumn(
            "_coleta_em",
            F.coalesce(
                F.to_date(
                    F.regexp_extract(F.col("_metadata.file_path"), r"coleta=([0-9]{4}-[0-9]{2}-[0-9]{2})", 1),
                    "yyyy-MM-dd",
                ),
                F.to_date(F.current_timestamp()),
            ),
        )
        .withColumn(
            "_hash_snapshot",
            F.regexp_extract(F.col("_metadata.file_path"), r"_([0-9a-f]{8,64})\.json$", 1),
        )
        .writeStream.option("checkpointLocation", CHECKPOINT_DIR)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(TABELA_BRONZE)
    )
    consulta.awaitTermination()


try:
    executar_auto_loader()
except Exception as exc:
    if "UNKNOWN_FIELD_EXCEPTION" in str(exc) or "UnknownFieldException" in str(exc):
        print("Novo campo detectado pela evolução de schema do Auto Loader. Reexecutando lote...")
        executar_auto_loader()
    else:
        raise

spark.sql(
    f"COMMENT ON TABLE {TABELA_BRONZE} IS "
    f"'Camada Bronze ({CFG['rotulo_pt']}): snapshots mensais imutáveis da OpenFDA Enforcement API "
    f"ingeridos via Auto Loader com metadados de proveniência (_categoria, _coleta_em, _hash_snapshot, _ingerido_em, _arquivo_origem).'"
)

metricas_bronze = (
    spark.table(TABELA_BRONZE)
    .agg(
        F.count("*").alias("snapshots_totais"),
        F.sum(F.size("results")).alias("recalls_em_todos_snapshots"),
    )
    .first()
)

linhas_novas = metricas_bronze.snapshots_totais - linhas_antes
print(f"Tabela Bronze: {TABELA_BRONZE}")
print(f"  Snapshots novos nesta execução : {linhas_novas}")
print(f"  Total de snapshots acumulados  : {metricas_bronze.snapshots_totais}")
print(f"  Total de itens em results      : {metricas_bronze.recalls_em_todos_snapshots:,}".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Conferência Quantitativa (API vs. Bronze) por Snapshot e Visão Mais Recente

# COMMAND ----------

df_conferencia_bronze = spark.sql(
    f"""
    SELECT
        _categoria                          AS categoria,
        CAST(ano AS INT)                    AS ano,
        CAST(mes AS INT)                    AS mes,
        _coleta_em                          AS coleta_em,
        _hash_snapshot                      AS hash_snapshot,
        meta.results.total                  AS total_informado_api,
        size(results)                       AS total_carregado_bronze,
        meta.results.total = size(results)  AS conferencia_ok,
        meta.last_updated                   AS data_atualizacao_api,
        _arquivo_origem                     AS arquivo_origem
    FROM {TABELA_BRONZE}
    ORDER BY ano, mes, _coleta_em DESC, _ingerido_em DESC
    """
)
display(df_conferencia_bronze)

divergencias = df_conferencia_bronze.filter("NOT conferencia_ok").count()
if divergencias > 0:
    raise ValueError(
        f"Falha de reconciliação na Bronze ({TABELA_BRONZE}): "
        f"{divergencias} snapshot(s) com contagem divergente entre API e Bronze."
    )

print(f"✓ Reconciliação API -> Bronze 100% aprovada para '{CATEGORIA}' (0 divergências).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Histórico Delta (`DESCRIBE HISTORY`)

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT version, timestamp, operation, operationMetrics
        FROM (DESCRIBE HISTORY {TABELA_BRONZE})
        ORDER BY version DESC
        LIMIT 10
        """
    )
)
