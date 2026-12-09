# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingestão Landing & Camada Bronze — OpenFDA Enforcement API
# MAGIC
# MAGIC Este notebook implementa um pipeline **parametrizado, defensivo e idempotente** que leva os dados de recalls sanitários da **OpenFDA Enforcement API** até a camada **Bronze** em formato **Delta Lake**.
# MAGIC
# MAGIC ### Arquitetura e Garantias desta Camada
# MAGIC 1. **Nenhuma escolha manual de caminho ou tabela:** o parâmetro `categoria` (`food`, `drug` ou `device`) deriva automaticamente o endpoint da API, o diretório da Landing, o diretório exclusivo de checkpoint e a tabela Delta de destino.
# MAGIC 2. **Extração defensiva contra carga parcial:** antes de salvar cada mês na Landing (byte a byte), validamos `meta.results.total <= 1000` e `len(results) == meta.results.total`. Se houver qualquer divergência, o arquivo não é gravado e o Job falha explicitamente.
# MAGIC 3. **Pastas no padrão Hive (`ano=YYYY/mes=MM.json`):** caminho determinístico que permite reprocessamento sem duplicação e *partition pruning*.
# MAGIC 4. **Auto Loader com memória (`cloudFiles` + `availableNow=True`):** processa apenas arquivos novos, grava colunas de auditoria (`_ingerido_em`, `_arquivo_origem`, `_categoria`) e garante **0 linhas novas** na segunda execução sem novos arquivos.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Importações e Parâmetros (`dbutils.widgets`)

# COMMAND ----------

import os
import sys
import time

import requests
from pyspark.sql import functions as F

# Garante acesso ao módulo compartilhado `src/openfda_utils.py` no bundle/repositório
RAIZ_PROJETO = os.path.abspath("..")
if RAIZ_PROJETO not in sys.path:
    sys.path.insert(0, RAIZ_PROJETO)

from src.openfda_utils import (  # noqa: E402
    CATEGORIAS_OPENFDA,
    LIMITE_MAXIMO_OPENFDA,
    caminho_arquivo_landing,
    derivar_configuracao_categoria,
    montar_filtro_report_date,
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
# MAGIC ## 2. Extração Defensiva da OpenFDA para a Landing (Byte a Byte)
# MAGIC
# MAGIC - **Backoff exponencial (`1s, 2s, 4s, 8s, 16s`)** aplicado **somente** para `HTTP 429` (limite de taxa) e `5xx` (instabilidade temporária do servidor).
# MAGIC - Erros `4xx` falham imediatamente (exceto `404` com código oficial `NOT_FOUND` da OpenFDA, que indica mês sem recalls publicados).
# MAGIC - **Trava anti-carga parcial:** nenhum arquivo é gravado se `len(results) != meta.results.total` ou se `total > 1000`.

# COMMAND ----------


def chamar_api_openfda(url: str, params: dict, tentativas: int = 5) -> requests.Response | None:
    """Executa requisição GET com backoff exponencial em 429/5xx e tratamento explícito de 404 NOT_FOUND."""
    headers = {"User-Agent": "lakehouse-regulatorio-openfda/1.0"}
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


def extrair_ano_para_landing(ano: int) -> list[tuple[int, int, int, int, str]]:
    """Extrai os 12 meses do ano-base para a Landing com conferência pré-gravação."""
    pasta_ano = f"{LANDING_DIR}/ano={ano}"
    os.makedirs(pasta_ano, exist_ok=True)

    resumo_meses: list[tuple[int, int, int, int, str]] = []
    falhas: list[tuple[str, str]] = []

    print(f"Iniciando extração de '{CATEGORIA}' ({CFG['rotulo_pt']}) para {ano}...")
    print(f"{'Mês':<10} {'Total API':>10} {'Recebidos':>10}  Status")
    print("-" * 52)

    for mes in range(1, 13):
        filtro = montar_filtro_report_date(ano, mes)
        params = {"search": filtro, "limit": LIMITE_MAXIMO_OPENFDA}
        rotulo_mes = f"{ano}-{mes:02d}"

        try:
            resp = chamar_api_openfda(ENDPOINT, params)
            if resp is None:
                resumo_meses.append((ano, mes, 0, 0, "SEM_REGISTROS"))
                print(f"{rotulo_mes:<10} {0:>10} {0:>10}  (sem registros publicados)")
                continue

            payload = resp.json()
            total_api, recebidos = validar_payload_openfda(payload, LIMITE_MAXIMO_OPENFDA)

            caminho_destino = caminho_arquivo_landing(LANDING_DIR, ano, mes)
            with open(caminho_destino, "wb") as arquivo:
                arquivo.write(resp.content)

            resumo_meses.append((ano, mes, total_api, recebidos, "OK"))
            print(f"{rotulo_mes:<10} {total_api:>10} {recebidos:>10}  ✓ conferido e gravado")

        except Exception as erro:
            falhas.append((rotulo_mes, str(erro)))
            resumo_meses.append((ano, mes, -1, -1, f"ERRO: {erro}"))
            print(f"{rotulo_mes:<10} {'ERRO':>10} {'ERRO':>10}  ✗ {erro}")

        time.sleep(0.5)

    total_conferido = sum(item[3] for item in resumo_meses if item[3] >= 0)
    print("-" * 52)
    print(f"Total conferido na Landing ({CATEGORIA}/{ano}): {total_conferido:,} registros".replace(",", "."))

    if falhas:
        raise RuntimeError(f"{len(falhas)} mês(es) falharam na extração de '{CATEGORIA}': {falhas}")

    return resumo_meses


if EXTRAIR:
    resumo_extracao = extrair_ano_para_landing(ANO)
    df_conferencia_landing = spark.createDataFrame(
        resumo_extracao,
        schema=["ano", "mes", "total_informado_api", "total_gravado_landing", "status_extracao"],
    )
    display(df_conferencia_landing)
else:
    print(f"Extração desativada (extrair=nao). Reutilizando arquivos já existentes em {LANDING_DIR}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Carga Incremental na Camada Bronze com Auto Loader (`cloudFiles`)
# MAGIC
# MAGIC - **`multiLine = true`:** cada arquivo mensal da OpenFDA é um único objeto JSON contendo `meta` e o array `results`.
# MAGIC - **`cloudFiles.inferColumnTypes = true`:** preserva arrays e estruturas aninhadas sem achatar tudo como `STRING`.
# MAGIC - **`cloudFiles.schemaHints`:** pré-declara campos opcionais conhecidos da OpenFDA (como `termination_date`, que pode estar ausente em meses de `device` sem recalls encerrados), evitando interrupções desnecessárias de evolução de schema.
# MAGIC - **`trigger(availableNow=True)`:** processa apenas os arquivos novos pendentes no checkpoint e encerra (padrão serverless batch com memória).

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
    """Executa ingestão incremental da Landing para a tabela Delta Bronze."""
    consulta = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints", SCHEMA_HINTS_OPENFDA)
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_DIR}/_schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.partitionColumns", "ano")
        .load(LANDING_DIR)
        .withColumn("_categoria", F.lit(CATEGORIA))
        .withColumn("_ingerido_em", F.current_timestamp())
        .withColumn("_arquivo_origem", F.col("_metadata.file_path"))
        .writeStream.option("checkpointLocation", CHECKPOINT_DIR)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(TABELA_BRONZE)
    )
    consulta.awaitTermination()


# Caso surja um novo campo inesperado na API no futuro, o Auto Loader atualiza _schema
# e a segunda passagem conclui a ingestão automaticamente sem perda de dados.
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
    f"'Camada Bronze ({CFG['rotulo_pt']}): respostas JSON originais da OpenFDA Enforcement API "
    f"ingeridas via Auto Loader com colunas de auditoria (_categoria, _ingerido_em, _arquivo_origem).'"
)

metricas_bronze = (
    spark.table(TABELA_BRONZE)
    .agg(
        F.count("*").alias("arquivos_linhas"),
        F.sum(F.size("results")).alias("total_recalls"),
    )
    .first()
)

linhas_novas = metricas_bronze.arquivos_linhas - linhas_antes
print(f"Tabela Bronze: {TABELA_BRONZE}")
print(f"  Linhas novas nesta execução : {linhas_novas}")
print(f"  Total de linhas (arquivos)  : {metricas_bronze.arquivos_linhas}")
print(f"  Total de recalls em results : {metricas_bronze.total_recalls:,}".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Conferência Quantitativa (API vs. Bronze) e Auditoria do Histórico Delta
# MAGIC
# MAGIC Validamos em SQL se cada arquivo ingerido na Bronze possui exatamente a mesma quantidade de elementos em `results` que o cabeçalho `meta.results.total` informado pela OpenFDA.

# COMMAND ----------

df_conferencia_bronze = spark.sql(
    f"""
    SELECT
        _categoria                                                AS categoria,
        CAST(ano AS INT)                                          AS ano,
        CAST(regexp_extract(_arquivo_origem, 'mes=([0-9]{{2}})', 1) AS INT) AS mes,
        meta.results.total                                        AS total_informado_api,
        size(results)                                             AS total_carregado_bronze,
        meta.results.total = size(results)                        AS conferencia_ok,
        meta.last_updated                                         AS data_atualizacao_api,
        _arquivo_origem                                           AS arquivo_origem
    FROM {TABELA_BRONZE}
    ORDER BY ano, mes
    """
)
display(df_conferencia_bronze)

divergencias = df_conferencia_bronze.filter("NOT conferencia_ok").count()
if divergencias > 0:
    raise ValueError(
        f"Falha de reconciliação na Bronze ({TABELA_BRONZE}): "
        f"{divergencias} arquivo(s) com contagem divergente entre API e Bronze."
    )

print(f"✓ Reconciliação API -> Bronze 100% aprovada para '{CATEGORIA}' (0 divergências).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Histórico Delta (`DESCRIBE HISTORY`)
# MAGIC
# MAGIC Na 2ª execução sem arquivos novos, o Auto Loader grava **0 linhas** e o Delta não registra commits vazios — comprovando idempotência na Bronze.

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
