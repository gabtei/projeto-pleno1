# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Camada Silver — Contrato, Data Quality Real, Proveniência e MERGE com Hash
# MAGIC
# MAGIC Este notebook transforma os snapshots imutáveis da camada **Bronze** (`bronze.<categoria>_raw`) na tabela unificada e confiável **`silver.recalls`**, cumprindo cinco contratos fundamentais:
# MAGIC
# MAGIC 1. **Contrato Explícito (`CREATE TABLE IF NOT EXISTS`):** schema declarado manualmente com tipos corretos, `COMMENT` em Português/BR em todas as colunas, `PRIMARY KEY (categoria, numero_recall)` e **Change Data Feed (`delta.enableChangeDataFeed = true`)**.
# MAGIC 2. **Grão Definido:** `1 linha = 1 item/número de recall` por categoria (`categoria`, `numero_recall`). Na OpenFDA, um mesmo `id_evento` (`event_id`) pode agrupar múltiplos produtos/lotes, cada um com seu `numero_recall` único.
# MAGIC 3. **Decisão de Escopo Explícita:** mantemos 100% dos recalls válidos das três categorias (`food`, `drug`, `device`), em todos os status publicados pela FDA e origens geográficas (EUA e Internacional).
# MAGIC 4. **Data Quality Baseado nos Dados Reais (5 Regras):** cada regra contabiliza exatamente quantas linhas a violam e aplica uma ação formalizada por escrito.
# MAGIC 5. **Idempotência e Captura de Revisões via `MERGE INTO` com `hash_conteudo` + Ordem de Snapshots:**
# MAGIC    - Novos recalls são inseridos;
# MAGIC    - Revisões reais da FDA em meses já carregados (mesmo que mantenham a mesma data `meta.last_updated`) são detectadas via `hash_conteudo` + proveniência do snapshot (`coleta_em`, `_ingerido_em`) e atualizadas sem perder o histórico;
# MAGIC    - Reprocessamentos sem novidade ou snapshots antigos nunca alteram a Silver (**2º `MERGE` = 0 linhas afetadas**).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Parâmetros e Validação de Segurança

# COMMAND ----------

import os
import sys

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

RAIZ_PROJETO = os.path.abspath("..")
if RAIZ_PROJETO not in sys.path:
    sys.path.insert(0, RAIZ_PROJETO)

from src.openfda_utils import (  # noqa: E402
    CATEGORIAS_OPENFDA,
    derivar_configuracao_categoria,
    validar_catalogo,
    validar_categoria,
    validar_sim_nao,
)

dbutils.widgets.dropdown("categoria", "food", sorted(CATEGORIAS_OPENFDA), "Categoria FDA")
dbutils.widgets.text("catalogo", "regulacao_fda", "Catálogo Unity Catalog")
dbutils.widgets.dropdown(
    "simular_revisao",
    "nao",
    ["nao", "sim"],
    "Simular revisão e RESTORE (apenas interativo)?",
)

CATEGORIA = validar_categoria(dbutils.widgets.get("categoria"))
CATALOGO = validar_catalogo(dbutils.widgets.get("catalogo"))
SIMULAR_REVISAO = validar_sim_nao(dbutils.widgets.get("simular_revisao"), "simular_revisao")

CFG = derivar_configuracao_categoria(CATALOGO, CATEGORIA)
TABELA_BRONZE = CFG["tabela_bronze"]
TABELA_SILVER = CFG["tabela_silver"]

print(f"Silver -> categoria={CATEGORIA} ({CFG['rotulo_pt']}) | origem={TABELA_BRONZE} | destino={TABELA_SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Contrato Explícito da Tabela `silver.recalls`

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver")

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {TABELA_SILVER} (
        categoria               STRING      NOT NULL COMMENT 'Categoria regulatória OpenFDA (food, drug, device). Parte da chave primária.',
        numero_recall           STRING      NOT NULL COMMENT 'Identificador oficial único do item de recall dentro da categoria (recall_number). Parte da chave primária.',
        id_evento               STRING               COMMENT 'Identificador do evento de recall (event_id). Um mesmo evento pode agrupar múltiplos numero_recall.',
        status_recall           STRING               COMMENT 'Status publicado pela FDA no Enforcement Report (Ongoing, Completed, Terminated, Pending). Segundo a OpenFDA, pode permanecer inalterado após a classificação.',
        classificacao_risco     STRING               COMMENT 'Classificação oficial de severidade sanitária FDA (Class I, Class II, Class III, Not Yet Classified).',
        tipo_produto            STRING               COMMENT 'Tipo de produto informado pela FDA (Food, Drugs, Devices).',
        origem_iniciativa       STRING               COMMENT 'Origem da iniciativa do recall (Voluntary: Firm initiated, FDA Mandated ou Não Informado).',
        empresa_responsavel     STRING               COMMENT 'Nome da empresa fabricante ou distribuidora responsável pelo recall (recalling_firm).',
        pais                    STRING               COMMENT 'País sede da empresa responsável pelo recall (não representa a área de distribuição do produto).',
        estado                  STRING               COMMENT 'Estado/UF da sede da empresa responsável (legitimamente nulo para empresas fora dos EUA).',
        cidade                  STRING               COMMENT 'Cidade sede da empresa responsável pelo recall.',
        eh_eua                  BOOLEAN     NOT NULL COMMENT 'Indicador booleano: true quando a sede da empresa responsável está nos Estados Unidos.',
        motivo_recall           STRING               COMMENT 'Descrição técnica da causa sanitária ou regulatória que motivou o recall.',
        descricao_produto       STRING               COMMENT 'Descrição comercial e técnica do produto afetado.',
        quantidade_produto      STRING               COMMENT 'Volume/quantidade de produto afetado reportado em texto livre.',
        padrao_distribuicao     STRING               COMMENT 'Abrangência geográfica da distribuição dos produtos/lotes afetados (distribution_pattern).',
        notificacao_inicial     STRING               COMMENT 'Meio utilizado pela empresa na notificação inicial aos clientes/distribuidores.',
        data_inicio_recall      DATE                 COMMENT 'Data em que a empresa iniciou o processo de recall (recall_initiation_date).',
        data_classificacao      DATE                 COMMENT 'Data em que o centro regulatório da FDA classificou o risco (center_classification_date).',
        data_relatorio          DATE                 COMMENT 'Data de emissão no Enforcement Report semanal da FDA (report_date).',
        data_encerramento       DATE                 COMMENT 'Data de encerramento publicada pela FDA (termination_date; nula quando não informada).',
        ano_relatorio           INT                  COMMENT 'Ano de emissão do relatório oficial da FDA.',
        mes_relatorio           INT                  COMMENT 'Mês (1 a 12) de emissão do relatório oficial da FDA.',
        dias_ate_relatorio      INT                  COMMENT 'Intervalo em dias entre a data de início do recall e a data de emissão do relatório oficial da FDA.',
        dias_ate_encerramento   INT                  COMMENT 'Intervalo em dias entre o início do recall e a data de encerramento publicada pela FDA.',
        data_atualizacao_api    DATE                 COMMENT 'Data da última atualização do dataset reportada em meta.last_updated.',
        atualizado_em           DATE        NOT NULL COMMENT 'Marco temporal mais recente do registro usado na ordenação de versões.',
        coleta_em               DATE        NOT NULL COMMENT 'Data de coleta do snapshot imutável na Landing (proveniência).',
        hash_conteudo           STRING      NOT NULL COMMENT 'Hash SHA-256 dos campos de negócio relevantes do item, usado para detectar revisões mesmo na mesma data.',
        dq_flag_alerta          BOOLEAN     NOT NULL COMMENT 'True quando o registro acionou ao menos uma regra de Data Quality não bloqueante.',
        dq_motivos_alerta       STRING               COMMENT 'Descrição das regras de Data Quality não bloqueantes acionadas pelo registro.',
        _arquivo_origem         STRING               COMMENT 'Caminho do snapshot JSON imutável na Landing que originou esta versão do registro.',
        _ingerido_em            TIMESTAMP            COMMENT 'Timestamp UTC de ingestão do snapshot na camada Bronze.',
        _processado_silver_em   TIMESTAMP   NOT NULL COMMENT 'Timestamp UTC do processamento na camada Silver.',
        CONSTRAINT pk_silver_recalls PRIMARY KEY (categoria, numero_recall)
    )
    USING DELTA
    CLUSTER BY (categoria, ano_relatorio, mes_relatorio)
    TBLPROPERTIES (
        'delta.enableChangeDataFeed' = 'true'
    )
    COMMENT 'Camada Silver unificada de recalls sanitários da OpenFDA (food, drug, device). Grão: 1 linha por (categoria, numero_recall).'
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Explosão do Array `results` e Normalização Tipada

# COMMAND ----------

df_bronze = spark.table(TABELA_BRONZE)
total_snapshots_bronze = df_bronze.count()

colunas_bronze = set(df_bronze.columns)
col_coleta = (
    F.col("_coleta_em").cast("date")
    if "_coleta_em" in colunas_bronze
    else F.to_date(F.col("_ingerido_em"))
)

df_explodido = df_bronze.select(
    F.col("_categoria").alias("categoria"),
    F.col("meta.last_updated").alias("meta_last_updated"),
    col_coleta.alias("coleta_em"),
    F.col("_arquivo_origem"),
    F.col("_ingerido_em"),
    F.explode("results").alias("r"),
)

total_explodido_bronze = df_explodido.count()
print(
    f"Bronze ({TABELA_BRONZE}): {total_snapshots_bronze} snapshot(s) -> "
    f"{total_explodido_bronze:,} linhas explodidas".replace(",", ".")
)

campos_struct_r = set(df_explodido.schema["r"].dataType.fieldNames())


def campo_r(nome: str):
    """Retorna coluna `r.<nome>` como STRING ou NULL tipado quando o campo opcional não existe no JSON."""
    if nome in campos_struct_r:
        return F.col(f"r.{nome}").cast("string")
    return F.lit(None).cast("string")


def texto_limpo(col_expr):
    """Remove espaços nas pontas e converte strings vazias em NULL."""
    return F.when(F.length(F.trim(col_expr)) == 0, F.lit(None).cast("string")).otherwise(F.trim(col_expr))


df_tipado = (
    df_explodido.select(
        F.col("categoria"),
        texto_limpo(campo_r("recall_number")).alias("numero_recall"),
        texto_limpo(campo_r("event_id")).alias("id_evento"),
        texto_limpo(campo_r("status")).alias("status_recall"),
        texto_limpo(campo_r("classification")).alias("classificacao_risco"),
        texto_limpo(campo_r("product_type")).alias("tipo_produto"),
        texto_limpo(campo_r("voluntary_mandated")).alias("origem_iniciativa_bruta"),
        texto_limpo(campo_r("recalling_firm")).alias("empresa_responsavel"),
        texto_limpo(campo_r("country")).alias("pais"),
        texto_limpo(campo_r("state")).alias("estado"),
        texto_limpo(campo_r("city")).alias("cidade"),
        texto_limpo(campo_r("reason_for_recall")).alias("motivo_recall"),
        texto_limpo(campo_r("product_description")).alias("descricao_produto"),
        texto_limpo(campo_r("product_quantity")).alias("quantidade_produto"),
        texto_limpo(campo_r("distribution_pattern")).alias("padrao_distribuicao"),
        texto_limpo(campo_r("initial_firm_notification")).alias("notificacao_inicial"),
        F.to_date(texto_limpo(campo_r("recall_initiation_date")), "yyyyMMdd").alias("data_inicio_recall"),
        F.to_date(texto_limpo(campo_r("center_classification_date")), "yyyyMMdd").alias("data_classificacao"),
        F.to_date(texto_limpo(campo_r("report_date")), "yyyyMMdd").alias("data_relatorio"),
        F.to_date(texto_limpo(campo_r("termination_date")), "yyyyMMdd").alias("data_encerramento"),
        F.to_date(F.col("meta_last_updated").cast("string"), "yyyy-MM-dd").alias("data_atualizacao_api"),
        F.col("coleta_em"),
        F.col("_arquivo_origem"),
        F.col("_ingerido_em"),
    )
    .withColumn("eh_eua", F.coalesce(F.col("pais") == F.lit("United States"), F.lit(False)))
    .withColumn("ano_relatorio", F.year("data_relatorio"))
    .withColumn("mes_relatorio", F.month("data_relatorio"))
    .withColumn("dias_ate_relatorio", F.datediff("data_relatorio", "data_inicio_recall"))
    .withColumn("dias_ate_encerramento", F.datediff("data_encerramento", "data_inicio_recall"))
    .withColumn(
        "atualizado_em",
        F.coalesce(
            F.greatest(
                F.col("data_atualizacao_api"),
                F.coalesce(
                    F.col("data_encerramento"),
                    F.col("data_relatorio"),
                    F.col("data_classificacao"),
                    F.col("data_inicio_recall"),
                ),
            ),
            F.col("data_relatorio"),
            F.col("data_atualizacao_api"),
            F.col("coleta_em"),
        ),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Decisão de Escopo e Deduplicação por Ordem de Snapshot
# MAGIC
# MAGIC **Decisão formal:** a Silver **mantém 100% dos recalls válidos** (todos os status publicados pela FDA e sedes de empresas nos EUA e fora dos EUA). Quando existem múltiplos snapshots históricos de um mesmo mês na Bronze, a janela mantém estritamente o registro do **snapshot mais recente** (`coleta_em DESC, _ingerido_em DESC, atualizado_em DESC, _arquivo_origem DESC`).

# COMMAND ----------

janela_dedup = Window.partitionBy("categoria", "numero_recall").orderBy(
    F.col("coleta_em").desc(),
    F.col("_ingerido_em").desc(),
    F.col("atualizado_em").desc(),
    F.col("_arquivo_origem").desc(),
)

df_dedup = (
    df_tipado.withColumn("_ordem", F.row_number().over(janela_dedup))
    .filter(F.col("_ordem") == 1)
    .drop("_ordem")
)

total_pos_dedup = df_dedup.count()
versoes_anteriores_descartadas = total_explodido_bronze - total_pos_dedup
print(
    f"Deduplicação por snapshot mais recente ({CATEGORIA}): "
    f"entrada={total_explodido_bronze:,} | chaves únicas={total_pos_dedup:,} | "
    f"versões históricas anteriores ignoradas={versoes_anteriores_descartadas}".replace(",", ".")
)

display(
    df_dedup.groupBy("categoria", "status_recall", "classificacao_risco", "eh_eua")
    .agg(
        F.count("*").alias("total_recalls"),
        F.countDistinct("id_evento").alias("eventos_distintos"),
    )
    .orderBy("categoria", F.desc("total_recalls"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Data Quality Baseado nos Dados Reais (5 Regras Auditáveis) + `hash_conteudo`

# COMMAND ----------

DOMINIO_CLASSIFICACAO = ["Class I", "Class II", "Class III", "Not Yet Classified"]

cond_dq1_chave_invalida = F.col("numero_recall").isNull() | (F.trim(F.col("numero_recall")) == "")
cond_dq2_classificacao_invalida = F.col("classificacao_risco").isNull() | (
    ~F.col("classificacao_risco").isin(DOMINIO_CLASSIFICACAO)
)
cond_dq3_datas_inconsistentes = (
    (F.col("data_relatorio") > F.current_date())
    | (F.col("data_inicio_recall") > F.current_date())
    | (F.col("data_encerramento") > F.current_date())
    | (
        F.col("data_inicio_recall").isNotNull()
        & F.col("data_relatorio").isNotNull()
        & (F.col("data_inicio_recall") > F.col("data_relatorio"))
    )
    | (
        F.col("data_encerramento").isNotNull()
        & F.col("data_inicio_recall").isNotNull()
        & (F.col("data_encerramento") < F.col("data_inicio_recall"))
    )
)
cond_dq4_origem_vazia = F.col("origem_iniciativa_bruta").isNull()
cond_dq5_estado_eua_ausente = F.col("eh_eua") & F.col("estado").isNull()

df_avaliado = (
    df_dedup.withColumn(
        "origem_iniciativa",
        F.coalesce(F.col("origem_iniciativa_bruta"), F.lit("Não Informado")),
    )
    .withColumn(
        "hash_conteudo",
        F.sha2(
            F.concat_ws(
                "|",
                F.coalesce(F.col("id_evento"), F.lit("")),
                F.coalesce(F.col("status_recall"), F.lit("")),
                F.coalesce(F.col("classificacao_risco"), F.lit("")),
                F.coalesce(F.col("origem_iniciativa"), F.lit("")),
                F.coalesce(F.col("empresa_responsavel"), F.lit("")),
                F.coalesce(F.col("pais"), F.lit("")),
                F.coalesce(F.col("estado"), F.lit("")),
                F.coalesce(F.col("cidade"), F.lit("")),
                F.coalesce(F.col("motivo_recall"), F.lit("")),
                F.coalesce(F.col("descricao_produto"), F.lit("")),
                F.coalesce(F.col("quantidade_produto"), F.lit("")),
                F.coalesce(F.col("padrao_distribuicao"), F.lit("")),
                F.coalesce(F.col("data_inicio_recall").cast("string"), F.lit("")),
                F.coalesce(F.col("data_classificacao").cast("string"), F.lit("")),
                F.coalesce(F.col("data_relatorio").cast("string"), F.lit("")),
                F.coalesce(F.col("data_encerramento").cast("string"), F.lit("")),
            ),
            256,
        ),
    )
    .withColumn(
        "_lista_alertas_dq",
        F.array_compact(
            F.array(
                F.when(cond_dq3_datas_inconsistentes, F.lit("DQ-3: Inconsistência cronológica de datas")),
                F.when(cond_dq4_origem_vazia, F.lit("DQ-4: origem_iniciativa ausente (normalizado para Não Informado)")),
                F.when(cond_dq5_estado_eua_ausente, F.lit("DQ-5: estado ausente para empresa dos EUA")),
            )
        ),
    )
    .withColumn("dq_flag_alerta", F.size("_lista_alertas_dq") > 0)
    .withColumn(
        "dq_motivos_alerta",
        F.when(F.size("_lista_alertas_dq") > 0, F.array_join("_lista_alertas_dq", "; ")).otherwise(
            F.lit(None).cast("string")
        ),
    )
    .withColumn("_processado_silver_em", F.current_timestamp())
)

contagens_dq = df_avaliado.agg(
    F.count("*").alias("total_avaliado"),
    F.countDistinct("numero_recall").alias("chaves_distintas"),
    F.sum(F.when(cond_dq1_chave_invalida, 1).otherwise(0)).alias("viol_dq1_nulo"),
    F.sum(F.when(cond_dq2_classificacao_invalida, 1).otherwise(0)).alias("viol_dq2"),
    F.sum(F.when(cond_dq3_datas_inconsistentes, 1).otherwise(0)).alias("viol_dq3"),
    F.sum(F.when(cond_dq4_origem_vazia, 1).otherwise(0)).alias("viol_dq4"),
    F.sum(F.when(cond_dq5_estado_eua_ausente, 1).otherwise(0)).alias("viol_dq5"),
    F.sum(F.when((~F.col("eh_eua")) & F.col("estado").isNull(), 1).otherwise(0)).alias("internacionais_sem_estado_ok"),
).first()

viol_dq1_total = int(contagens_dq.viol_dq1_nulo) + (
    int(contagens_dq.total_avaliado) - int(contagens_dq.chaves_distintas)
)
total_av = int(contagens_dq.total_avaliado)

regras_relatorio = [
    (
        CATEGORIA,
        "DQ-1",
        "Chave primária (categoria, numero_recall) sem nulos e sem duplicatas",
        total_av,
        viol_dq1_total,
        round(100.0 * (total_av - viol_dq1_total) / total_av, 2) if total_av else 100.0,
        "BLOQUEAR JOB (raise ValueError)",
    ),
    (
        CATEGORIA,
        "DQ-2",
        "classificacao_risco dentro do domínio oficial FDA (Class I/II/III/Not Yet Classified)",
        total_av,
        int(contagens_dq.viol_dq2),
        round(100.0 * (total_av - int(contagens_dq.viol_dq2)) / total_av, 2) if total_av else 100.0,
        "BLOQUEAR JOB (raise ValueError)",
    ),
    (
        CATEGORIA,
        "DQ-3",
        "Coerência cronológica (sem datas futuras; inicio <= relatorio; encerramento >= inicio)",
        total_av,
        int(contagens_dq.viol_dq3),
        round(100.0 * (total_av - int(contagens_dq.viol_dq3)) / total_av, 2) if total_av else 100.0,
        "MANTER COM MARCAÇÃO (dq_flag_alerta = true)",
    ),
    (
        CATEGORIA,
        "DQ-4",
        "origem_iniciativa (voluntary_mandated) preenchida",
        total_av,
        int(contagens_dq.viol_dq4),
        round(100.0 * (total_av - int(contagens_dq.viol_dq4)) / total_av, 2) if total_av else 100.0,
        "NORMALIZAR ('Não Informado') + MARCAR (dq_flag_alerta = true)",
    ),
    (
        CATEGORIA,
        "DQ-5",
        "estado preenchido para empresas dos EUA (internacionais sem estado são dado bom)",
        total_av,
        int(contagens_dq.viol_dq5),
        round(100.0 * (total_av - int(contagens_dq.viol_dq5)) / total_av, 2) if total_av else 100.0,
        "MANTER COM MARCAÇÃO (dq_flag_alerta = true)",
    ),
]

df_relatorio_dq = spark.createDataFrame(
    regras_relatorio,
    schema=[
        "categoria",
        "regra",
        "descricao",
        "linhas_avaliadas",
        "violacoes",
        "conformidade_pct",
        "acao_definida",
    ],
)
display(df_relatorio_dq)
print(
    f"Nota anti-palpite ({CATEGORIA}): {int(contagens_dq.internacionais_sem_estado_ok)} "
    "registros de empresas fora dos EUA têm estado nulo — tratados corretamente como dado bom."
)

if viol_dq1_total > 0:
    raise ValueError(f"Falha crítica DQ-1 em '{CATEGORIA}': {viol_dq1_total} violações de chave primária.")
if int(contagens_dq.viol_dq2) > 0:
    raise ValueError(f"Falha crítica DQ-2 em '{CATEGORIA}': {contagens_dq.viol_dq2} classificações inválidas.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validação de Contrato de Colunas e `MERGE INTO` com `hash_conteudo` + Ordem de Snapshots
# MAGIC
# MAGIC A condição do `MERGE` garante três propriedades simultâneas:
# MAGIC 1. **Captura revisões reais mesmo mantendo a mesma data:** se um snapshot mais recente (`coleta_em > t.coleta_em` ou mesmo dia com `_ingerido_em > t._ingerido_em`) alterar qualquer campo relevante (`s.hash_conteudo <> t.hash_conteudo`), apenas os registros modificados são atualizados;
# MAGIC 2. **Proteção contra sobrescrita pelo passado:** reprocessar um snapshot antigo nunca sobrescreve uma versão mais nova;
# MAGIC 3. **Idempotência estrita:** repetir a mesma carga sem alterações retorna exatamente **0 linhas inseridas e 0 linhas atualizadas**.

# COMMAND ----------

colunas_contrato = spark.table(TABELA_SILVER).columns
df_origem_final = df_avaliado.select(*colunas_contrato)


def executar_merge_silver(df_origem: DataFrame, categoria: str) -> DataFrame:
    """Executa MERGE idempotente na Silver usando hash_conteudo e ordem temporal dos snapshots."""
    df_origem.createOrReplaceTempView("origem_recalls_silver")
    return spark.sql(
        f"""
        MERGE INTO {TABELA_SILVER} AS t
        USING origem_recalls_silver AS s
        ON t.categoria = '{categoria}'
           AND t.categoria = s.categoria
           AND t.numero_recall = s.numero_recall
        WHEN MATCHED AND (
           (s.atualizado_em > t.atualizado_em AND s.hash_conteudo <> t.hash_conteudo)
           OR (s.coleta_em > t.coleta_em AND s.hash_conteudo <> t.hash_conteudo)
           OR (s.coleta_em = t.coleta_em AND s._ingerido_em > t._ingerido_em AND s.hash_conteudo <> t.hash_conteudo)
        )
           THEN UPDATE SET *
        WHEN NOT MATCHED
           THEN INSERT *
        """
    )


df_metricas_merge = executar_merge_silver(df_origem_final, CATEGORIA)
metricas = df_metricas_merge.first()
print(
    f"Resultado MERGE ({CATEGORIA}) -> "
    f"afetadas={metricas.num_affected_rows} | "
    f"inseridas={metricas.num_inserted_rows} | "
    f"atualizadas={metricas.num_updated_rows} | "
    f"removidas={metricas.num_deleted_rows}"
)
display(df_metricas_merge)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Teste de Aceitação Interativo de Revisão na Mesma Data (Opcional)
# MAGIC
# MAGIC Quando `simular_revisao = sim` (uso interativo), demonstra o teste de aceitação completo:
# MAGIC 1. Altera 1 item **mantendo a mesma `atualizado_em` e `coleta_em`**, mas com novo `_ingerido_em` e novo `hash_conteudo` → `MERGE` atualiza exatamente **1 linha**;
# MAGIC 2. Lê o Change Data Feed (`table_changes`);
# MAGIC 3. Repete o mesmo lote revisado → **`0` inserções e `0` atualizações**;
# MAGIC 4. Reprocessa o lote antigo da Bronze → **`0` atualizações** (passado não sobrescreve presente);
# MAGIC 5. Executa `RESTORE TABLE` devolvendo a tabela exatamente ao dado oficial da FDA.

# COMMAND ----------

if SIMULAR_REVISAO:
    versao_antes = spark.sql(f"DESCRIBE HISTORY {TABELA_SILVER}").first().version
    print(f"Simulação ativada. Versão original anotada: {versao_antes}")

    df_revisado = (
        df_origem_final.limit(1)
        .withColumn("status_recall", F.lit("Terminated"))
        .withColumn("_ingerido_em", F.expr("_ingerido_em + INTERVAL 1 SECOND"))
        .withColumn("hash_conteudo", F.sha2(F.concat_ws("|", F.col("hash_conteudo"), F.lit("revisao")), 256))
    )
    print("1) Aplicando revisão de 1 item na mesma data (novo hash_conteudo)...")
    display(executar_merge_silver(df_revisado, CATEGORIA))

    versao_pos_revisao = spark.sql(f"DESCRIBE HISTORY {TABELA_SILVER}").first().version
    print("2) Lendo Change Data Feed (antes vs. depois)...")
    display(
        spark.sql(
            f"""
            SELECT _change_type, categoria, numero_recall, status_recall, coleta_em, hash_conteudo
            FROM table_changes('{TABELA_SILVER}', {versao_pos_revisao})
            """
        )
    )

    print("3) Repetindo exatamente o mesmo lote revisado (esperado: 0 inserções, 0 atualizações)...")
    display(executar_merge_silver(df_revisado, CATEGORIA))

    print("4) Reprocessando snapshot antigo da Bronze (passado não sobrescreve presente -> 0 linhas)...")
    display(executar_merge_silver(df_origem_final, CATEGORIA))

    print(f"5) Restaurando tabela para a versão original {versao_antes}...")
    spark.sql(f"RESTORE TABLE {TABELA_SILVER} TO VERSION AS OF {versao_antes}")
else:
    print("Simulação de revisão desligada (simular_revisao=nao).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Conferência Final SQL: Silver vs. Snapshot Mais Recente da Bronze

# COMMAND ----------

df_conferencia_silver = spark.sql(
    f"""
    WITH bronze_ultimo_snapshot AS (
        SELECT
            _categoria,
            ano,
            mes,
            size(results) AS registros_mes,
            row_number() OVER (
                PARTITION BY _categoria, ano, mes
                ORDER BY _coleta_em DESC, _ingerido_em DESC, _arquivo_origem DESC
            ) AS ordem_snapshot
        FROM {TABELA_BRONZE}
    ),
    bronze_totais AS (
        SELECT
            _categoria         AS categoria,
            sum(registros_mes) AS registros_na_bronze
        FROM bronze_ultimo_snapshot
        WHERE ordem_snapshot = 1
        GROUP BY _categoria
    ),
    silver_totais AS (
        SELECT
            categoria,
            count(*)                        AS linhas_na_silver,
            count(DISTINCT numero_recall)   AS chaves_distintas_silver,
            count_if(numero_recall IS NULL) AS chaves_nulas,
            count_if(dq_flag_alerta)        AS linhas_com_alerta_dq
        FROM {TABELA_SILVER}
        WHERE categoria = '{CATEGORIA}'
        GROUP BY categoria
    )
    SELECT
        b.categoria,
        b.registros_na_bronze,
        s.linhas_na_silver,
        s.chaves_distintas_silver,
        s.chaves_nulas,
        s.linhas_com_alerta_dq,
        (b.registros_na_bronze = s.linhas_na_silver AND s.chaves_nulas = 0) AS conferencia_ok
    FROM bronze_totais b
    JOIN silver_totais s
      ON b.categoria = s.categoria
    """
)
display(df_conferencia_silver)

resultado_conf = df_conferencia_silver.first()
if resultado_conf is None or not resultado_conf.conferencia_ok:
    raise ValueError(f"Divergência na reconciliação Bronze -> Silver para '{CATEGORIA}': {resultado_conf}")

print(
    f"✓ Reconciliação Bronze -> Silver aprovada ({CATEGORIA}): "
    f"{resultado_conf.linhas_na_silver:,} registros conferidos com 0 chaves nulas.".replace(",", ".")
)
