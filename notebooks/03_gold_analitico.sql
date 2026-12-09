-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Camada Gold — Tabelas Analíticas de Negócio (100% SQL)
-- MAGIC
-- MAGIC Este notebook é escrito **exclusivamente em SQL** para máxima legibilidade por analistas de dados, equipes de compliance e ferramentas de BI.
-- MAGIC
-- MAGIC ### Perguntas de Negócio Respondidas
-- MAGIC 1. **`gold.recalls_por_mes`** — *Qual é a evolução mensal de recalls por categoria regulatória e qual a pressão de ocorrências críticas (`Class I`) e em aberto (`Ongoing`)?*
-- MAGIC 2. **`gold.recalls_por_classificacao_risco`** — *Como os recalls se distribuem por classificação de severidade (`Class I`, `II`, `III`), iniciativa (voluntária vs. mandatária FDA) e qual o SLA médio em dias até o reporte oficial e encerramento?*
-- MAGIC 3. **`gold.recalls_por_geografia_e_empresas`** — *Quais países, estados e empresas concentram o maior volume de recalls totais e críticos (`Class I`) por categoria?*
-- MAGIC
-- MAGIC Todas as tabelas usam `CREATE OR REPLACE TABLE` (operação atômica no Delta Lake), possuem `COMMENT` em Português/BR e são validadas ao final contra `silver.recalls`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 0. Parâmetro de Catálogo e Preparação do Schema Gold

-- COMMAND ----------

CREATE WIDGET TEXT catalogo DEFAULT 'regulacao_fda';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalogo);

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS gold
COMMENT 'Camada Gold: tabelas analíticas de negócio prontas para consumo em SQL, BI e relatórios.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Pergunta 1 — Evolução Mensal e Pressão Crítica (`gold.recalls_por_mes`)

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.recalls_por_mes (
    categoria               STRING COMMENT 'Categoria regulatória OpenFDA (food, drug, device).',
    rotulo_categoria        STRING COMMENT 'Nome da categoria em Português/BR (Alimentos, Medicamentos, Dispositivos Médicos).',
    ano_relatorio           INT    COMMENT 'Ano de publicação no Enforcement Report da FDA.',
    mes_relatorio           INT    COMMENT 'Mês de publicação (1 a 12).',
    mes_referencia          DATE   COMMENT 'Primeiro dia do mês de referência (facilita séries temporais em BI).',
    total_recalls           BIGINT COMMENT 'Quantidade total de itens de recall no mês e categoria.',
    eventos_distintos       BIGINT COMMENT 'Quantidade de eventos distintos (id_evento) no mês e categoria.',
    recalls_classe_1        BIGINT COMMENT 'Quantidade de recalls críticos Class I (risco de morte ou dano grave à saúde).',
    pct_classe_1            DOUBLE COMMENT 'Percentual de recalls Class I dentro do total do mês e categoria.',
    recalls_em_aberto       BIGINT COMMENT 'Recalls com status Ongoing.',
    recalls_encerrados      BIGINT COMMENT 'Recalls com status Terminated ou Completed.',
    recalls_com_alerta_dq   BIGINT COMMENT 'Recalls sinalizados por alguma regra não bloqueante de Data Quality na Silver.'
)
COMMENT 'Evolução mensal de recalls sanitários da OpenFDA por categoria regulatória. Não somar eventos_distintos entre categorias sem considerar o grão.'
AS
SELECT
    categoria,
    CASE categoria
        WHEN 'food'   THEN 'Alimentos'
        WHEN 'drug'   THEN 'Medicamentos'
        WHEN 'device' THEN 'Dispositivos Médicos'
        ELSE categoria
    END                                                                                 AS rotulo_categoria,
    ano_relatorio,
    mes_relatorio,
    make_date(ano_relatorio, mes_relatorio, 1)                                          AS mes_referencia,
    count(*)                                                                            AS total_recalls,
    count(DISTINCT id_evento)                                                           AS eventos_distintos,
    count_if(classificacao_risco = 'Class I')                                           AS recalls_classe_1,
    round(100.0 * count_if(classificacao_risco = 'Class I') / count(*), 1)              AS pct_classe_1,
    count_if(status_recall = 'Ongoing')                                                 AS recalls_em_aberto,
    count_if(status_recall IN ('Terminated', 'Completed'))                              AS recalls_encerrados,
    count_if(dq_flag_alerta)                                                            AS recalls_com_alerta_dq
FROM silver.recalls
GROUP BY ALL
ORDER BY ano_relatorio, mes_relatorio, categoria;

-- COMMAND ----------

-- Visão executiva mensal lado a lado (sem PIVOT, usando FILTER)
SELECT
    date_format(mes_referencia, 'MM/yyyy')                                  AS mes_br,
    coalesce(sum(total_recalls)    FILTER (WHERE categoria = 'food'), 0)    AS alimentos_total,
    coalesce(sum(recalls_classe_1) FILTER (WHERE categoria = 'food'), 0)    AS alimentos_classe_1,
    coalesce(sum(total_recalls)    FILTER (WHERE categoria = 'drug'), 0)    AS medicamentos_total,
    coalesce(sum(recalls_classe_1) FILTER (WHERE categoria = 'drug'), 0)    AS medicamentos_classe_1,
    coalesce(sum(total_recalls)    FILTER (WHERE categoria = 'device'), 0)  AS dispositivos_total,
    coalesce(sum(recalls_classe_1) FILTER (WHERE categoria = 'device'), 0)  AS dispositivos_classe_1,
    sum(total_recalls)                                                      AS total_geral_mes
FROM gold.recalls_por_mes
GROUP BY mes_referencia
ORDER BY mes_referencia;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Pergunta 2 — Perfil de Severidade, Iniciativa e SLA Regulatório (`gold.recalls_por_classificacao_risco`)

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.recalls_por_classificacao_risco (
    categoria                      STRING COMMENT 'Categoria regulatória OpenFDA (food, drug, device).',
    rotulo_categoria               STRING COMMENT 'Nome da categoria em Português/BR.',
    classificacao_risco            STRING COMMENT 'Severidade sanitária FDA (Class I, Class II, Class III, Not Yet Classified).',
    total_recalls                  BIGINT COMMENT 'Quantidade de recalls nesta categoria e classificação.',
    pct_na_categoria               DOUBLE COMMENT 'Participação percentual dentro da própria categoria (soma 100% por categoria).',
    recalls_voluntarios            BIGINT COMMENT 'Recalls iniciados voluntariamente pela empresa.',
    recalls_mandatarios_fda        BIGINT COMMENT 'Recalls determinados mandatoriamente pela FDA.',
    recalls_origem_nao_informada   BIGINT COMMENT 'Recalls sem origem_iniciativa informada no registro bruto (tratados na DQ-4).',
    recalls_em_aberto              BIGINT COMMENT 'Recalls ainda em aberto (Ongoing).',
    recalls_encerrados             BIGINT COMMENT 'Recalls concluídos ou encerrados (Completed / Terminated).',
    media_dias_ate_relatorio       DOUBLE COMMENT 'Média de dias entre o início do recall e a publicação oficial pela FDA.',
    mediana_dias_ate_relatorio     DOUBLE COMMENT 'Mediana de dias entre o início do recall e a publicação oficial pela FDA.',
    media_dias_ate_encerramento    DOUBLE COMMENT 'Duração média em dias entre o início do recall e o encerramento oficial (apenas encerrados).'
)
COMMENT 'Distribuição de recalls por categoria e classificação de risco FDA, incluindo iniciativa regulatória e SLA médio/mediano em dias.'
AS
SELECT
    categoria,
    CASE categoria
        WHEN 'food'   THEN 'Alimentos'
        WHEN 'drug'   THEN 'Medicamentos'
        WHEN 'device' THEN 'Dispositivos Médicos'
        ELSE categoria
    END                                                                                     AS rotulo_categoria,
    classificacao_risco,
    count(*)                                                                                AS total_recalls,
    round(100.0 * count(*) / sum(count(*)) OVER (PARTITION BY categoria), 1)                AS pct_na_categoria,
    count_if(origem_iniciativa LIKE 'Voluntary%')                                           AS recalls_voluntarios,
    count_if(origem_iniciativa = 'FDA Mandated')                                            AS recalls_mandatarios_fda,
    count_if(origem_iniciativa = 'Não Informado')                                           AS recalls_origem_nao_informada,
    count_if(status_recall = 'Ongoing')                                                     AS recalls_em_aberto,
    count_if(status_recall IN ('Terminated', 'Completed'))                                  AS recalls_encerrados,
    round(avg(dias_ate_relatorio), 1)                                                       AS media_dias_ate_relatorio,
    round(percentile_approx(dias_ate_relatorio, 0.5), 1)                                    AS mediana_dias_ate_relatorio,
    round(avg(dias_ate_encerramento), 1)                                                    AS media_dias_ate_encerramento
FROM silver.recalls
GROUP BY categoria, classificacao_risco
ORDER BY categoria, classificacao_risco;

-- COMMAND ----------

SELECT * FROM gold.recalls_por_classificacao_risco ORDER BY categoria, classificacao_risco;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Pergunta 3 — Concentração Geográfica e Exposição Corporativa (`gold.recalls_por_geografia_e_empresas`)

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.recalls_por_geografia_e_empresas (
    categoria              STRING  COMMENT 'Categoria regulatória OpenFDA (food, drug, device).',
    rotulo_categoria       STRING  COMMENT 'Nome da categoria em Português/BR.',
    pais                   STRING  COMMENT 'País sede da empresa responsável (normalizado para Não Informado quando ausente).',
    estado_normalizado     STRING  COMMENT 'Estado/UF da empresa nos EUA ou marcador Internacional / Não Informado.',
    eh_eua                 BOOLEAN COMMENT 'Indicador se a sede da empresa está nos Estados Unidos.',
    empresa_responsavel    STRING  COMMENT 'Nome da empresa responsável pelo recall.',
    total_recalls          BIGINT  COMMENT 'Total de itens de recall atribuídos à empresa/localidade.',
    eventos_distintos      BIGINT  COMMENT 'Quantidade de eventos distintos (id_evento).',
    recalls_classe_1       BIGINT  COMMENT 'Quantidade de recalls críticos Class I.',
    recalls_em_aberto      BIGINT  COMMENT 'Quantidade de recalls em aberto (Ongoing).',
    recalls_encerrados     BIGINT  COMMENT 'Quantidade de recalls encerrados (Terminated / Completed).',
    taxa_encerramento_pct  DOUBLE  COMMENT 'Percentual de recalls encerrados em relação ao total.'
)
COMMENT 'Concentração geográfica (país/estado) e exposição por empresa fabricante/distribuidora, mantendo soma exata contra silver.recalls.'
AS
SELECT
    categoria,
    CASE categoria
        WHEN 'food'   THEN 'Alimentos'
        WHEN 'drug'   THEN 'Medicamentos'
        WHEN 'device' THEN 'Dispositivos Médicos'
        ELSE categoria
    END                                                                                     AS rotulo_categoria,
    coalesce(pais, 'Não Informado')                                                         AS pais,
    CASE
        WHEN eh_eua THEN coalesce(estado, 'Sem UF (EUA)')
        ELSE coalesce(estado, 'Internacional')
    END                                                                                     AS estado_normalizado,
    eh_eua,
    coalesce(empresa_responsavel, 'Não Informado')                                          AS empresa_responsavel,
    count(*)                                                                                AS total_recalls,
    count(DISTINCT id_evento)                                                               AS eventos_distintos,
    count_if(classificacao_risco = 'Class I')                                               AS recalls_classe_1,
    count_if(status_recall = 'Ongoing')                                                     AS recalls_em_aberto,
    count_if(status_recall IN ('Terminated', 'Completed'))                                  AS recalls_encerrados,
    round(100.0 * count_if(status_recall IN ('Terminated', 'Completed')) / count(*), 1)     AS taxa_encerramento_pct
FROM silver.recalls
GROUP BY ALL
ORDER BY categoria, recalls_classe_1 DESC, total_recalls DESC;

-- COMMAND ----------

-- Top 5 empresas com maior volume de recalls críticos (Class I) por categoria
SELECT
    rotulo_categoria,
    empresa_responsavel,
    pais,
    estado_normalizado,
    total_recalls,
    recalls_classe_1,
    taxa_encerramento_pct
FROM (
    SELECT
        *,
        row_number() OVER (
            PARTITION BY categoria
            ORDER BY recalls_classe_1 DESC, total_recalls DESC, empresa_responsavel ASC
        ) AS posicao
    FROM gold.recalls_por_geografia_e_empresas
)
WHERE posicao <= 5
ORDER BY rotulo_categoria, posicao;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Conferência Obrigatória: Reconciliação Gold vs. Silver (Requisito 6)
-- MAGIC
-- MAGIC A soma de `total_recalls` em **todas as três tabelas Gold** precisa bater exatamente com a contagem de `silver.recalls` em cada categoria (`todas_batem = true`).

-- COMMAND ----------

WITH silver_base AS (
    SELECT categoria, count(*) AS na_silver
    FROM silver.recalls
    GROUP BY categoria
),
g_mes AS (
    SELECT categoria, sum(total_recalls) AS gold_por_mes
    FROM gold.recalls_por_mes
    GROUP BY categoria
),
g_risco AS (
    SELECT categoria, sum(total_recalls) AS gold_por_classificacao
    FROM gold.recalls_por_classificacao_risco
    GROUP BY categoria
),
g_geo AS (
    SELECT categoria, sum(total_recalls) AS gold_por_geografia_empresas
    FROM gold.recalls_por_geografia_e_empresas
    GROUP BY categoria
)
SELECT
    s.categoria,
    s.na_silver,
    m.gold_por_mes,
    r.gold_por_classificacao,
    g.gold_por_geografia_empresas,
    (
        s.na_silver = m.gold_por_mes
        AND s.na_silver = r.gold_por_classificacao
        AND s.na_silver = g.gold_por_geografia_empresas
    ) AS todas_batem
FROM silver_base s
JOIN g_mes   m ON s.categoria = m.categoria
JOIN g_risco r ON s.categoria = r.categoria
JOIN g_geo   g ON s.categoria = g.categoria
ORDER BY s.categoria;
