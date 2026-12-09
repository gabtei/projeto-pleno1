-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Camada Gold — Tabelas Analíticas de Negócio (100% SQL)
-- MAGIC
-- MAGIC Este notebook é escrito **exclusivamente em SQL** para máxima legibilidade por analistas de dados, equipes de compliance e ferramentas de BI.
-- MAGIC
-- MAGIC ### Perguntas de Negócio Respondidas
-- MAGIC 1. **`gold.recalls_por_mes`** — *Qual é a evolução mensal de recalls por categoria regulatória, qual a proporção de ocorrências críticas (`Class I`) e como se distribui o status publicado pela FDA (`Ongoing` vs. `Terminated`/`Completed`)?*
-- MAGIC 2. **`gold.recalls_por_classificacao_risco`** — *Como os recalls se distribuem por classificação de severidade (`Class I`, `II`, `III`), iniciativa (voluntária vs. mandatária FDA) e quantos dias decorrem entre o início do recall e a emissão do relatório oficial / encerramento?*
-- MAGIC 3. **`gold.recalls_por_geografia_e_empresas`** — *Quais países, estados e empresas (localização da sede da empresa responsável `recalling_firm`) concentram o maior volume de recalls totais e críticos (`Class I`) por categoria?*
-- MAGIC
-- MAGIC Todas as tabelas usam `CREATE OR REPLACE TABLE` (operação atômica no Delta Lake), possuem `COMMENT` em Português/BR na tabela e nas colunas e passam ao final por uma **reconciliação bloqueante (`LEFT JOIN` + `assert_true`)** que interrompe o Job se qualquer categoria estiver ausente ou divergir da Silver.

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

CREATE OR REPLACE TABLE gold.recalls_por_mes
COMMENT 'Evolução mensal de recalls sanitários da OpenFDA por categoria regulatória. Grão: 1 linha por (categoria, ano_relatorio, mes_relatorio).'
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

ALTER TABLE gold.recalls_por_mes ALTER COLUMN categoria             COMMENT 'Categoria regulatória OpenFDA (food, drug, device).';
ALTER TABLE gold.recalls_por_mes ALTER COLUMN rotulo_categoria      COMMENT 'Nome da categoria em Português/BR (Alimentos, Medicamentos, Dispositivos Médicos).';
ALTER TABLE gold.recalls_por_mes ALTER COLUMN ano_relatorio         COMMENT 'Ano de emissão no Enforcement Report da FDA.';
ALTER TABLE gold.recalls_por_mes ALTER COLUMN mes_relatorio         COMMENT 'Mês de emissão (1 a 12).';
ALTER TABLE gold.recalls_por_mes ALTER COLUMN mes_referencia        COMMENT 'Primeiro dia do mês de referência (facilita séries temporais em BI).';
ALTER TABLE gold.recalls_por_mes ALTER COLUMN total_recalls         COMMENT 'Quantidade total de itens de recall no mês e categoria.';
ALTER TABLE gold.recalls_por_mes ALTER COLUMN eventos_distintos     COMMENT 'Quantidade de eventos distintos (id_evento) no mês e categoria.';
ALTER TABLE gold.recalls_por_mes ALTER COLUMN recalls_classe_1      COMMENT 'Quantidade de recalls críticos Class I (risco de morte ou dano grave à saúde).';
ALTER TABLE gold.recalls_por_mes ALTER COLUMN pct_classe_1          COMMENT 'Percentual de recalls Class I dentro do total do mês e categoria.';
ALTER TABLE gold.recalls_por_mes ALTER COLUMN recalls_em_aberto     COMMENT 'Recalls com status publicado pela FDA igual a Ongoing.';
ALTER TABLE gold.recalls_por_mes ALTER COLUMN recalls_encerrados    COMMENT 'Recalls com status publicado pela FDA igual a Terminated ou Completed.';
ALTER TABLE gold.recalls_por_mes ALTER COLUMN recalls_com_alerta_dq COMMENT 'Recalls sinalizados por alguma regra não bloqueante de Data Quality na Silver.';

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
-- MAGIC ## 2. Pergunta 2 — Severidade, Iniciativa e Intervalos de Tempo (`gold.recalls_por_classificacao_risco`)

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.recalls_por_classificacao_risco
COMMENT 'Distribuição de recalls por categoria e classificação de risco FDA, incluindo iniciativa regulatória e dias entre início do recall e emissão do relatório / encerramento.'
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

ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN categoria                    COMMENT 'Categoria regulatória OpenFDA (food, drug, device).';
ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN rotulo_categoria             COMMENT 'Nome da categoria em Português/BR.';
ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN classificacao_risco          COMMENT 'Severidade sanitária FDA (Class I, Class II, Class III, Not Yet Classified).';
ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN total_recalls                COMMENT 'Quantidade de recalls nesta categoria e classificação.';
ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN pct_na_categoria             COMMENT 'Participação percentual dentro da própria categoria (soma 100% por categoria).';
ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN recalls_voluntarios          COMMENT 'Recalls iniciados voluntariamente pela empresa.';
ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN recalls_mandatarios_fda      COMMENT 'Recalls determinados mandatoriamente pela FDA.';
ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN recalls_origem_nao_informada COMMENT 'Recalls sem origem_iniciativa informada no registro bruto (tratados na DQ-4).';
ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN recalls_em_aberto            COMMENT 'Recalls com status publicado pela FDA igual a Ongoing.';
ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN recalls_encerrados           COMMENT 'Recalls com status publicado pela FDA igual a Completed ou Terminated.';
ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN media_dias_ate_relatorio     COMMENT 'Média de dias entre o início do recall e a emissão do relatório oficial da FDA.';
ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN mediana_dias_ate_relatorio   COMMENT 'Mediana de dias entre o início do recall e a emissão do relatório oficial da FDA.';
ALTER TABLE gold.recalls_por_classificacao_risco ALTER COLUMN media_dias_ate_encerramento  COMMENT 'Média de dias entre o início do recall e a data de encerramento publicada pela FDA.';

-- COMMAND ----------

SELECT * FROM gold.recalls_por_classificacao_risco ORDER BY categoria, classificacao_risco;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Pergunta 3 — Localização da Empresa Responsável e Exposição Corporativa (`gold.recalls_por_geografia_e_empresas`)

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.recalls_por_geografia_e_empresas
COMMENT 'Localização da sede da empresa responsável (recalling_firm: país e estado) e exposição por empresa, mantendo soma exata contra silver.recalls. Não representa área de distribuição dos produtos.'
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

ALTER TABLE gold.recalls_por_geografia_e_empresas ALTER COLUMN categoria             COMMENT 'Categoria regulatória OpenFDA (food, drug, device).';
ALTER TABLE gold.recalls_por_geografia_e_empresas ALTER COLUMN rotulo_categoria      COMMENT 'Nome da categoria em Português/BR.';
ALTER TABLE gold.recalls_por_geografia_e_empresas ALTER COLUMN pais                  COMMENT 'País sede da empresa responsável pelo recall (recalling_firm).';
ALTER TABLE gold.recalls_por_geografia_e_empresas ALTER COLUMN estado_normalizado    COMMENT 'Estado/UF da sede da empresa nos EUA ou marcador Internacional / Não Informado.';
ALTER TABLE gold.recalls_por_geografia_e_empresas ALTER COLUMN eh_eua                COMMENT 'Indicador se a sede da empresa responsável está nos Estados Unidos.';
ALTER TABLE gold.recalls_por_geografia_e_empresas ALTER COLUMN empresa_responsavel   COMMENT 'Nome da empresa responsável pelo recall (recalling_firm).';
ALTER TABLE gold.recalls_por_geografia_e_empresas ALTER COLUMN total_recalls         COMMENT 'Total de itens de recall atribuídos à empresa/localidade da sede.';
ALTER TABLE gold.recalls_por_geografia_e_empresas ALTER COLUMN eventos_distintos     COMMENT 'Quantidade de eventos distintos (id_evento).';
ALTER TABLE gold.recalls_por_geografia_e_empresas ALTER COLUMN recalls_classe_1      COMMENT 'Quantidade de recalls críticos Class I.';
ALTER TABLE gold.recalls_por_geografia_e_empresas ALTER COLUMN recalls_em_aberto     COMMENT 'Recalls com status publicado pela FDA igual a Ongoing.';
ALTER TABLE gold.recalls_por_geografia_e_empresas ALTER COLUMN recalls_encerrados    COMMENT 'Recalls com status publicado pela FDA igual a Terminated ou Completed.';
ALTER TABLE gold.recalls_por_geografia_e_empresas ALTER COLUMN taxa_encerramento_pct COMMENT 'Percentual de recalls com status publicado Terminated ou Completed.';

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
-- MAGIC ## 4. Conferência Obrigatória e Bloqueante: Reconciliação Gold vs. Silver (`LEFT JOIN` + `assert_true`)
-- MAGIC
-- MAGIC A conferência parte explicitamente das **três categorias esperadas** (`food`, `drug`, `device`) com `LEFT JOIN` para que nenhuma categoria ausente seja ocultada. Se houver ausência ou qualquer divergência de contagem entre Silver e qualquer tabela Gold, `assert_true(...)` **interrompe o Job com erro explicativo** identificando a categoria e a camada afetadas.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW vw_reconciliacao_gold AS
WITH categorias_esperadas AS (
    SELECT 'food'   AS categoria
    UNION ALL
    SELECT 'drug'   AS categoria
    UNION ALL
    SELECT 'device' AS categoria
),
silver_base AS (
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
    c.categoria,
    coalesce(s.na_silver, 0)                   AS na_silver,
    coalesce(m.gold_por_mes, 0)                AS gold_por_mes,
    coalesce(r.gold_por_classificacao, 0)      AS gold_por_classificacao,
    coalesce(g.gold_por_geografia_empresas, 0) AS gold_por_geografia_empresas,
    (
        coalesce(s.na_silver, 0) > 0
        AND coalesce(s.na_silver, 0) = coalesce(m.gold_por_mes, 0)
        AND coalesce(s.na_silver, 0) = coalesce(r.gold_por_classificacao, 0)
        AND coalesce(s.na_silver, 0) = coalesce(g.gold_por_geografia_empresas, 0)
    ) AS todas_batem,
    concat(
        'categoria=', c.categoria,
        ' (silver=', coalesce(s.na_silver, 0),
        ', gold_mes=', coalesce(m.gold_por_mes, 0),
        ', gold_risco=', coalesce(r.gold_por_classificacao, 0),
        ', gold_geo=', coalesce(g.gold_por_geografia_empresas, 0), ')'
    ) AS detalhe_conferencia
FROM categorias_esperadas c
LEFT JOIN silver_base s ON c.categoria = s.categoria
LEFT JOIN g_mes       m ON c.categoria = m.categoria
LEFT JOIN g_risco     r ON c.categoria = r.categoria
LEFT JOIN g_geo       g ON c.categoria = g.categoria
ORDER BY c.categoria;

-- COMMAND ----------

SELECT
    categoria,
    na_silver,
    gold_por_mes,
    gold_por_classificacao,
    gold_por_geografia_empresas,
    todas_batem
FROM vw_reconciliacao_gold
ORDER BY categoria;

-- COMMAND ----------

-- Trava bloqueante: interrompe o Job se qualquer categoria estiver ausente ou divergir da Silver
SELECT
    assert_true(
        count(*) = 3 AND count_if(NOT todas_batem) = 0,
        concat(
            'FALHA DE RECONCILIAÇÃO GOLD vs SILVER! Divergência detectada em: ',
            coalesce(
                concat_ws(' | ', collect_list(CASE WHEN NOT todas_batem THEN detalhe_conferencia END)),
                'categorias incompletas'
            )
        )
    ) AS reconciliacao_gold_bloqueante_ok
FROM vw_reconciliacao_gold;
