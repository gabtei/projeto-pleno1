"""Exporta dados reais das tabelas Gold e Silver do Databricks para alimentar os relatórios HTML.

Uso:
    python scripts/exportar_gold_para_relatorios.py \
        --warehouse-id <SQL_WAREHOUSE_ID> \
        --profile <PERFIL_DATABRICKS> \
        --catalogo regulacao_fda \
        --saida local/dados_lakehouse.json

Em seguida, gere o portal e os 5 relatórios HTML interativos em pt-BR:
    python scripts/gerar_relatorios.py --entrada local/dados_lakehouse.json --saida reports
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

RAIZ_PROJETO = Path(__file__).resolve().parent.parent
if str(RAIZ_PROJETO) not in sys.path:
    sys.path.insert(0, str(RAIZ_PROJETO))

from src.openfda_utils import validar_catalogo, validar_warehouse_id  # noqa: E402

CONSULTAS_EXPORTACAO: dict[str, str] = {
    "reconciliacao": """
        WITH categorias_esperadas AS (
            SELECT 'food' AS categoria
            UNION ALL SELECT 'drug'
            UNION ALL SELECT 'device'
        ),
        bronze_ultimos AS (
            SELECT
                categoria,
                ano,
                mes,
                total_api_mes,
                total_bronze_mes,
                row_number() OVER (
                    PARTITION BY categoria, ano, mes
                    ORDER BY _coleta_em DESC, _ingerido_em DESC, _arquivo_origem DESC
                ) AS ordem_snapshot
            FROM (
                SELECT _categoria AS categoria, ano, mes,
                       meta.results.total AS total_api_mes, size(results) AS total_bronze_mes,
                       _coleta_em, _ingerido_em, _arquivo_origem
                FROM bronze.food_raw
                UNION ALL
                SELECT _categoria AS categoria, ano, mes,
                       meta.results.total AS total_api_mes, size(results) AS total_bronze_mes,
                       _coleta_em, _ingerido_em, _arquivo_origem
                FROM bronze.drug_raw
                UNION ALL
                SELECT _categoria AS categoria, ano, mes,
                       meta.results.total AS total_api_mes, size(results) AS total_bronze_mes,
                       _coleta_em, _ingerido_em, _arquivo_origem
                FROM bronze.device_raw
            )
        ),
        bronze_all AS (
            SELECT
                categoria,
                count(*) AS arquivos_bronze,
                sum(total_api_mes) AS total_api,
                sum(total_bronze_mes) AS total_bronze
            FROM bronze_ultimos
            WHERE ordem_snapshot = 1
            GROUP BY categoria
        ),
        silver_all AS (
            SELECT
                categoria,
                count(*) AS total_silver,
                count(DISTINCT numero_recall) AS chaves_distintas,
                count(DISTINCT id_evento) AS eventos_distintos,
                count_if(dq_flag_alerta) AS com_alerta_dq
            FROM silver.recalls
            GROUP BY categoria
        ),
        g_mes AS (
            SELECT categoria, sum(total_recalls) AS gold_por_mes
            FROM gold.recalls_por_mes
            GROUP BY categoria
        ),
        g_risco AS (
            SELECT categoria, sum(total_recalls) AS gold_por_risco
            FROM gold.recalls_por_classificacao_risco
            GROUP BY categoria
        ),
        g_geo AS (
            SELECT categoria, sum(total_recalls) AS gold_por_geo
            FROM gold.recalls_por_geografia_e_empresas
            GROUP BY categoria
        )
        SELECT
            c.categoria,
            coalesce(b.arquivos_bronze, 0) AS arquivos_bronze,
            coalesce(b.total_api, 0) AS total_api,
            coalesce(b.total_bronze, 0) AS total_bronze,
            coalesce(s.total_silver, 0) AS total_silver,
            coalesce(s.chaves_distintas, 0) AS chaves_distintas,
            coalesce(s.eventos_distintos, 0) AS eventos_distintos,
            coalesce(s.com_alerta_dq, 0) AS com_alerta_dq,
            coalesce(m.gold_por_mes, 0) AS gold_por_mes,
            coalesce(r.gold_por_risco, 0) AS gold_por_risco,
            coalesce(g.gold_por_geo, 0) AS gold_por_geo,
            (
                coalesce(b.total_api, 0) > 0
                AND coalesce(b.total_api, 0) = coalesce(b.total_bronze, 0)
                AND coalesce(b.total_bronze, 0) = coalesce(s.total_silver, 0)
                AND coalesce(s.total_silver, 0) = coalesce(m.gold_por_mes, 0)
                AND coalesce(s.total_silver, 0) = coalesce(r.gold_por_risco, 0)
                AND coalesce(s.total_silver, 0) = coalesce(g.gold_por_geo, 0)
            ) AS reconciliacao_ok
        FROM categorias_esperadas c
        LEFT JOIN bronze_all b ON c.categoria = b.categoria
        LEFT JOIN silver_all s ON c.categoria = s.categoria
        LEFT JOIN g_mes m ON c.categoria = m.categoria
        LEFT JOIN g_risco r ON c.categoria = r.categoria
        LEFT JOIN g_geo g ON c.categoria = g.categoria
        ORDER BY c.categoria
    """,
    "metadados_datas": """
        SELECT
            min(data_relatorio) AS menor_data_relatorio,
            max(data_relatorio) AS maior_data_relatorio,
            min(data_inicio_recall) AS menor_data_inicio,
            max(data_atualizacao_api) AS ultima_atualizacao_api,
            count(*) AS total_geral,
            count(DISTINCT id_evento) AS total_eventos_distintos,
            count_if(classificacao_risco = 'Class I') AS total_classe_1,
            count_if(status_recall = 'Ongoing') AS total_em_aberto,
            count_if(status_recall IN ('Terminated', 'Completed')) AS total_encerrados,
            count_if(eh_eua) AS total_eua,
            count_if(NOT eh_eua) AS total_internacional
        FROM silver.recalls
    """,
    "dq_detalhado": """
        SELECT
            categoria,
            count(*) AS total_avaliado,
            count_if(numero_recall IS NULL OR trim(numero_recall) = '') AS viol_dq1_chave,
            count_if(
                classificacao_risco IS NULL
                OR classificacao_risco NOT IN (
                    'Class I', 'Class II', 'Class III', 'Not Yet Classified'
                )
            ) AS viol_dq2_classificacao,
            count_if(dq_motivos_alerta LIKE '%DQ-3%') AS viol_dq3_datas,
            count_if(dq_motivos_alerta LIKE '%DQ-4%') AS viol_dq4_origem,
            count_if(dq_motivos_alerta LIKE '%DQ-5%') AS viol_dq5_estado_eua,
            count_if((NOT eh_eua) AND estado IS NULL) AS internacionais_sem_estado_ok,
            count_if(year(data_inicio_recall) < 2025) AS iniciados_antes_2025_ok
        FROM silver.recalls
        GROUP BY categoria
        ORDER BY categoria
    """,
    "silver_history": """
        SELECT version, timestamp, operation, operationMetrics
        FROM (DESCRIBE HISTORY silver.recalls)
        ORDER BY version ASC
    """,
    "gold_por_mes": """
        SELECT
            categoria, rotulo_categoria, ano_relatorio, mes_relatorio, mes_referencia,
            total_recalls, eventos_distintos, recalls_classe_1, pct_classe_1,
            recalls_em_aberto, recalls_encerrados, recalls_com_alerta_dq
        FROM gold.recalls_por_mes
        ORDER BY ano_relatorio, mes_relatorio, categoria
    """,
    "gold_por_classificacao": """
        SELECT
            categoria, rotulo_categoria, classificacao_risco, total_recalls, pct_na_categoria,
            recalls_voluntarios, recalls_mandatarios_fda, recalls_origem_nao_informada,
            recalls_em_aberto, recalls_encerrados, media_dias_ate_relatorio,
            mediana_dias_ate_relatorio, media_dias_ate_encerramento
        FROM gold.recalls_por_classificacao_risco
        ORDER BY categoria, classificacao_risco
    """,
    "gold_top_estados": """
        SELECT
            pais,
            estado_normalizado,
            eh_eua,
            sum(total_recalls) AS total_recalls,
            sum(recalls_classe_1) AS recalls_classe_1,
            sum(recalls_encerrados) AS recalls_encerrados,
            round(
                100.0 * sum(recalls_encerrados) / sum(total_recalls), 1
            ) AS taxa_encerramento_pct
        FROM gold.recalls_por_geografia_e_empresas
        GROUP BY pais, estado_normalizado, eh_eua
        ORDER BY total_recalls DESC
        LIMIT 15
    """,
    "gold_top_empresas_classe1": """
        SELECT
            rotulo_categoria, categoria, empresa_responsavel, pais, estado_normalizado,
            total_recalls, eventos_distintos, recalls_classe_1, recalls_em_aberto,
            recalls_encerrados, taxa_encerramento_pct
        FROM gold.recalls_por_geografia_e_empresas
        ORDER BY recalls_classe_1 DESC, total_recalls DESC
        LIMIT 15
    """,
}


def localizar_databricks_cli() -> str:
    """Resolve o caminho absoluto do binário da Databricks CLI."""
    binario = shutil.which("databricks")
    if binario is None:
        raise FileNotFoundError(
            "Databricks CLI não encontrada no PATH. Instale em https://docs.databricks.com/dev-tools/cli/"
        )
    return binario


def executar_sql_databricks(
    statement: str,
    warehouse_id: str,
    profile: str,
    catalogo: str,
) -> list[dict[str, Any]]:
    """Executa consulta SQL no Databricks SQL Warehouse via CLI autenticada."""
    wh_id = validar_warehouse_id(warehouse_id)
    cat = validar_catalogo(catalogo)
    cli = localizar_databricks_cli()

    payload = json.dumps(
        {
            "warehouse_id": wh_id,
            "catalog": cat,
            "statement": statement,
            "wait_timeout": "50s",
            "disposition": "INLINE",
            "format": "JSON_ARRAY",
        }
    )
    proc = subprocess.run(  # noqa: S603
        [cli, "api", "post", "/api/2.0/sql/statements", "-p", profile, "--json", payload],
        capture_output=True,
        text=True,
        check=True,
    )
    res = json.loads(proc.stdout)
    stmt_id = res["statement_id"]
    state = res["status"]["state"]

    while state in ("PENDING", "RUNNING"):
        time.sleep(2)
        poll = subprocess.run(  # noqa: S603
            [cli, "api", "get", f"/api/2.0/sql/statements/{stmt_id}", "-p", profile],
            capture_output=True,
            text=True,
            check=True,
        )
        res = json.loads(poll.stdout)
        state = res["status"]["state"]

    if state != "SUCCEEDED":
        raise RuntimeError(f"Consulta SQL falhou ({state}): {res}")

    colunas = [c["name"] for c in res["manifest"]["schema"]["columns"]]
    linhas = res.get("result", {}).get("data_array", [])
    return [dict(zip(colunas, linha, strict=False)) for linha in linhas]


def exportar_dados_lakehouse(
    warehouse_id: str,
    profile: str,
    catalogo: str,
    caminho_saida: Path,
) -> dict[str, list[dict[str, Any]]]:
    """Executa todas as consultas de exportação e grava o JSON consolidado."""
    cat = validar_catalogo(catalogo)
    resultado: dict[str, list[dict[str, Any]]] = {}
    for nome, sql in CONSULTAS_EXPORTACAO.items():
        print(f"Consultando '{nome}' no catálogo '{cat}'...")
        resultado[nome] = executar_sql_databricks(sql, warehouse_id, profile, cat)
        print(f"  ✓ {len(resultado[nome])} registro(s)")

    caminho_saida.parent.mkdir(parents=True, exist_ok=True)
    caminho_saida.write_text(json.dumps(resultado, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"✓ Exportação concluída em {caminho_saida}")
    return resultado


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Exporta consultas da Gold/Silver no Databricks para JSON dos relatórios HTML."
    )
    parser.add_argument(
        "--warehouse-id", required=True, help="ID do SQL Warehouse (databricks warehouses list)."
    )
    parser.add_argument("--profile", required=True, help="Perfil configurado na Databricks CLI.")
    parser.add_argument(
        "--catalogo",
        default="regulacao_fda",
        help="Catálogo no Unity Catalog (padrão: regulacao_fda).",
    )
    parser.add_argument(
        "--saida",
        type=Path,
        default=Path("local/dados_lakehouse.json"),
        help="Caminho do JSON de saída (padrão: local/dados_lakehouse.json).",
    )
    args = parser.parse_args()
    exportar_dados_lakehouse(args.warehouse_id, args.profile, args.catalogo, args.saida)


if __name__ == "__main__":
    main()
