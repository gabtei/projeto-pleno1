"""Utilitários de validação, derivação de caminhos, snapshots imutáveis e formatação pt-BR.

Este módulo concentra lógica pura e determinística (sem dependência do Spark)
para garantir testabilidade local com pytest, proteção contra injeção/path traversal,
controle de snapshots imutáveis na Landing e padronização de datas e valores no
formato brasileiro (pt-BR) nos relatórios.
"""

from __future__ import annotations

import calendar
import hashlib
import html
import json
import re
from datetime import date, datetime
from typing import Any

API_BASE_OPENFDA = "https://api.fda.gov"
LIMITE_MAXIMO_OPENFDA = 1000
ANO_MINIMO_VALIDO = 2004
ANO_MAXIMO_VALIDO = 2035

CATEGORIAS_OPENFDA: dict[str, dict[str, str]] = {
    "food": {
        "endpoint": f"{API_BASE_OPENFDA}/food/enforcement.json",
        "rotulo_pt": "Alimentos",
        "tipo_produto_fda": "Food",
    },
    "drug": {
        "endpoint": f"{API_BASE_OPENFDA}/drug/enforcement.json",
        "rotulo_pt": "Medicamentos",
        "tipo_produto_fda": "Drugs",
    },
    "device": {
        "endpoint": f"{API_BASE_OPENFDA}/device/enforcement.json",
        "rotulo_pt": "Dispositivos Médicos",
        "tipo_produto_fda": "Devices",
    },
}

MESES_ABREV_PT: dict[int, str] = {
    1: "Jan",
    2: "Fev",
    3: "Mar",
    4: "Abr",
    5: "Mai",
    6: "Jun",
    7: "Jul",
    8: "Ago",
    9: "Set",
    10: "Out",
    11: "Nov",
    12: "Dez",
}

REGEX_IDENTIFICADOR_UC = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")
REGEX_WAREHOUSE_ID = re.compile(r"^[a-zA-Z0-9_-]{4,64}$")


def validar_categoria(categoria: str) -> str:
    """Valida a categoria regulatória contra a allowlist oficial."""
    valor = str(categoria).strip().lower()
    if valor not in CATEGORIAS_OPENFDA:
        permitidas = ", ".join(sorted(CATEGORIAS_OPENFDA))
        raise ValueError(f"Categoria inválida: '{categoria}'. Valores permitidos: {permitidas}.")
    return valor


def validar_catalogo(catalogo: str) -> str:
    """Valida o nome do catálogo Unity Catalog contra injeção SQL e path traversal."""
    valor = str(catalogo).strip()
    if not REGEX_IDENTIFICADOR_UC.match(valor):
        raise ValueError(
            f"Nome de catálogo inválido: '{catalogo}'. "
            "Use apenas letras, números e underscore (começando por letra ou underscore)."
        )
    return valor


def validar_warehouse_id(warehouse_id: str) -> str:
    """Valida o identificador de SQL Warehouse antes de chamadas à CLI/API."""
    valor = str(warehouse_id).strip()
    if not REGEX_WAREHOUSE_ID.match(valor):
        raise ValueError(f"Warehouse ID inválido: '{warehouse_id}'.")
    return valor


def validar_ano(ano: str | int) -> int:
    """Valida o ano de extração como inteiro dentro de uma faixa plausível."""
    try:
        ano_int = int(str(ano).strip())
    except ValueError as exc:
        raise ValueError(f"Ano inválido: '{ano}'. Informe um número inteiro (ex.: 2025).") from exc

    if not (ANO_MINIMO_VALIDO <= ano_int <= ANO_MAXIMO_VALIDO):
        raise ValueError(
            f"Ano fora da faixa permitida ({ANO_MINIMO_VALIDO}..{ANO_MAXIMO_VALIDO}): {ano_int}."
        )
    return ano_int


def validar_sim_nao(valor: str, nome_parametro: str) -> bool:
    """Converte parâmetro textual ('sim'/'nao') em booleano estrito."""
    normalizado = str(valor).strip().lower()
    if normalizado in ("sim", "s", "true", "1"):
        return True
    if normalizado in ("nao", "não", "n", "false", "0"):
        return False
    raise ValueError(f"Valor inválido para '{nome_parametro}': '{valor}'. Utilize 'sim' ou 'nao'.")


def derivar_configuracao_categoria(catalogo: str, categoria: str) -> dict[str, str]:
    """Deriva endpoint, diretórios de volume e nomes de tabelas a partir da categoria."""
    cat = validar_categoria(categoria)
    cat_uc = validar_catalogo(catalogo)
    meta = CATEGORIAS_OPENFDA[cat]
    return {
        "categoria": cat,
        "catalogo": cat_uc,
        "rotulo_pt": meta["rotulo_pt"],
        "endpoint": meta["endpoint"],
        "landing_dir": f"/Volumes/{cat_uc}/bronze/landing/recalls/{cat}",
        "checkpoint_dir": f"/Volumes/{cat_uc}/bronze/checkpoints/recalls/{cat}",
        "tabela_bronze": f"{cat_uc}.bronze.{cat}_raw",
        "tabela_silver": f"{cat_uc}.silver.recalls",
    }


def calcular_janela_mensal(ano: int, mes: int) -> tuple[str, str]:
    """Retorna (inicio_yyyymmdd, fim_yyyymmdd) exatos para o mês, respeitando anos bissextos."""
    ano_valido = validar_ano(ano)
    if not (1 <= mes <= 12):
        raise ValueError(f"Mês inválido: {mes}. Utilize valores entre 1 e 12.")
    ultimo_dia = calendar.monthrange(ano_valido, mes)[1]
    return f"{ano_valido}{mes:02d}01", f"{ano_valido}{mes:02d}{ultimo_dia:02d}"


def montar_filtro_report_date(ano: int, mes: int) -> str:
    """Monta a expressão de filtro `search` para o campo report_date da OpenFDA."""
    inicio, fim = calcular_janela_mensal(ano, mes)
    return f"report_date:[{inicio} TO {fim}]"


def calcular_hash_payload(payload: dict[str, Any]) -> str:
    """Calcula hash SHA-256 canônico (12 hex chars) do conteúdo relevante da resposta OpenFDA.

    Ordena registros por `recall_number` e chaves em ordem alfabética para que
    diferenças de ordenação da API não gerem falsos snapshots novos, enquanto
    qualquer revisão real em um item gera um novo hash.
    """
    resultados = payload.get("results", [])
    ordenados = sorted(
        resultados,
        key=lambda item: (
            str(item.get("recall_number", "")),
            str(item.get("event_id", "")),
        ),
    )
    estrutura = {
        "last_updated": payload.get("meta", {}).get("last_updated"),
        "total": payload.get("meta", {}).get("results", {}).get("total"),
        "results": ordenados,
    }
    canonico = json.dumps(estrutura, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonico.encode("utf-8")).hexdigest()[:12]


def pasta_mensal_landing(landing_dir: str, ano: int, mes: int) -> str:
    """Gera o diretório particionado no estilo Hive (`ano=YYYY/mes=MM`)."""
    ano_valido = validar_ano(ano)
    if not (1 <= mes <= 12):
        raise ValueError(f"Mês inválido: {mes}. Utilize valores entre 1 e 12.")
    base = landing_dir.rstrip("/")
    return f"{base}/ano={ano_valido}/mes={mes:02d}"


def caminho_snapshot_landing(
    landing_dir: str,
    ano: int,
    mes: int,
    hash_payload: str,
    data_coleta: date | str | None = None,
) -> str:
    """Gera caminho imutável de snapshot mensal na Landing.

    Formato: `<landing_dir>/ano=YYYY/mes=MM/coleta=YYYY-MM-DD_<hash12>.json`
    """
    if not re.match(r"^[0-9a-f]{8,64}$", hash_payload):
        raise ValueError(f"Hash de payload inválido: '{hash_payload}'.")

    if data_coleta is None:
        coleta_str = date.today().isoformat()
    elif isinstance(data_coleta, date):
        coleta_str = data_coleta.isoformat()
    else:
        coleta_str = str(data_coleta).strip()
        datetime.strptime(coleta_str, "%Y-%m-%d")

    pasta = pasta_mensal_landing(landing_dir, ano, mes)
    return f"{pasta}/coleta={coleta_str}_{hash_payload}.json"


def snapshot_ja_existe(arquivos_existentes: list[str], hash_payload: str) -> bool:
    """Verifica se a pasta mensal já contém snapshot imutável com o mesmo hash de conteúdo."""
    sufixo = f"_{hash_payload}.json"
    return any(str(nome).endswith(sufixo) for nome in arquivos_existentes)


def caminho_arquivo_landing(landing_dir: str, ano: int, mes: int) -> str:
    """Alias compatível que retorna o caminho particionado `ano=YYYY/mes=MM.json`."""
    ano_valido = validar_ano(ano)
    if not (1 <= mes <= 12):
        raise ValueError(f"Mês inválido: {mes}. Utilize valores entre 1 e 12.")
    base = landing_dir.rstrip("/")
    return f"{base}/ano={ano_valido}/mes={mes:02d}.json"


def validar_payload_openfda(
    payload: dict[str, Any],
    limite_maximo: int = LIMITE_MAXIMO_OPENFDA,
) -> tuple[int, int]:
    """Confere integridade da resposta da API antes da gravação na Landing.

    Garante que não houve carga parcial nem truncamento silencioso acima do limite por chamada.
    Retorna `(total_informado_api, total_recebido)`.
    """
    if not isinstance(payload, dict):
        raise ValueError("Payload da API inválido: esperado objeto JSON (dict).")

    meta = payload.get("meta")
    if not isinstance(meta, dict) or not isinstance(meta.get("results"), dict):
        raise ValueError("Payload da API sem metadados 'meta.results'.")

    total_api = meta["results"].get("total")
    if not isinstance(total_api, int) or total_api < 0:
        raise ValueError(f"Campo 'meta.results.total' inválido: {total_api!r}.")

    if total_api > limite_maximo:
        raise ValueError(
            f"Fatia excede o limite seguro por requisição: total={total_api} > {limite_maximo}. "
            "Reduza a granularidade temporal antes de gravar."
        )

    resultados = payload.get("results")
    if not isinstance(resultados, list):
        raise ValueError("Payload da API sem lista válida em 'results'.")

    recebidos = len(resultados)
    if recebidos != total_api:
        raise ValueError(
            f"Divergência de contagem (possível carga parcial): "
            f"API informou total={total_api}, mas retornou {recebidos} registros."
        )

    return total_api, recebidos


# =============================================================================
# Formatação pt-BR para Relatórios e Camada de Apresentação
# =============================================================================


def formatar_data_br(valor: date | datetime | str | None) -> str:
    """Formata data em padrão brasileiro DD/MM/AAAA."""
    if valor is None:
        return "—"
    if isinstance(valor, datetime):
        return valor.strftime("%d/%m/%Y")
    if isinstance(valor, date):
        return valor.strftime("%d/%m/%Y")

    texto = str(valor).strip()
    if not texto:
        return "—"

    for formato in ("%Y-%m-%d", "%Y%m%d", "%d/%m/%Y", "%Y-%m-%dT%H:%M:%S"):
        try:
            dt = datetime.strptime(texto[:19], formato)
            return dt.strftime("%d/%m/%Y")
        except ValueError:
            continue
    return texto


def formatar_mes_ano_br(ano: int, mes: int) -> str:
    """Formata mês/ano abreviado em Português/BR (ex.: Jul/2025)."""
    if mes not in MESES_ABREV_PT:
        raise ValueError(f"Mês inválido: {mes}.")
    return f"{MESES_ABREV_PT[mes]}/{int(ano)}"


def formatar_inteiro_br(valor: int | float | None) -> str:
    """Formata número inteiro com separador de milhar em ponto (ex.: 5.290)."""
    if valor is None:
        return "—"
    inteiro = round(float(valor))
    return f"{inteiro:,}".replace(",", ".")


def formatar_decimal_br(valor: float | int | None, casas: int = 1) -> str:
    """Formata número decimal no padrão brasileiro (ex.: 1.234,5)."""
    if valor is None:
        return "—"
    formatado = f"{float(valor):,.{casas}f}"
    return formatado.replace(",", "_").replace(".", ",").replace("_", ".")


def formatar_pct_br(valor: float | int | None, casas: int = 1) -> str:
    """Formata percentual no padrão brasileiro (ex.: 47,8%)."""
    if valor is None:
        return "—"
    return f"{formatar_decimal_br(valor, casas=casas)}%"


# =============================================================================
# Sanitização de Segurança para Relatórios HTML
# =============================================================================


def escapar_html(texto: Any) -> str:
    """Escapa caracteres especiais HTML para prevenir XSS em relatórios gerados."""
    if texto is None:
        return "—"
    return html.escape(str(texto), quote=True)


def serializar_json_seguro_html(dados: Any) -> str:
    """Serializa dados para JSON seguro dentro de tags <script> em páginas HTML."""
    bruto = json.dumps(dados, ensure_ascii=False)
    return bruto.replace("</", "<\\/").replace("<!--", "<\\!--")
