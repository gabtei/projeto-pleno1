"""Testes unitários para validações, derivação de caminhos, conferência e formatação pt-BR."""

from datetime import date, datetime

import pytest

from src.openfda_utils import (
    calcular_hash_payload,
    calcular_janela_mensal,
    caminho_arquivo_landing,
    caminho_snapshot_landing,
    derivar_configuracao_categoria,
    escapar_html,
    formatar_data_br,
    formatar_decimal_br,
    formatar_inteiro_br,
    formatar_mes_ano_br,
    formatar_pct_br,
    montar_filtro_report_date,
    pasta_mensal_landing,
    serializar_json_seguro_html,
    snapshot_ja_existe,
    validar_ano,
    validar_catalogo,
    validar_categoria,
    validar_payload_openfda,
    validar_sim_nao,
    validar_warehouse_id,
)


class TestValidacoesSeguranca:
    def test_validar_categoria_allowlist(self):
        assert validar_categoria("food") == "food"
        assert validar_categoria("  DRUG ") == "drug"
        assert validar_categoria("Device") == "device"

    @pytest.mark.parametrize("invalida", ["", "../etc", "food; DROP TABLE", "cosmetics"])
    def test_validar_categoria_rejeita_valores_fora_allowlist(self, invalida):
        with pytest.raises(ValueError, match="Categoria inválida"):
            validar_categoria(invalida)

    def test_validar_catalogo_valido(self):
        assert validar_catalogo("regulacao_fda") == "regulacao_fda"
        assert validar_catalogo("workspace") == "workspace"

    @pytest.mark.parametrize("invalido", ["", "123cat", "cat; DROP", "cat/../../x", "a-b"])
    def test_validar_catalogo_rejeita_injection_e_path_traversal(self, invalido):
        with pytest.raises(ValueError, match="Nome de catálogo inválido"):
            validar_catalogo(invalido)

    def test_validar_ano_limites(self):
        assert validar_ano("2025") == 2025
        assert validar_ano(2024) == 2024
        with pytest.raises(ValueError):
            validar_ano("abc")
        with pytest.raises(ValueError):
            validar_ano(1999)
        with pytest.raises(ValueError):
            validar_ano(2099)

    def test_validar_sim_nao(self):
        assert validar_sim_nao("sim", "extrair") is True
        assert validar_sim_nao("SIM", "extrair") is True
        assert validar_sim_nao("nao", "extrair") is False
        assert validar_sim_nao("não", "extrair") is False
        with pytest.raises(ValueError):
            validar_sim_nao("talvez", "extrair")

    def test_validar_warehouse_id(self):
        assert validar_warehouse_id("bce0692d86624e5d") == "bce0692d86624e5d"
        with pytest.raises(ValueError):
            validar_warehouse_id("abc; rm -rf")
        with pytest.raises(ValueError):
            validar_warehouse_id("")


class TestDerivacaoEExtracao:
    def test_derivar_configuracao_categoria_isolamento(self):
        cfg_food = derivar_configuracao_categoria("regulacao_fda", "food")
        cfg_drug = derivar_configuracao_categoria("regulacao_fda", "drug")
        assert cfg_food["endpoint"] == "https://api.fda.gov/food/enforcement.json"
        assert cfg_food["landing_dir"] == "/Volumes/regulacao_fda/bronze/landing/recalls/food"
        assert (
            cfg_food["checkpoint_dir"] == "/Volumes/regulacao_fda/bronze/checkpoints/recalls/food"
        )
        assert cfg_food["tabela_bronze"] == "regulacao_fda.bronze.food_raw"
        assert cfg_food["tabela_silver"] == "regulacao_fda.silver.recalls"
        assert cfg_food["checkpoint_dir"] != cfg_drug["checkpoint_dir"]
        assert cfg_food["tabela_bronze"] != cfg_drug["tabela_bronze"]

    def test_calcular_janela_mensal_bissexto_e_comum(self):
        assert calcular_janela_mensal(2025, 2) == ("20250201", "20250228")
        assert calcular_janela_mensal(2024, 2) == ("20240201", "20240229")
        assert calcular_janela_mensal(2025, 7) == ("20250701", "20250731")
        assert calcular_janela_mensal(2025, 4) == ("20250401", "20250430")
        with pytest.raises(ValueError):
            calcular_janela_mensal(2025, 13)

    def test_montar_filtro_report_date(self):
        assert montar_filtro_report_date(2025, 1) == "report_date:[20250101 TO 20250131]"

    def test_caminho_arquivo_landing_deterministico(self):
        caminho = caminho_arquivo_landing(
            "/Volumes/regulacao_fda/bronze/landing/recalls/food/", 2025, 5
        )
        assert caminho == "/Volumes/regulacao_fda/bronze/landing/recalls/food/ano=2025/mes=05.json"

    def test_validar_payload_openfda_sucesso(self):
        payload = {"meta": {"results": {"total": 2}}, "results": [{"id": 1}, {"id": 2}]}
        assert validar_payload_openfda(payload) == (2, 2)

    def test_validar_payload_openfda_detecta_carga_parcial(self):
        payload = {"meta": {"results": {"total": 10}}, "results": [{"id": 1}]}
        with pytest.raises(ValueError, match="carga parcial"):
            validar_payload_openfda(payload)

    def test_validar_payload_openfda_detecta_limite_excedido(self):
        payload = {"meta": {"results": {"total": 1001}}, "results": []}
        with pytest.raises(ValueError, match="excede o limite seguro"):
            validar_payload_openfda(payload, limite_maximo=1000)

    def test_snapshots_imutaveis_e_deteccao_de_revisao(self):
        base = {
            "meta": {"last_updated": "2026-12-02", "results": {"total": 2}},
            "results": [
                {"recall_number": "H-0001-2025", "event_id": "10", "status": "Ongoing"},
                {"recall_number": "H-0002-2025", "event_id": "11", "status": "Terminated"},
            ],
        }
        mesma_em_outra_ordem = {
            "meta": {"last_updated": "2026-12-02", "results": {"total": 2}},
            "results": list(reversed(base["results"])),
        }
        revisada_mesma_data = {
            "meta": {"last_updated": "2026-12-02", "results": {"total": 2}},
            "results": [
                {"recall_number": "H-0001-2025", "event_id": "10", "status": "Terminated"},
                {"recall_number": "H-0002-2025", "event_id": "11", "status": "Terminated"},
            ],
        }

        h1 = calcular_hash_payload(base)
        h2 = calcular_hash_payload(mesma_em_outra_ordem)
        h3 = calcular_hash_payload(revisada_mesma_data)

        assert h1 == h2
        assert h1 != h3

        pasta = pasta_mensal_landing("/Volumes/regulacao_fda/bronze/landing/recalls/food", 2025, 7)
        assert pasta == "/Volumes/regulacao_fda/bronze/landing/recalls/food/ano=2025/mes=07"

        snap1 = caminho_snapshot_landing(
            "/Volumes/regulacao_fda/bronze/landing/recalls/food",
            2025,
            7,
            h1,
            data_coleta=date(2026, 12, 9),
        )
        assert snap1.endswith(f"/ano=2025/mes=07/coleta=2026-12-09_{h1}.json")
        assert snapshot_ja_existe([snap1], h1) is True
        assert snapshot_ja_existe([snap1], h3) is False


class TestFormatacaoBrESegurancaHtml:
    def test_formatar_data_br(self):
        assert formatar_data_br(date(2025, 7, 29)) == "29/07/2025"
        assert formatar_data_br(datetime(2026, 12, 2, 14, 30)) == "02/12/2026"
        assert formatar_data_br("2025-01-15") == "15/01/2025"
        assert formatar_data_br("20250606") == "06/06/2025"
        assert formatar_data_br(None) == "—"
        assert formatar_data_br("") == "—"

    def test_formatar_mes_ano_br(self):
        assert formatar_mes_ano_br(2025, 1) == "Jan/2025"
        assert formatar_mes_ano_br(2025, 12) == "Dez/2025"
        with pytest.raises(ValueError):
            formatar_mes_ano_br(2025, 0)

    def test_formatar_numeros_br(self):
        assert formatar_inteiro_br(5290) == "5.290"
        assert formatar_inteiro_br(0) == "0"
        assert formatar_inteiro_br(None) == "—"
        assert formatar_decimal_br(1234.56, casas=1) == "1.234,6"
        assert formatar_decimal_br(18.4, casas=1) == "18,4"
        assert formatar_pct_br(47.82, casas=1) == "47,8%"

    def test_seguranca_xss_html(self):
        assert escapar_html('<script>alert("x")</script>') == (
            "&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt;"
        )
        json_seguro = serializar_json_seguro_html({"empresa": "</script><img src=x>"})
        assert "</script>" not in json_seguro
        assert "<\\/script>" in json_seguro

    def test_gerador_relatorios_html_pt_br_e_anti_xss(self, tmp_path):
        import json

        from scripts.gerar_relatorios import gerar_todos_relatorios

        fixture = {
            "reconciliacao": [
                {
                    "categoria": "food",
                    "arquivos_bronze": "12",
                    "total_api": "10",
                    "total_bronze": "10",
                    "total_silver": "10",
                    "chaves_distintas": "10",
                    "eventos_distintos": "4",
                    "com_alerta_dq": "0",
                    "gold_por_mes": "10",
                    "gold_por_risco": "10",
                    "gold_por_geo": "10",
                    "reconciliacao_ok": "true",
                }
            ],
            "metadados_datas": [
                {
                    "menor_data_relatorio": "2025-01-01",
                    "maior_data_relatorio": "2025-12-31",
                    "menor_data_inicio": "2024-12-10",
                    "ultima_atualizacao_api": "2026-12-02",
                    "total_geral": "10",
                    "total_eventos_distintos": "4",
                    "total_classe_1": "5",
                    "total_em_aberto": "2",
                    "total_encerrados": "8",
                    "total_eua": "9",
                    "total_internacional": "1",
                }
            ],
            "dq_detalhado": [
                {
                    "categoria": "food",
                    "total_avaliado": "10",
                    "viol_dq1_chave": "0",
                    "viol_dq2_classificacao": "0",
                    "viol_dq3_datas": "0",
                    "viol_dq4_origem": "0",
                    "viol_dq5_estado_eua": "0",
                    "internacionais_sem_estado_ok": "1",
                    "iniciados_antes_2025_ok": "2",
                }
            ],
            "silver_history": [
                {
                    "version": "1",
                    "timestamp": "2026-12-09T15:00:00Z",
                    "operation": "MERGE",
                    "operationMetrics": json.dumps(
                        {
                            "numSourceRows": "10",
                            "numTargetRowsInserted": "0",
                            "numTargetRowsUpdated": "0",
                            "numTargetRowsDeleted": "0",
                            "numOutputRows": "0",
                        }
                    ),
                }
            ],
            "gold_por_mes": [
                {
                    "categoria": "food",
                    "rotulo_categoria": "Alimentos",
                    "ano_relatorio": "2025",
                    "mes_relatorio": "7",
                    "mes_referencia": "2025-07-01",
                    "total_recalls": "10",
                    "eventos_distintos": "4",
                    "recalls_classe_1": "5",
                    "pct_classe_1": "50.0",
                    "recalls_em_aberto": "2",
                    "recalls_encerrados": "8",
                    "recalls_com_alerta_dq": "0",
                }
            ],
            "gold_por_classificacao": [
                {
                    "categoria": "food",
                    "rotulo_categoria": "Alimentos",
                    "classificacao_risco": "Class I",
                    "total_recalls": "10",
                    "pct_na_categoria": "100.0",
                    "recalls_voluntarios": "10",
                    "recalls_mandatarios_fda": "0",
                    "recalls_origem_nao_informada": "0",
                    "recalls_em_aberto": "2",
                    "recalls_encerrados": "8",
                    "media_dias_ate_relatorio": "18.4",
                    "mediana_dias_ate_relatorio": "15.0",
                    "media_dias_ate_encerramento": "90.5",
                }
            ],
            "gold_top_estados": [
                {
                    "pais": "United States",
                    "estado_normalizado": "CA",
                    "eh_eua": "true",
                    "total_recalls": "9",
                    "recalls_classe_1": "5",
                    "recalls_encerrados": "8",
                    "taxa_encerramento_pct": "88.9",
                }
            ],
            "gold_top_empresas_classe1": [
                {
                    "rotulo_categoria": "Alimentos",
                    "categoria": "food",
                    "empresa_responsavel": "Empresa <script>alert(1)</script> Ltda",
                    "pais": "United States",
                    "estado_normalizado": "CA",
                    "total_recalls": "10",
                    "eventos_distintos": "4",
                    "recalls_classe_1": "5",
                    "recalls_em_aberto": "2",
                    "recalls_encerrados": "8",
                    "taxa_encerramento_pct": "80.0",
                }
            ],
        }
        entrada = tmp_path / "dados.json"
        entrada.write_text(json.dumps(fixture), encoding="utf-8")
        saida = tmp_path / "reports"

        gerados = gerar_todos_relatorios(entrada, saida)
        assert len(gerados) == 6
        html_04 = (saida / "04_concentracao_geografica_e_empresas.html").read_text(encoding="utf-8")
        assert "<script>alert(1)</script>" not in html_04
        assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html_04
        assert "01/01/2025" in html_04
        assert "80,0%" in html_04
