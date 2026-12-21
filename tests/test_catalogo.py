import re
from pathlib import Path

import pytest
from comum.catalogo import ESQUEMAS, POR_TABELA, comentario, esquema

GOLD = Path(__file__).parents[1] / "src" / "pipelines" / "radar" / "transformations" / "gold"


def _tabelas_gold() -> dict[str, str]:
    """Nome de cada tabela gold -> trecho do decorador que a declara."""
    tabelas = {}
    for arquivo in GOLD.glob("*.py"):
        codigo = arquivo.read_text(encoding="utf-8")
        for decorador in re.findall(r"@dp\.materialized_view\((.*?)\n\)", codigo, flags=re.S):
            nome = re.search(r'name=gold\("(\w+)"\)', decorador).group(1)
            tabelas[nome] = decorador
    return tabelas


def test_toda_gold_tem_esquema_documentado():
    tabelas = _tabelas_gold()
    assert tabelas, "nenhuma tabela gold encontrada"
    assert set(tabelas) == set(ESQUEMAS)
    for nome, decorador in tabelas.items():
        assert f'schema=esquema("{nome}")' in decorador, nome
        assert re.search(r'comment="[^"]{20,}', decorador), f"{nome} sem comentário de tabela"


@pytest.mark.parametrize("tabela", sorted(ESQUEMAS))
def test_toda_coluna_tem_comentario(tabela):
    colunas = [coluna for coluna, _ in ESQUEMAS[tabela]]
    assert len(colunas) == len(set(colunas)), "coluna repetida"
    for coluna in colunas:
        assert len(comentario(tabela, coluna)) >= 10, coluna


def test_comentarios_especificos_sao_de_colunas_que_existem():
    for tabela, comentarios in POR_TABELA.items():
        colunas = {coluna for coluna, _ in ESQUEMAS.get(tabela, [])}
        assert set(comentarios) <= colunas, (tabela, set(comentarios) - colunas)


def test_esquema_escapa_aspas():
    ddl = esquema("sinais")
    assert "`id_sinal` string COMMENT 'Identificador" in ddl
    for linha in ddl.split(",\n"):
        corpo = linha.split(" COMMENT '", 1)[1][:-1]
        assert re.search(r"(?<!\\)'", corpo) is None, linha


def test_nome_completo_vem_da_configuracao_do_pipeline(monkeypatch):
    from comum import catalogo

    conf = {"radar.catalogo": "radar_dev", "radar.schema_gold": "gold", "radar.schema_bronze": "bronze"}
    monkeypatch.setattr(catalogo, "_configuracao", lambda chave: conf.get(chave, ""))
    assert catalogo.gold("sinais") == "radar_dev.gold.sinais"
    assert catalogo.bronze("pncp_contratos") == "radar_dev.bronze.pncp_contratos"
    with pytest.raises(ValueError, match="radar.schema_silver"):
        catalogo.silver("pncp_contratos")
