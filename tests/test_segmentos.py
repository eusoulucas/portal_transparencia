import pytest
from comum.segmentos import OUTROS, ROTULOS, SEGMENTOS, classificar, principal


@pytest.mark.parametrize(
    ("objeto", "esperado"),
    [
        ("Contratação de empresa para pavimentação asfáltica de vias urbanas", "obras_engenharia"),
        ("Aquisição de medicamentos para a farmácia básica municipal", "saude"),
        ("Locação de imóvel para funcionamento do CRAS", "locacao_imoveis"),
        ("Aquisição de gêneros alimentícios para a merenda escolar", "alimentacao"),
        ("Prestação de serviços de vigilância armada", "seguranca"),
        ("Aquisição de notebooks e computadores", "ti_telecom"),
        ("Serviços de limpeza e conservação predial", "limpeza_facilities"),
        ("Fornecimento de combustível (gasolina e diesel) para a frota", "veiculos_combustiveis"),
        ("Registro de preços para material de expediente", "material_escritorio"),
        ("Contratação de show artístico para evento de Natal", "eventos_comunicacao"),
        # Falsos positivos já vistos: palavra dentro de outra, ou o nome do órgão citado no objeto
        ("Fornecimento de cimento e areia", "materiais_construcao"),
        ("Fornecimento de fonte de alimentação para computadores", "ti_telecom"),
        ("Aquisição de material de expediente para a Secretaria Municipal de Saúde", "material_escritorio"),
        ("Implantação de sistema de abastecimento de água", "saneamento_residuos"),
    ],
)
def test_segmento_principal(objeto, esperado):
    assert principal(objeto) == esperado


def test_guarda_todos_os_segmentos_na_ordem_de_prioridade():
    assert classificar("Reforma da escola com fornecimento de material de construção") == [
        "obras_engenharia",
        "materiais_construcao",
        "educacao",
    ]


def test_texto_vazio_ou_sem_palavra_chave():
    assert classificar(None) == []
    assert principal("") == OUTROS
    assert principal("Objeto genérico sem palavra-chave") == OUTROS


def test_rotulos_cobrem_todos_os_segmentos():
    assert set(ROTULOS) == {s.codigo for s in SEGMENTOS} | {OUTROS}
