from radar.texto import nome_coluna, nomes_colunas, sem_acentos


def test_sem_acentos():
    assert sem_acentos("Código Órgão Ação") == "Codigo Orgao Acao"


def test_nome_coluna():
    assert nome_coluna("Valor do Pagamento Convertido pra R$") == "valor_do_pagamento_convertido_pra_r"
    assert nome_coluna("ABRAGÊNCIA DA SANÇÃO") == "abragencia_da_sancao"
    assert nome_coluna("2026 - Valor") == "c_2026_valor"
    assert nome_coluna(" $$ ") == "coluna"


def test_nomes_colunas_unicos():
    assert nomes_colunas(["Código", "codigo", "CÓDIGO", "Nome"]) == ["codigo", "codigo_2", "codigo_3", "nome"]
