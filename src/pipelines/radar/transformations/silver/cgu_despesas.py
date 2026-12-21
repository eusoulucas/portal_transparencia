"""Silver das despesas federais: empenhos e pagamentos a empresas e outros entes.

LGPD: linhas cujo favorecido é pessoa física (diárias, bolsas, auxílios) não entram na silver;
o produto trata de empresas. 'OUTRO' cobre unidades gestoras e códigos especiais da CGU.
"""

from comum.catalogo import bronze, silver
from comum.texto import campo, data_br, decimal_br, documento, limpo, tipo_pessoa
from pyspark import pipelines as dp
from pyspark.sql import functions as F

_ORGAO = [
    campo("codigo_orgao_superior").alias("codigo_orgao_superior"),
    limpo(campo("orgao_superior")).alias("orgao_superior"),
    campo("codigo_orgao").alias("codigo_orgao"),
    limpo(campo("orgao")).alias("orgao"),
    campo("codigo_unidade_gestora").alias("codigo_unidade_gestora"),
    limpo(campo("unidade_gestora")).alias("unidade_gestora"),
]
_NATUREZA = [
    limpo(campo("categoria_de_despesa")).alias("categoria_despesa"),
    limpo(campo("grupo_de_despesa")).alias("grupo_despesa"),
    limpo(campo("modalidade_de_aplicacao")).alias("modalidade_aplicacao"),
    limpo(campo("elemento_de_despesa")).alias("elemento_despesa"),
    limpo(campo("plano_orcamentario")).alias("plano_orcamentario"),
]


def _favorecido():
    codigo = campo("codigo_favorecido")
    tipo = tipo_pessoa(codigo)
    return tipo, [
        tipo.alias("favorecido_tipo"),
        F.when(tipo == "PJ", documento(codigo)).alias("favorecido_cnpj"),
        F.when(tipo == "OUTRO", documento(codigo)).alias("favorecido_codigo"),
        F.when(tipo != "PF", limpo(campo("favorecido"))).alias("favorecido_nome"),
        # A observação de pagamentos a pessoas físicas costuma trazer nomes; só guardamos a de PJ.
        F.when(tipo == "PJ", limpo(campo("observacao"))).alias("observacao"),
    ]


@dp.temporary_view(name="cgu_empenhos_tipados")
@dp.expect_all({"data_valida": "data_emissao IS NOT NULL", "valor_valido": "valor IS NOT NULL"})
def cgu_empenhos_tipados():
    tipo, favorecido = _favorecido()
    return (
        spark.readStream.table(bronze("cgu_despesas_empenho"))
        .where(tipo != "PF")
        .select(
            campo("codigo_empenho").alias("codigo_empenho"),
            data_br(campo("data_emissao")).alias("data_emissao"),
            limpo(campo("tipo_empenho")).alias("tipo_empenho"),
            limpo(campo("especie_empenho")).alias("especie_empenho"),
            *_ORGAO,
            *favorecido,
            *_NATUREZA,
            limpo(campo("modalidade_de_licitacao")).alias("modalidade_licitacao"),
            limpo(campo("processo")).alias("processo"),
            decimal_br(campo("valor_do_empenho_convertido_pra_r")).alias("valor"),
            campo("_dia_ref", "date").alias("dia_arquivo"),
            "_ingerido_em",
        )
    )


dp.create_streaming_table(
    name=silver("cgu_empenhos"),
    comment="Empenhos do governo federal (reserva de orçamento para um fornecedor) — sinal antecipado de pagamento.",
)
dp.create_auto_cdc_flow(
    target=silver("cgu_empenhos"),
    source="cgu_empenhos_tipados",
    keys=["codigo_empenho"],
    sequence_by="_ingerido_em",
    stored_as_scd_type=1,
)


@dp.temporary_view(name="cgu_pagamentos_tipados")
@dp.expect_all({"data_valida": "data_emissao IS NOT NULL", "valor_valido": "valor IS NOT NULL"})
def cgu_pagamentos_tipados():
    tipo, favorecido = _favorecido()
    return (
        spark.readStream.table(bronze("cgu_despesas_pagamento"))
        .where(tipo != "PF")
        .select(
            campo("codigo_pagamento").alias("codigo_pagamento"),
            data_br(campo("data_emissao")).alias("data_emissao"),
            limpo(campo("tipo_documento")).alias("tipo_documento"),
            limpo(campo("tipo_ob")).alias("tipo_ob"),
            *_ORGAO,
            *favorecido,
            *_NATUREZA,
            limpo(campo("processo")).alias("processo"),
            decimal_br(campo("valor_do_pagamento_convertido_pra_r")).alias("valor"),
            campo("_dia_ref", "date").alias("dia_arquivo"),
            "_ingerido_em",
        )
    )


dp.create_streaming_table(
    name=silver("cgu_pagamentos"),
    comment="Pagamentos do governo federal a empresas e outros entes (pessoas físicas excluídas).",
)
dp.create_auto_cdc_flow(
    target=silver("cgu_pagamentos"),
    source="cgu_pagamentos_tipados",
    keys=["codigo_pagamento"],
    sequence_by="_ingerido_em",
    stored_as_scd_type=1,
)
