"""Gold: feed de sinais — eventos públicos recentes que indicam uma necessidade de compra.

Uma linha por evento (empresa × tipo × data), com título e detalhe em português e a fonte para
conferência. É o produto DaaS: cada cliente assina os tipos que interessam ao seu negócio e
recebe só os eventos novos (id_sinal ainda não entregue). gold.tipos_de_sinal descreve cada tipo.
"""

from functools import reduce

from comum.catalogo import PROPRIEDADES_TABELA, esquema, gold, silver
from comum.texto import formato_reais
from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

TIPOS_DE_SINAL = {
    "CONTRATO_ASSINADO": (
        "Assinou contrato com órgão público nos últimos 180 dias (PNCP).",
        "Bancos e fintechs (capital de giro, antecipação de recebíveis), seguradoras e corretoras "
        "(seguro-garantia), fornecedores de insumos do segmento.",
    ),
    "CONTRATO_A_VENCER": (
        "Contrato público da empresa vence em até 180 dias (PNCP).",
        "Concorrentes do segmento (preparar proposta), consultorias de licitação, seguradoras (renovação).",
    ),
    "PAGAMENTO_FEDERAL": (
        "Recebeu pagamentos do governo federal nos últimos 90 dias (CGU).",
        "Bancos e fintechs (crédito, gestão de caixa), fornecedores B2B.",
    ),
    "EMPENHO_FEDERAL": (
        "O governo federal reservou orçamento para pagar a empresa nos últimos 90 dias (CGU): pagamento a caminho.",
        "Fintechs e FIDCs de antecipação de recebíveis, bancos.",
    ),
    "SANCAO_VIGENTE": (
        "Sanção vigente no CEIS ou no CNEP (CGU).",
        "Compliance e due diligence de fornecedores, análise de crédito.",
    ),
    "EMPRESA_ABERTA": (
        "Empresa aberta nos últimos 90 dias (Receita Federal).",
        "Contabilidades, bancos (conta PJ), maquininhas, software de gestão, certificado digital, seguros.",
    ),
    "EXCLUIDA_DO_SIMPLES": (
        "Excluída do Simples Nacional nos últimos 90 dias, ou com exclusão já agendada (Receita Federal).",
        "Contabilidades, consultoria e software tributário.",
    ),
    "DESENQUADRADA_DO_MEI": (
        "Deixou de ser MEI nos últimos 90 dias (Receita Federal): a empresa cresceu.",
        "Contabilidades, bancos, software de gestão e emissão de notas.",
    ),
}


def _sinal(df: DataFrame, tipo: str, *, data, titulo, detalhe, fonte: str, referencia, valor=None, link=None):
    assert tipo in TIPOS_DE_SINAL, tipo
    nulo = F.lit(None)
    return df.select(
        F.col("cnpj"),
        F.lit(tipo).alias("tipo_sinal"),
        data.cast("date").alias("data_sinal"),
        (nulo if valor is None else valor).cast("decimal(18,2)").alias("valor"),
        titulo.cast("string").alias("titulo"),
        detalhe.cast("string").alias("detalhe"),
        F.lit(fonte).alias("fonte"),
        referencia.cast("string").alias("referencia"),
        (nulo if link is None else link).cast("string").alias("link"),
    )


def _contratos(hoje):
    contratos = (
        spark.read.table(gold("contratos"))
        .where(F.col("fornecedor_cnpj").isNotNull())
        .withColumnRenamed("fornecedor_cnpj", "cnpj")
    )
    valor = F.coalesce(formato_reais(F.col("valor_global")), F.lit("valor não informado"))
    assinados = _sinal(
        contratos.where(F.col("data_assinatura") >= F.date_sub(hoje, 180)),
        "CONTRATO_ASSINADO",
        data=F.col("data_assinatura"),
        valor=F.col("valor_global"),
        titulo=F.concat_ws(" ", F.lit("Contrato de"), valor, F.lit("com"), F.col("orgao_nome")),
        detalhe=F.col("objeto"),
        fonte="PNCP",
        referencia=F.col("numero_controle_pncp"),
        link=F.col("link_pncp"),
    )
    a_vencer = _sinal(
        contratos.where(F.col("dias_para_vencer").between(0, 180)),
        "CONTRATO_A_VENCER",
        data=F.col("data_vigencia_fim"),
        valor=F.col("valor_global"),
        titulo=F.concat_ws(
            " ",
            F.lit("Contrato de"),
            valor,
            F.lit("com"),
            F.col("orgao_nome"),
            F.lit("vence em"),
            F.date_format("data_vigencia_fim", "dd/MM/yyyy"),
        ),
        detalhe=F.col("objeto"),
        fonte="PNCP",
        referencia=F.col("numero_controle_pncp"),
        link=F.col("link_pncp"),
    )
    return [assinados, a_vencer]


def _despesas(hoje, tabela: str, tipo: str, antes: str, depois: str):
    por_dia = (
        spark.read.table(tabela)
        .where(F.col("favorecido_cnpj").isNotNull() & (F.col("data_emissao") >= F.date_sub(hoje, 90)))
        .groupBy(F.col("favorecido_cnpj").alias("cnpj"), "data_emissao")
        .agg(F.sum("valor").alias("valor"), F.array_sort(F.collect_set("orgao")).alias("orgaos"))
        .where(F.col("valor") > 0)  # estornos e anulações vêm negativos
    )
    return _sinal(
        por_dia,
        tipo,
        data=F.col("data_emissao"),
        valor=F.col("valor"),
        titulo=F.concat_ws(" ", F.lit(antes), formato_reais(F.col("valor")), F.lit(depois)),
        detalhe=F.concat(F.lit("Órgãos: "), F.array_join(F.slice("orgaos", 1, 3), ", ")),
        fonte="CGU",
        referencia=F.concat_ws("|", F.col("cnpj"), F.col("data_emissao").cast("string")),
    )


def _sancoes():
    return _sinal(
        spark.read.table(gold("sancoes_vigentes")),
        "SANCAO_VIGENTE",
        data=F.coalesce(F.col("data_inicio_sancao"), F.col("data_publicacao")),
        valor=F.col("valor_multa"),
        titulo=F.concat_ws(": ", F.col("cadastro"), F.col("categoria_sancao")),
        detalhe=F.concat_ws(" — ", F.col("orgao_sancionador"), F.col("fundamentacao_legal")),
        fonte="CGU",
        referencia=F.col("codigo_sancao"),
    )


def _receita(hoje):
    empresas = spark.read.table(gold("empresas"))
    abertas = _sinal(
        empresas.where(F.col("matriz") & (F.col("data_inicio_atividade") >= F.date_sub(hoje, 90))),
        "EMPRESA_ABERTA",
        data=F.col("data_inicio_atividade"),
        valor=F.col("capital_social"),
        titulo=F.concat_ws(
            " ", F.lit("Nova empresa:"), F.coalesce(F.col("cnae_principal_descricao"), F.col("cnae_principal"))
        ),
        detalhe=F.concat_ws(
            " — ",
            F.col("porte"),
            F.col("natureza_juridica_descricao"),
            F.concat_ws("/", F.col("municipio"), F.col("uf")),
        ),
        fonte="Receita Federal",
        referencia=F.col("cnpj"),
    )
    simples = spark.read.table(silver("cnpj_simples")).join(
        empresas.where(F.col("matriz")).select("cnpj", "cnpj_basico"), "cnpj_basico"
    )
    excluidas = _sinal(
        simples.where(F.col("data_exclusao_simples") >= F.date_sub(hoje, 90)),
        "EXCLUIDA_DO_SIMPLES",
        data=F.col("data_exclusao_simples"),
        titulo=F.lit("Saiu do Simples Nacional"),
        detalhe=F.lit("Muda o regime de tributação: demanda de contabilidade e planejamento tributário."),
        fonte="Receita Federal",
        referencia=F.col("cnpj_basico"),
    )
    ex_mei = _sinal(
        simples.where(F.col("data_exclusao_mei") >= F.date_sub(hoje, 90)),
        "DESENQUADRADA_DO_MEI",
        data=F.col("data_exclusao_mei"),
        titulo=F.lit("Deixou de ser MEI"),
        detalhe=F.lit("A empresa cresceu além do limite do MEI: passa a precisar de contador e de gestão fiscal."),
        fonte="Receita Federal",
        referencia=F.col("cnpj_basico"),
    )
    return [abertas, excluidas, ex_mei]


@dp.materialized_view(
    name=gold("tipos_de_sinal"),
    table_properties=PROPRIEDADES_TABELA,
    schema=esquema("tipos_de_sinal"),
    comment="Catálogo dos tipos de sinal de gold.sinais: o que cada um significa e quem costuma comprá-lo.",
)
def gold_tipos_de_sinal():
    linhas = [(tipo, descricao, compradores) for tipo, (descricao, compradores) in TIPOS_DE_SINAL.items()]
    return spark.createDataFrame(linhas, "tipo_sinal string, descricao string, quem_compra string")


@dp.materialized_view(
    name=gold("sinais"),
    table_properties=PROPRIEDADES_TABELA,
    schema=esquema("sinais"),
    comment="Feed de sinais por empresa (CNPJ): contratos assinados e a vencer, pagamentos e empenhos federais, "
    "sanções, empresas abertas e mudanças de regime (Simples/MEI). id_sinal identifica cada evento para "
    "entrega incremental. Tipos descritos em gold.tipos_de_sinal.",
    cluster_by=["data_sinal", "tipo_sinal"],
)
@dp.expect_or_drop("tem_cnpj", "cnpj IS NOT NULL")
@dp.expect("tem_data", "data_sinal IS NOT NULL")
def gold_sinais():
    hoje = F.current_date()
    partes = [
        *_contratos(hoje),
        _despesas(hoje, silver("cgu_pagamentos"), "PAGAMENTO_FEDERAL", "Recebeu", "do governo federal"),
        _despesas(
            hoje,
            silver("cgu_empenhos"),
            "EMPENHO_FEDERAL",
            "Governo federal empenhou",
            "a favor da empresa (pagamento a caminho)",
        ),
        _sancoes(),
        *_receita(hoje),
    ]
    empresas = spark.read.table(gold("empresas")).select(
        "cnpj", "razao_social", "porte", "cnae_principal", "uf", "municipio"
    )
    return (
        reduce(DataFrame.unionByName, partes)
        .join(empresas, "cnpj", "left")
        .withColumn(
            "id_sinal",
            F.sha2(
                F.concat_ws(
                    "|", F.col("tipo_sinal"), F.col("cnpj"), F.col("referencia"), F.col("data_sinal").cast("string")
                ),
                256,
            ),
        )
    )
