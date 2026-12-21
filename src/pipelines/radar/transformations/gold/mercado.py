"""Gold: tamanho e dinâmica do mercado público, e quem vende em cada segmento."""

from comum.catalogo import PROPRIEDADES_TABELA, esquema, gold, silver
from comum.dominios import coluna_esfera
from comum.segmentos import coluna_rotulo_segmento
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name=gold("mercado_publico_mensal"),
    table_properties=PROPRIEDADES_TABELA,
    schema=esquema("mercado_publico_mensal"),
    comment="Editais publicados e contratos assinados por mês, UF, esfera e segmento (PNCP): quantidade, valor, "
    "órgãos compradores e fornecedores distintos. Dimensiona o mercado e mostra a sazonalidade.",
    cluster_by=["mes", "uf"],
)
def gold_mercado_publico_mensal():
    editais = spark.read.table(silver("pncp_contratacoes")).select(
        F.lit("edital").alias("tipo"),
        F.trunc(F.to_date("data_publicacao_pncp"), "month").alias("mes"),
        "uf",
        "esfera_id",
        "segmento_principal",
        F.col("valor_estimado").alias("valor"),
        "orgao_cnpj",
        F.lit(None).cast("string").alias("fornecedor_cnpj"),
    )
    contratos = spark.read.table(silver("pncp_contratos")).select(
        F.lit("contrato").alias("tipo"),
        F.trunc("data_assinatura", "month").alias("mes"),
        "uf",
        "esfera_id",
        "segmento_principal",
        F.col("valor_global").alias("valor"),
        "orgao_cnpj",
        "fornecedor_cnpj",
    )
    return (
        editais.unionByName(contratos)
        .where(F.col("mes").isNotNull())
        .groupBy("tipo", "mes", "uf", "esfera_id", "segmento_principal")
        .agg(
            F.count(F.lit(1)).alias("quantidade"),
            F.sum("valor").alias("valor_total"),
            F.countDistinct("orgao_cnpj").alias("orgaos"),
            F.countDistinct("fornecedor_cnpj").alias("fornecedores"),
        )
        .withColumn("esfera", coluna_esfera(F.col("esfera_id")))
        .withColumn("segmento", coluna_rotulo_segmento(F.col("segmento_principal")))
    )


@dp.materialized_view(
    name=gold("afinidade_cnae_segmento"),
    table_properties=PROPRIEDADES_TABELA,
    schema=esquema("afinidade_cnae_segmento"),
    comment="Que atividades (CNAE do fornecedor) ganham contratos em cada segmento, nos últimos 24 meses, e a "
    "participação de cada uma. Mostra o perfil de quem vende ao governo — base para achar empresas "
    "parecidas que ainda não vendem.",
)
def gold_afinidade_cnae_segmento():
    hoje = F.current_date()
    por_cnae = (
        spark.read.table(gold("contratos"))
        .where(F.col("fornecedor_cnae").isNotNull() & (F.col("data_assinatura") >= F.add_months(hoje, -24)))
        .groupBy("segmento_principal", "segmento", "fornecedor_cnae", "fornecedor_cnae_descricao")
        .agg(
            F.countDistinct("fornecedor_cnpj").alias("fornecedores"),
            F.count(F.lit(1)).alias("contratos"),
            F.sum("valor_global").alias("valor_total"),
        )
    )
    segmento = Window.partitionBy("segmento_principal")
    return por_cnae.withColumn(
        "participacao_valor",
        F.round(F.try_divide(F.col("valor_total"), F.sum("valor_total").over(segmento)).cast("double"), 4),
    ).withColumn(
        "participacao_fornecedores",
        F.round(F.try_divide(F.col("fornecedores"), F.sum("fornecedores").over(segmento)).cast("double"), 4),
    )
