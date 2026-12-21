"""Gold: contratos públicos enriquecidos com o cadastro do fornecedor, e o perfil de cada fornecedor."""

from comum.catalogo import PROPRIEDADES_TABELA, esquema, gold, silver
from comum.dominios import coluna_esfera
from comum.segmentos import coluna_rotulo_segmento
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name=gold("contratos"),
    table_properties=PROPRIEDADES_TABELA,
    schema=esquema("contratos"),
    comment="Contratos do PNCP com dados do fornecedor (porte, CNAE, localização, Simples/MEI), vigência e "
    "dias para vencer. Base dos playbooks de crédito/garantia, contratos a vencer e inteligência competitiva.",
)
def gold_contratos():
    hoje = F.current_date()
    fornecedores = spark.read.table(gold("empresas")).select(
        F.col("cnpj").alias("fornecedor_cnpj"),
        F.col("razao_social").alias("fornecedor_razao_social"),
        F.col("porte_codigo").alias("fornecedor_porte_codigo"),
        F.col("porte").alias("fornecedor_porte"),
        F.col("capital_social").alias("fornecedor_capital_social"),
        F.col("cnae_principal").alias("fornecedor_cnae"),
        F.col("cnae_principal_descricao").alias("fornecedor_cnae_descricao"),
        F.col("uf").alias("fornecedor_uf"),
        F.col("municipio").alias("fornecedor_municipio"),
        F.col("opcao_simples").alias("fornecedor_simples"),
        F.col("opcao_mei").alias("fornecedor_mei"),
        F.col("data_inicio_atividade").alias("fornecedor_desde"),
    )
    return (
        spark.read.table(silver("pncp_contratos"))
        .join(fornecedores, "fornecedor_cnpj", "left")
        .withColumn("esfera", coluna_esfera(F.col("esfera_id")))
        .withColumn("segmento", coluna_rotulo_segmento(F.col("segmento_principal")))
        .withColumn("dias_para_vencer", F.datediff("data_vigencia_fim", hoje))
        .withColumn(
            "vigente",
            F.coalesce((F.col("data_vigencia_inicio") <= hoje) & (F.col("data_vigencia_fim") >= hoje), F.lit(False)),
        )
        .withColumn("duracao_meses", F.round(F.months_between("data_vigencia_fim", "data_vigencia_inicio"), 1))
        .drop("_sequencia")
    )


@dp.materialized_view(
    name=gold("fornecedores_governo"),
    table_properties=PROPRIEDADES_TABELA,
    schema=esquema("fornecedores_governo"),
    comment="Uma linha por empresa que vende ao governo: contratos no PNCP (24 meses), órgãos clientes, segmentos, "
    "pagamentos e empenhos federais (12 meses) e sanção vigente. Inteligência competitiva e prospecção B2B.",
)
def gold_fornecedores_governo():
    hoje = F.current_date()
    contratos = (
        spark.read.table(gold("contratos"))
        .where(F.col("fornecedor_cnpj").isNotNull() & (F.col("data_assinatura") >= F.add_months(hoje, -24)))
        .groupBy(F.col("fornecedor_cnpj").alias("cnpj"))
        .agg(
            F.count(F.lit(1)).alias("contratos_24m"),
            F.sum("valor_global").alias("valor_contratado_24m"),
            F.sum(F.when(F.col("data_assinatura") >= F.add_months(hoje, -12), F.col("valor_global"))).alias(
                "valor_contratado_12m"
            ),
            F.max("valor_global").alias("maior_contrato"),
            F.max("data_assinatura").alias("ultimo_contrato_em"),
            F.countDistinct("orgao_cnpj").alias("orgaos_clientes"),
            F.array_sort(F.collect_set("uf")).alias("ufs_orgaos"),
            F.array_sort(F.collect_set("segmento_principal")).alias("segmentos"),
            F.sum(F.col("vigente").cast("int")).alias("contratos_vigentes"),
            F.min(F.when(F.col("dias_para_vencer") >= 0, F.col("data_vigencia_fim"))).alias("proximo_vencimento"),
        )
    )
    pagamentos = (
        spark.read.table(silver("cgu_pagamentos"))
        .where(F.col("favorecido_cnpj").isNotNull() & (F.col("data_emissao") >= F.add_months(hoje, -12)))
        .groupBy(F.col("favorecido_cnpj").alias("cnpj"))
        .agg(
            F.sum("valor").alias("pagamentos_federais_12m"),
            F.count(F.lit(1)).alias("qtd_pagamentos_federais_12m"),
            F.max("data_emissao").alias("ultimo_pagamento_federal_em"),
        )
    )
    empenhos = (
        spark.read.table(silver("cgu_empenhos"))
        .where(F.col("favorecido_cnpj").isNotNull() & (F.col("data_emissao") >= F.add_months(hoje, -12)))
        .groupBy(F.col("favorecido_cnpj").alias("cnpj"))
        .agg(F.sum("valor").alias("empenhos_federais_12m"))
    )
    sancoes = (
        spark.read.table(gold("sancoes_vigentes"))
        .groupBy("cnpj")
        .agg(F.count(F.lit(1)).alias("sancoes_vigentes"), F.max("impede_contratar").alias("impedida_de_contratar"))
    )
    empresas = spark.read.table(gold("empresas")).select(
        "cnpj",
        "razao_social",
        "nome_fantasia",
        "porte",
        "capital_social",
        "opcao_simples",
        "opcao_mei",
        "cnae_principal",
        "cnae_principal_descricao",
        "uf",
        "municipio",
        "data_inicio_atividade",
    )

    chaves = contratos.select("cnpj").union(pagamentos.select("cnpj")).union(empenhos.select("cnpj")).distinct()
    return (
        chaves.join(empresas, "cnpj", "left")
        .join(contratos, "cnpj", "left")
        .join(pagamentos, "cnpj", "left")
        .join(empenhos, "cnpj", "left")
        .join(sancoes, "cnpj", "left")
        .withColumn("sancoes_vigentes", F.coalesce("sancoes_vigentes", F.lit(0)))
        .withColumn("impedida_de_contratar", F.coalesce("impedida_de_contratar", F.lit(False)))
    )
