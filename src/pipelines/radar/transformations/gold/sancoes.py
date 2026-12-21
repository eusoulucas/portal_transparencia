"""Gold: sanções vigentes hoje (CEIS + CNEP), usadas como filtro de risco nos leads."""

from comum.catalogo import PROPRIEDADES_TABELA, esquema, gold, silver
from comum.texto import normalizar
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name=gold("sancoes_vigentes"),
    table_properties=PROPRIEDADES_TABELA,
    schema=esquema("sancoes_vigentes"),
    comment="Sanções a empresas em vigor hoje (CEIS e CNEP). impede_contratar indica impedimento, suspensão, "
    "inidoneidade ou proibição — o que tira a empresa de licitações.",
)
def gold_sancoes_vigentes():
    hoje = F.current_date()
    atuais = (
        spark.read.table(silver("cgu_ceis"))
        .where(F.col("__END_AT").isNull())
        .unionByName(spark.read.table(silver("cgu_cnep")).where(F.col("__END_AT").isNull()))
        .drop("__START_AT", "__END_AT")
    )
    categoria = normalizar(F.coalesce(F.col("categoria_sancao"), F.lit("")))
    return (
        atuais.where(F.col("cnpj").isNotNull())
        .where(F.col("data_inicio_sancao").isNull() | (F.col("data_inicio_sancao") <= hoje))
        .where(F.col("data_fim_sancao").isNull() | (F.col("data_fim_sancao") >= hoje))
        .withColumn("impede_contratar", categoria.rlike("impedimento|inidone|suspens|proibic"))
    )
