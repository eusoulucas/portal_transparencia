"""Gold: cadastro atual das empresas ativas, já com descrições — a dimensão central do produto."""

from comum.catalogo import PROPRIEDADES_TABELA, esquema, gold, silver
from pyspark import pipelines as dp
from pyspark.sql import functions as F

PORTES = {"00": "Não informado", "01": "Microempresa", "03": "Empresa de pequeno porte", "05": "Demais"}
NATUREZA_EMPRESARIO_INDIVIDUAL = "2135"
# MEI antigo e empresário individual costumam ter o CPF do titular na razão social ("MARIA DA SILVA 12345678901").
CPF_NA_RAZAO_SOCIAL = r"\s*\b\d{3}\.?\d{3}\.?\d{3}-?\d{2}\b"


@dp.materialized_view(
    name=gold("empresas"),
    table_properties=PROPRIEDADES_TABELA,
    schema=esquema("empresas"),
    comment="Estabelecimentos ativos na Receita Federal com razão social, porte, Simples/MEI, CNAE e endereço. "
    "contato_pessoa_fisica=true (MEI ou empresário individual): e-mail e telefone são da pessoa e não "
    "devem ser expostos em listas de leads sem base legal (ver docs/lgpd.md).",
    cluster_by=["uf", "cnae_principal"],
)
@dp.expect("cnpj_com_14_posicoes", "length(cnpj) = 14")
@dp.expect("tem_razao_social", "razao_social IS NOT NULL")
def gold_empresas():
    estabelecimentos = (
        spark.read.table(silver("cnpj_estabelecimentos")).where(
            F.col("__END_AT").isNull() & (F.col("situacao_cadastral") == "02")
        )  # 02 = ATIVA
    )
    empresas = spark.read.table(silver("cnpj_empresas"))
    simples = spark.read.table(silver("cnpj_simples"))
    cnaes = spark.read.table(silver("cnpj_cnaes")).select(
        F.col("codigo").alias("cnae_principal"), F.col("descricao").alias("cnae_principal_descricao")
    )
    naturezas = spark.read.table(silver("cnpj_naturezas")).select(
        F.col("codigo").alias("natureza_juridica"), F.col("descricao").alias("natureza_juridica_descricao")
    )
    municipios = spark.read.table(silver("cnpj_municipios")).select(
        F.col("codigo").alias("municipio_codigo"), F.col("descricao").alias("municipio")
    )
    portes = spark.createDataFrame(list(PORTES.items()), "porte_codigo string, porte string")

    base = (
        estabelecimentos.join(empresas, "cnpj_basico", "left")
        .join(simples, "cnpj_basico", "left")
        .join(F.broadcast(cnaes), "cnae_principal", "left")
        .join(F.broadcast(naturezas), "natureza_juridica", "left")
        .join(F.broadcast(municipios), "municipio_codigo", "left")
        .join(F.broadcast(portes), "porte_codigo", "left")
    )
    endereco = F.concat_ws(" ", "tipo_logradouro", "logradouro", "numero", "complemento")
    # Sem natureza jurídica conhecida, tratamos como pessoa física: na dúvida, o contato não sai.
    pessoa_fisica = F.coalesce(
        (F.col("natureza_juridica") == NATUREZA_EMPRESARIO_INDIVIDUAL) | F.coalesce("opcao_mei", F.lit(False)),
        F.lit(True),
    )
    razao_social = F.when(pessoa_fisica, F.trim(F.regexp_replace("razao_social", CPF_NA_RAZAO_SOCIAL, ""))).otherwise(
        F.col("razao_social")
    )
    return base.select(
        "cnpj",
        "cnpj_basico",
        "matriz",
        razao_social.alias("razao_social"),
        "nome_fantasia",
        "natureza_juridica",
        "natureza_juridica_descricao",
        "porte_codigo",
        F.coalesce("porte", F.lit("Não informado")).alias("porte"),
        "capital_social",
        F.coalesce("opcao_simples", F.lit(False)).alias("opcao_simples"),
        F.coalesce("opcao_mei", F.lit(False)).alias("opcao_mei"),
        "data_inicio_atividade",
        "data_situacao_cadastral",
        "cnae_principal",
        "cnae_principal_descricao",
        F.substring("cnae_principal", 1, 2).alias("cnae_divisao"),
        "cnaes_secundarios",
        "uf",
        "municipio_codigo",
        "municipio",
        "bairro",
        "cep",
        F.nullif(endereco, F.lit("")).alias("endereco"),
        "telefone_1",
        "telefone_2",
        "email",
        pessoa_fisica.alias("contato_pessoa_fisica"),
        "mes_referencia",
    )
