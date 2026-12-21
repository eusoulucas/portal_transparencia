"""Gold: listas de leads prontas para playbooks de venda, com score explicável.

O score é uma soma de pontos com regras simples (não um modelo): o cliente vê por que cada empresa
está na lista (`motivos`). Quando houver retorno dos clientes (lead convertido ou não), dá para
trocar as regras por um modelo treinado nesses rótulos.

LGPD: e-mail e telefone de MEI e de empresário individual são dados da pessoa física e não saem
nas listas (contato_pessoa_fisica = true).
"""

from comum.catalogo import PROPRIEDADES_TABELA, esquema, gold
from comum.dominios import coluna_fornecimento
from comum.texto import formato_reais
from pyspark import pipelines as dp
from pyspark.sql import functions as F

PORTES_PEQUENOS = ["01", "03"]  # microempresa e empresa de pequeno porte


def _contato(coluna: str):
    return F.when(~F.col("contato_pessoa_fisica"), F.col(coluna))


@dp.materialized_view(
    name=gold("leads_garantia_credito"),
    table_properties=PROPRIEDADES_TABELA,
    schema=esquema("leads_garantia_credito"),
    comment="Empresas que assinaram contratos públicos de fornecimento nos últimos 30 dias (≥ R$ 50 mil): vão "
    "executar e faturar contra o governo — demanda por capital de giro, antecipação de recebíveis e "
    "seguro-garantia (aditivos e próximas licitações). Sem empresas impedidas de contratar. Score 0-100.",
    cluster_by=["uf"],
)
def gold_leads_garantia_credito():
    hoje = F.current_date()
    contratos = spark.read.table(gold("contratos")).where(
        F.col("fornecedor_cnpj").isNotNull()
        & (F.col("data_assinatura") >= F.date_sub(hoje, 30))
        & (F.col("valor_global") >= 50_000)
        & coluna_fornecimento(F.col("tipo_contrato_id"))
    )
    impedidas = spark.read.table(gold("sancoes_vigentes")).where(F.col("impede_contratar")).select("cnpj").distinct()
    por_empresa = (
        contratos.groupBy(F.col("fornecedor_cnpj").alias("cnpj"))
        .agg(
            F.count(F.lit(1)).alias("contratos_30d"),
            F.sum("valor_global").alias("valor_contratos_30d"),
            F.max("data_assinatura").alias("ultimo_contrato_em"),
            F.array_sort(F.collect_set("orgao_nome")).alias("orgaos"),
            F.array_sort(F.collect_set("segmento_principal")).alias("segmentos"),
            # Os 5 maiores contratos: sort_array ordena structs pelo primeiro campo (valor).
            F.slice(
                F.sort_array(
                    F.collect_list(
                        F.struct(
                            F.col("valor_global").alias("valor"),
                            "orgao_nome",
                            "objeto",
                            "data_assinatura",
                            "data_vigencia_fim",
                            "link_pncp",
                        )
                    ),
                    asc=False,
                ),
                1,
                5,
            ).alias("principais_contratos"),
        )
        .join(impedidas, "cnpj", "left_anti")
    )
    empresas = spark.read.table(gold("empresas")).select(
        "cnpj",
        "razao_social",
        "nome_fantasia",
        "porte_codigo",
        "porte",
        "capital_social",
        "opcao_simples",
        "cnae_principal",
        "cnae_principal_descricao",
        "uf",
        "municipio",
        "data_inicio_atividade",
        "email",
        "telefone_1",
        "contato_pessoa_fisica",
    )
    base = por_empresa.join(empresas, "cnpj", "left")

    dias = F.datediff(hoje, F.col("ultimo_contrato_em"))
    alavancagem = F.try_divide(F.col("valor_contratos_30d"), F.col("capital_social"))
    pequena = F.coalesce(F.col("porte_codigo").isin(PORTES_PEQUENOS), F.lit(False))
    pontos = (
        # valor: R$ 10 mil = 0 ponto, R$ 10 milhões ou mais = 40
        F.least(
            F.lit(40.0), F.greatest(F.lit(0.0), (F.log10(F.col("valor_contratos_30d").cast("double")) - 4) * 40 / 3)
        )
        # recência: assinado hoje = 30, há 30 dias = 0
        + F.greatest(F.lit(0), 30 - dias)
        # porte: pequenas precisam mais de crédito e garantia
        + F.when(pequena, 20).when(F.col("porte_codigo") == "05", 10).otherwise(5)
        # contratos grandes perto do capital social: precisa de garantia e capital de giro
        + F.when(alavancagem >= 5, 10).otherwise(0)
    )
    motivos = F.array_compact(
        F.array(
            F.concat_ws(
                " ",
                F.lit("Assinou"),
                F.col("contratos_30d").cast("string"),
                F.lit("contrato(s) público(s) somando"),
                formato_reais(F.col("valor_contratos_30d")),
                F.lit("nos últimos 30 dias"),
            ),
            F.when(
                pequena, F.lit("Micro ou pequena empresa: costuma precisar de capital de giro para executar o contrato")
            ),
            F.when(
                alavancagem >= 5,
                F.concat(F.lit("Contratos somam "), F.format_number(alavancagem, 0), F.lit(" vezes o capital social")),
            ),
            F.when(dias <= 7, F.lit("Assinatura nesta semana")),
        )
    )
    return base.select(
        "cnpj",
        "razao_social",
        "nome_fantasia",
        "porte",
        "capital_social",
        "opcao_simples",
        "cnae_principal",
        "cnae_principal_descricao",
        "uf",
        "municipio",
        "data_inicio_atividade",
        "contratos_30d",
        "valor_contratos_30d",
        "ultimo_contrato_em",
        "orgaos",
        "segmentos",
        "principais_contratos",
        F.round(pontos).cast("int").alias("score"),
        motivos.alias("motivos"),
        _contato("email").alias("email"),
        _contato("telefone_1").alias("telefone"),
        F.coalesce("contato_pessoa_fisica", F.lit(False)).alias("contato_pessoa_fisica"),
    )


@dp.materialized_view(
    name=gold("leads_novas_empresas"),
    table_properties=PROPRIEDADES_TABELA,
    schema=esquema("leads_novas_empresas"),
    comment="Matrizes abertas nos últimos 90 dias: demanda imediata por contabilidade, conta PJ, maquininha, "
    "software de gestão, certificado digital e seguros. Contatos de MEI e empresário individual omitidos.",
    cluster_by=["uf", "cnae_divisao"],
)
def gold_leads_novas_empresas():
    hoje = F.current_date()
    return (
        spark.read.table(gold("empresas"))
        .where(F.col("matriz") & (F.col("data_inicio_atividade") >= F.date_sub(hoje, 90)))
        .select(
            "cnpj",
            "razao_social",
            "nome_fantasia",
            "data_inicio_atividade",
            F.datediff(hoje, F.col("data_inicio_atividade")).alias("dias_de_atividade"),
            "natureza_juridica_descricao",
            "porte",
            "capital_social",
            "opcao_simples",
            "opcao_mei",
            "cnae_principal",
            "cnae_principal_descricao",
            "cnae_divisao",
            "cnaes_secundarios",
            "uf",
            "municipio",
            "bairro",
            "cep",
            _contato("email").alias("email"),
            _contato("telefone_1").alias("telefone"),
            "contato_pessoa_fisica",
        )
    )
