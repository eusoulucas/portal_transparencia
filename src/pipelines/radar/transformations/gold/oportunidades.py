"""Gold: licitações com propostas abertas e contratos perto de vencer — o feed diário do radar B2G."""

from comum.catalogo import PROPRIEDADES_TABELA, esquema, gold, silver
from comum.dominios import (
    MODALIDADE_INEXIGIBILIDADE,
    SITUACAO_DIVULGADA,
    coluna_esfera,
    coluna_faixa_valor,
    coluna_fornecimento,
)
from comum.segmentos import coluna_rotulo_segmento
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name=gold("oportunidades"),
    table_properties=PROPRIEDADES_TABELA,
    schema=esquema("oportunidades"),
    comment="Licitações com recebimento de propostas aberto agora, de todas as esferas (PNCP): prazo, valor "
    "estimado, segmento e link do edital. Inexigibilidades (sem disputa) ficam de fora.",
    cluster_by=["uf", "segmento_principal"],
)
@dp.expect("valor_estimado_informado", "valor_estimado > 0")
def gold_oportunidades():
    agora = F.localtimestamp()  # horário de Brasília: o pipeline usa spark.sql.session.timeZone=America/Sao_Paulo
    return (
        spark.read.table(silver("pncp_contratacoes"))
        .where(
            (F.col("situacao_id") == SITUACAO_DIVULGADA)
            & (F.col("data_encerramento_proposta") >= agora)
            & (F.col("modalidade_id") != MODALIDADE_INEXIGIBILIDADE)
        )
        .select(
            "numero_controle_pncp",
            "orgao_cnpj",
            "orgao_nome",
            coluna_esfera(F.col("esfera_id")).alias("esfera"),
            "unidade_nome",
            "uf",
            "municipio",
            "municipio_ibge",
            "modalidade",
            "modo_disputa",
            "objeto",
            "informacao_complementar",
            "registro_de_precos",
            "valor_estimado",
            coluna_faixa_valor(F.col("valor_estimado")).alias("faixa_valor"),
            "data_publicacao_pncp",
            "data_abertura_proposta",
            "data_encerramento_proposta",
            F.datediff(F.to_date("data_encerramento_proposta"), F.current_date()).alias("dias_para_encerrar"),
            "segmento_principal",
            coluna_rotulo_segmento(F.col("segmento_principal")).alias("segmento"),
            "segmentos",
            "link_pncp",
            "link_sistema_origem",
            "data_atualizacao",
        )
    )


@dp.materialized_view(
    name=gold("leads_contratos_a_vencer"),
    table_properties=PROPRIEDADES_TABELA,
    schema=esquema("leads_contratos_a_vencer"),
    comment="Contratos de fornecimento (≥ R$ 10 mil) que vencem nos próximos 180 dias: o órgão terá de prorrogar "
    "ou licitar de novo. Para concorrentes, é a hora de preparar proposta; para o fornecedor atual, "
    "renovação e garantia.",
    cluster_by=["uf", "segmento_principal"],
)
def gold_leads_contratos_a_vencer():
    dias = F.col("dias_para_vencer")
    return (
        spark.read.table(gold("contratos"))
        .where(
            dias.between(0, 180) & (F.col("valor_global") >= 10_000) & coluna_fornecimento(F.col("tipo_contrato_id"))
        )
        .select(
            "numero_controle_pncp",
            "orgao_cnpj",
            "orgao_nome",
            "esfera",
            "uf",
            "municipio",
            "objeto",
            "segmento_principal",
            "segmento",
            "tipo_contrato",
            "valor_global",
            "valor_parcela",
            "data_vigencia_inicio",
            "data_vigencia_fim",
            "dias_para_vencer",
            "duracao_meses",
            F.when(dias <= 30, F.lit("até 30 dias"))
            .when(dias <= 90, F.lit("31 a 90 dias"))
            .otherwise(F.lit("91 a 180 dias"))
            .alias("janela"),
            "fornecedor_cnpj",
            F.coalesce("fornecedor_razao_social", "fornecedor_nome").alias("fornecedor"),
            "fornecedor_porte",
            "fornecedor_uf",
            "fornecedor_municipio",
            "link_pncp",
        )
    )
