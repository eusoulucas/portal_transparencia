"""Silver das contratações do PNCP: uma linha por contratação, sempre na versão mais recente.

Datas e horas ficam como TIMESTAMP_NTZ no horário de Brasília, como publicadas pelo órgão.
"""

from comum.catalogo import PROPRIEDADES_TABELA, bronze, silver
from comum.segmentos import coluna_segmento_principal, coluna_segmentos
from comum.texto import campo, limpo, normalizar
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(name="pncp_contratacoes_tipadas")
@dp.expect_all_or_drop({"tem_numero_controle": "numero_controle_pncp IS NOT NULL"})
@dp.expect_all(
    {
        "tem_orgao": "orgao_cnpj IS NOT NULL",
        "tem_objeto": "objeto IS NOT NULL",
        "valor_estimado_nao_negativo": "valor_estimado IS NULL OR valor_estimado >= 0",
        "encerramento_apos_abertura": "data_encerramento_proposta IS NULL OR data_abertura_proposta IS NULL "
        "OR data_encerramento_proposta >= data_abertura_proposta",
    }
)
def pncp_contratacoes_tipadas():
    df = spark.readStream.table(bronze("pncp_contratacoes")).select(
        campo("numeroControlePNCP").alias("numero_controle_pncp"),
        campo("orgaoEntidade.cnpj").alias("orgao_cnpj"),
        limpo(campo("orgaoEntidade.razaoSocial")).alias("orgao_nome"),
        campo("orgaoEntidade.esferaId").alias("esfera_id"),
        campo("orgaoEntidade.poderId").alias("poder_id"),
        campo("unidadeOrgao.codigoUnidade").alias("unidade_codigo"),
        limpo(campo("unidadeOrgao.nomeUnidade")).alias("unidade_nome"),
        campo("unidadeOrgao.codigoIbge").alias("municipio_ibge"),
        limpo(campo("unidadeOrgao.municipioNome")).alias("municipio"),
        campo("unidadeOrgao.ufSigla").alias("uf"),
        campo("anoCompra", "int").alias("ano_compra"),
        campo("sequencialCompra", "int").alias("sequencial_compra"),
        campo("numeroCompra").alias("numero_compra"),
        campo("processo").alias("processo"),
        campo("modalidadeId", "int").alias("modalidade_id"),
        campo("modalidadeNome").alias("modalidade"),
        campo("modoDisputaId", "int").alias("modo_disputa_id"),
        campo("modoDisputaNome").alias("modo_disputa"),
        campo("tipoInstrumentoConvocatorioNome").alias("instrumento_convocatorio"),
        campo("amparoLegal.nome").alias("amparo_legal"),
        limpo(campo("objetoCompra")).alias("objeto"),
        limpo(campo("informacaoComplementar")).alias("informacao_complementar"),
        campo("srp", "boolean").alias("registro_de_precos"),
        campo("situacaoCompraId", "int").alias("situacao_id"),
        campo("situacaoCompraNome").alias("situacao"),
        campo("valorTotalEstimado", "decimal(18,2)").alias("valor_estimado"),
        campo("valorTotalHomologado", "decimal(18,2)").alias("valor_homologado"),
        campo("dataAberturaProposta", "timestamp_ntz").alias("data_abertura_proposta"),
        campo("dataEncerramentoProposta", "timestamp_ntz").alias("data_encerramento_proposta"),
        campo("dataPublicacaoPncp", "timestamp_ntz").alias("data_publicacao_pncp"),
        campo("dataInclusao", "timestamp_ntz").alias("data_inclusao"),
        campo("dataAtualizacaoGlobal", "timestamp_ntz").alias("data_atualizacao"),
        limpo(campo("linkSistemaOrigem")).alias("link_sistema_origem"),
        limpo(campo("linkProcessoEletronico")).alias("link_processo_eletronico"),
        campo("usuarioNome").alias("sistema_publicador"),
        # Ordem das versões: data de atualização no PNCP e, no empate, o momento da extração.
        F.concat_ws(
            "|",
            F.coalesce(campo("dataAtualizacaoGlobal"), campo("dataAtualizacao"), F.lit("")),
            F.coalesce(campo("_extraido_em"), F.lit("")),
        ).alias("_sequencia"),
        "_ingerido_em",
    )
    segmentos = coluna_segmentos(normalizar(F.coalesce(F.col("objeto"), F.lit(""))))
    return (
        df.withColumn("segmentos", segmentos)
        .withColumn("segmento_principal", coluna_segmento_principal(F.col("segmentos")))
        .withColumn(
            "link_pncp",
            F.concat(
                F.lit("https://pncp.gov.br/app/editais/"),
                F.col("orgao_cnpj"),
                F.lit("/"),
                F.col("ano_compra").cast("string"),
                F.lit("/"),
                F.col("sequencial_compra").cast("string"),
            ),
        )
    )


dp.create_streaming_table(
    name=silver("pncp_contratacoes"),
    table_properties=PROPRIEDADES_TABELA,
    comment="Contratações públicas (Lei 14.133) de todas as esferas, na versão mais recente publicada no PNCP, "
    "com segmento de mercado inferido do objeto.",
)

dp.create_auto_cdc_flow(
    target=silver("pncp_contratacoes"),
    source="pncp_contratacoes_tipadas",
    keys=["numero_controle_pncp"],
    sequence_by="_sequencia",
    stored_as_scd_type=1,
)
