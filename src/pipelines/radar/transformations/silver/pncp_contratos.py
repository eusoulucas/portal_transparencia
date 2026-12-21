"""Silver dos contratos do PNCP: uma linha por contrato, na versão mais recente.

LGPD: quando o fornecedor é pessoa física, não guardamos CPF nem nome (não são necessários
para os playbooks e o uso comercial não é a finalidade original da publicação).
"""

from comum.catalogo import PROPRIEDADES_TABELA, bronze, silver
from comum.segmentos import coluna_segmento_principal, coluna_segmentos
from comum.texto import campo, documento, limpo, normalizar
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(name="pncp_contratos_tipados")
@dp.expect_all_or_drop({"tem_numero_controle": "numero_controle_pncp IS NOT NULL"})
@dp.expect_all(
    {
        "tem_fornecedor": "fornecedor_tipo_pessoa IS NOT NULL",
        "valor_global_nao_negativo": "valor_global IS NULL OR valor_global >= 0",
        "vigencia_coerente": "data_vigencia_fim IS NULL OR data_vigencia_inicio IS NULL "
        "OR data_vigencia_fim >= data_vigencia_inicio",
    }
)
def pncp_contratos_tipados():
    tipo_pessoa = campo("tipoPessoa")
    tipo_subcontratada = campo("tipoPessoaSubContratada")
    df = spark.readStream.table(bronze("pncp_contratos")).select(
        campo("numeroControlePNCP").alias("numero_controle_pncp"),
        campo("numeroControlePncpCompra").alias("numero_controle_compra"),
        campo("numeroControlePncpAta").alias("numero_controle_ata"),
        campo("anoContrato", "int").alias("ano_contrato"),
        campo("sequencialContrato", "int").alias("sequencial_contrato"),
        campo("numeroContratoEmpenho").alias("numero_contrato"),
        campo("processo").alias("processo"),
        campo("tipoContrato.id", "int").alias("tipo_contrato_id"),
        campo("tipoContrato.nome").alias("tipo_contrato"),
        campo("categoriaProcesso.id", "int").alias("categoria_processo_id"),
        campo("categoriaProcesso.nome").alias("categoria_processo"),
        campo("orgaoEntidade.cnpj").alias("orgao_cnpj"),
        limpo(campo("orgaoEntidade.razaoSocial")).alias("orgao_nome"),
        campo("orgaoEntidade.esferaId").alias("esfera_id"),
        campo("orgaoEntidade.poderId").alias("poder_id"),
        campo("unidadeOrgao.codigoUnidade").alias("unidade_codigo"),
        limpo(campo("unidadeOrgao.nomeUnidade")).alias("unidade_nome"),
        campo("unidadeOrgao.codigoIbge").alias("municipio_ibge"),
        limpo(campo("unidadeOrgao.municipioNome")).alias("municipio"),
        campo("unidadeOrgao.ufSigla").alias("uf"),
        tipo_pessoa.alias("fornecedor_tipo_pessoa"),
        F.when(tipo_pessoa == "PJ", documento(campo("niFornecedor"))).alias("fornecedor_cnpj"),
        F.when(tipo_pessoa != "PF", limpo(campo("nomeRazaoSocialFornecedor"))).alias("fornecedor_nome"),
        F.when(tipo_subcontratada == "PJ", documento(campo("niFornecedorSubContratado"))).alias("subcontratado_cnpj"),
        limpo(campo("objetoContrato")).alias("objeto"),
        limpo(campo("informacaoComplementar")).alias("informacao_complementar"),
        campo("valorInicial", "decimal(18,2)").alias("valor_inicial"),
        campo("valorGlobal", "decimal(18,2)").alias("valor_global"),
        campo("valorParcela", "decimal(18,2)").alias("valor_parcela"),
        campo("numeroParcelas", "int").alias("numero_parcelas"),
        campo("valorAcumulado", "decimal(18,2)").alias("valor_acumulado"),
        campo("dataAssinatura", "date").alias("data_assinatura"),
        campo("dataVigenciaInicio", "date").alias("data_vigencia_inicio"),
        campo("dataVigenciaFim", "date").alias("data_vigencia_fim"),
        campo("dataPublicacaoPncp", "timestamp_ntz").alias("data_publicacao_pncp"),
        campo("dataAtualizacaoGlobal", "timestamp_ntz").alias("data_atualizacao"),
        campo("receita", "boolean").alias("gera_receita_ao_orgao"),
        campo("frutoAdesao", "boolean").alias("fruto_de_adesao"),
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
                F.lit("https://pncp.gov.br/app/contratos/"),
                F.col("orgao_cnpj"),
                F.lit("/"),
                F.col("ano_contrato").cast("string"),
                F.lit("/"),
                F.col("sequencial_contrato").cast("string"),
            ),
        )
    )


dp.create_streaming_table(
    name=silver("pncp_contratos"),
    table_properties=PROPRIEDADES_TABELA,
    comment="Contratos públicos publicados no PNCP (todas as esferas), versão mais recente, com fornecedor PJ "
    "identificado pelo CNPJ e segmento de mercado inferido do objeto.",
)

dp.create_auto_cdc_flow(
    target=silver("pncp_contratos"),
    source="pncp_contratos_tipados",
    keys=["numero_controle_pncp"],
    sequence_by="_sequencia",
    stored_as_scd_type=1,
)
