"""Silver dos cadastros de sanções CEIS e CNEP (CGU), com histórico (SCD tipo 2).

Cada arquivo diário é o cadastro completo; comparando as versões em sequência, o Auto CDC
registra quando cada sanção entrou e saiu (__START_AT / __END_AT, com a data do arquivo).
Só pessoas jurídicas: sanções a pessoas físicas não servem ao produto (LGPD, minimização).
"""

from comum.catalogo import silver
from comum.fontes import landing, ler_jsonl_lote, proximo_snapshot
from comum.texto import campo, data_br, decimal_br, documento, limpo
from pyspark import pipelines as dp
from pyspark.sql import functions as F


def _leitor(conjunto: str):
    def ler(versao: str):
        bruto = ler_jsonl_lote(f"{landing()}/cgu/{conjunto}/dia={versao}")
        return (
            bruto.where(campo("tipo_de_pessoa") == "J")
            .select(
                campo("codigo_da_sancao").alias("codigo_sancao"),
                F.lit(conjunto.upper()).alias("cadastro"),
                documento(campo("cpf_ou_cnpj_do_sancionado")).alias("cnpj"),
                F.coalesce(limpo(campo("razao_social_cadastro_receita")), limpo(campo("nome_do_sancionado"))).alias(
                    "razao_social"
                ),
                limpo(campo("categoria_da_sancao")).alias("categoria_sancao"),
                data_br(campo("data_inicio_sancao")).alias("data_inicio_sancao"),
                data_br(campo("data_final_sancao")).alias("data_fim_sancao"),
                data_br(campo("data_publicacao")).alias("data_publicacao"),
                limpo(campo("abragencia_da_sancao")).alias(
                    "abrangencia"
                ),  # o cabeçalho original tem o erro "ABRAGÊNCIA"
                limpo(campo("orgao_sancionador")).alias("orgao_sancionador"),
                limpo(campo("uf_orgao_sancionador")).alias("uf_orgao_sancionador"),
                limpo(campo("esfera_orgao_sancionador")).alias("esfera_orgao_sancionador"),
                limpo(campo("fundamentacao_legal")).alias("fundamentacao_legal"),
                limpo(campo("numero_do_processo")).alias("numero_processo"),
                decimal_br(campo("valor_da_multa")).alias("valor_multa"),
            )
            .where(F.col("codigo_sancao").isNotNull())
            .dropDuplicates(["codigo_sancao"])
        )

    return ler


for _conjunto, _descricao in (
    ("ceis", "Cadastro de Empresas Inidôneas e Suspensas (CEIS)"),
    ("cnep", "Cadastro Nacional de Empresas Punidas (CNEP, Lei Anticorrupção)"),
):
    dp.create_streaming_table(
        name=silver(f"cgu_{_conjunto}"),
        comment=f"{_descricao}, só pessoas jurídicas, com histórico de entrada e saída das sanções (SCD tipo 2).",
    )
    dp.create_auto_cdc_from_snapshot_flow(
        target=silver(f"cgu_{_conjunto}"),
        source=proximo_snapshot("cgu", _conjunto, _leitor(_conjunto)),
        keys=["codigo_sancao"],
        stored_as_scd_type=2,
    )
