"""Bronze do PNCP: cada registro da API como VARIANT, sem perder campos novos que a API venha a criar."""

from comum.catalogo import bronze
from comum.fontes import ler_jsonl_stream
from pyspark import pipelines as dp


@dp.table(
    name=bronze("pncp_contratacoes"),
    comment="Contratações (editais, avisos, dispensas) incluídas ou alteradas no PNCP, como recebidas da API.",
)
@dp.expect_or_drop("registro_com_numero_controle", "registro:numeroControlePNCP IS NOT NULL")
def bronze_pncp_contratacoes():
    return ler_jsonl_stream("pncp/contratacoes")


@dp.table(
    name=bronze("pncp_contratos"),
    comment="Contratos e termos incluídos ou alterados no PNCP, como recebidos da API.",
)
@dp.expect_or_drop("registro_com_numero_controle", "registro:numeroControlePNCP IS NOT NULL")
def bronze_pncp_contratos():
    return ler_jsonl_stream("pncp/contratos")
