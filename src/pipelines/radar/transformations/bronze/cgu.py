"""Bronze da CGU: empenhos e pagamentos federais diários (Portal da Transparência), como VARIANT."""

from comum.catalogo import bronze
from comum.fontes import ler_jsonl_stream
from pyspark import pipelines as dp


@dp.table(
    name=bronze("cgu_despesas_empenho"),
    comment="Empenhos do governo federal (arquivo diário de despesas da CGU), um registro por linha do CSV.",
)
@dp.expect_or_drop("registro_com_codigo", "registro:codigo_empenho IS NOT NULL")
def bronze_cgu_despesas_empenho():
    return ler_jsonl_stream("cgu/despesas_empenho")


@dp.table(
    name=bronze("cgu_despesas_pagamento"),
    comment="Pagamentos (ordens bancárias e documentos) do governo federal, arquivo diário de despesas da CGU.",
)
@dp.expect_or_drop("registro_com_codigo", "registro:codigo_pagamento IS NOT NULL")
def bronze_cgu_despesas_pagamento():
    return ler_jsonl_stream("cgu/despesas_pagamento")
