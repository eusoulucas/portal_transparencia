"""Silver da base de CNPJ da Receita Federal, atualizada a cada mês publicado.

Cada mês é um retrato completo; o Auto CDC FROM SNAPSHOT compara meses consecutivos:
- estabelecimentos: SCD tipo 2 nas colunas que geram sinais (situação, CNAE, endereço) — o histórico
  revela empresas que fecharam, mudaram de atividade ou de cidade;
- empresas, Simples/MEI e tabelas de domínio: SCD tipo 1 (só o retrato atual).
Num dia sem mês novo, nada é reprocessado.
"""

from comum.catalogo import silver
from comum.fontes import ler_csv_receita, proximo_snapshot
from comum.texto import data_aaaammdd, decimal_br, limpo
from pyspark import pipelines as dp
from pyspark.sql import functions as F

COLUNAS = {
    "estabelecimentos": [
        "cnpj_basico",
        "cnpj_ordem",
        "cnpj_dv",
        "identificador_matriz_filial",
        "nome_fantasia",
        "situacao_cadastral",
        "data_situacao_cadastral",
        "motivo_situacao_cadastral",
        "nome_cidade_exterior",
        "pais",
        "data_inicio_atividade",
        "cnae_fiscal_principal",
        "cnae_fiscal_secundaria",
        "tipo_logradouro",
        "logradouro",
        "numero",
        "complemento",
        "bairro",
        "cep",
        "uf",
        "municipio",
        "ddd_1",
        "telefone_1",
        "ddd_2",
        "telefone_2",
        "ddd_fax",
        "fax",
        "correio_eletronico",
        "situacao_especial",
        "data_situacao_especial",
    ],
    "empresas": [
        "cnpj_basico",
        "razao_social",
        "natureza_juridica",
        "qualificacao_responsavel",
        "capital_social",
        "porte_empresa",
        "ente_federativo_responsavel",
    ],
    "simples": [
        "cnpj_basico",
        "opcao_simples",
        "data_opcao_simples",
        "data_exclusao_simples",
        "opcao_mei",
        "data_opcao_mei",
        "data_exclusao_mei",
    ],
}
DOMINIOS = {
    "cnaes": "Classificação Nacional de Atividades Econômicas (subclasses)",
    "municipios": "Municípios no código da Receita Federal (não é o código IBGE)",
    "naturezas": "Naturezas jurídicas",
    "motivos": "Motivos de situação cadastral",
    "qualificacoes": "Qualificações de sócios e responsáveis",
    "paises": "Países",
}


def _codigo(coluna: str, tamanho: int):
    return F.lpad(F.trim(F.col(coluna)), tamanho, "0")


def _telefone(ddd: str, numero: str):
    ddd_limpo, numero_limpo = F.regexp_replace(ddd, r"\D", ""), F.regexp_replace(numero, r"\D", "")
    return F.when(F.length(numero_limpo) >= 8, F.concat(ddd_limpo, numero_limpo))


def ler_estabelecimentos(mes: str):
    df = ler_csv_receita("estabelecimentos", mes, COLUNAS["estabelecimentos"])
    secundarias = F.trim(F.col("cnae_fiscal_secundaria"))
    return (
        df.select(
            F.concat(F.trim("cnpj_basico"), F.trim("cnpj_ordem"), F.trim("cnpj_dv")).alias("cnpj"),
            F.trim("cnpj_basico").alias("cnpj_basico"),
            (F.trim("identificador_matriz_filial") == "1").alias("matriz"),
            limpo("nome_fantasia").alias("nome_fantasia"),
            _codigo("situacao_cadastral", 2).alias("situacao_cadastral"),
            data_aaaammdd("data_situacao_cadastral").alias("data_situacao_cadastral"),
            _codigo("motivo_situacao_cadastral", 2).alias("motivo_situacao_cadastral"),
            data_aaaammdd("data_inicio_atividade").alias("data_inicio_atividade"),
            _codigo("cnae_fiscal_principal", 7).alias("cnae_principal"),
            F.when(F.length(secundarias) > 0, F.split(secundarias, r"\s*,\s*")).alias("cnaes_secundarios"),
            limpo("tipo_logradouro").alias("tipo_logradouro"),
            limpo("logradouro").alias("logradouro"),
            limpo("numero").alias("numero"),
            limpo("complemento").alias("complemento"),
            limpo("bairro").alias("bairro"),
            F.regexp_replace("cep", r"\D", "").alias("cep"),
            F.upper(F.trim("uf")).alias("uf"),
            _codigo("municipio", 4).alias("municipio_codigo"),
            limpo("nome_cidade_exterior").alias("cidade_exterior"),
            limpo("pais").alias("pais_codigo"),
            _telefone("ddd_1", "telefone_1").alias("telefone_1"),
            _telefone("ddd_2", "telefone_2").alias("telefone_2"),
            F.lower(limpo("correio_eletronico")).alias("email"),
            limpo("situacao_especial").alias("situacao_especial"),
            data_aaaammdd("data_situacao_especial").alias("data_situacao_especial"),
            F.lit(mes).alias("mes_referencia"),
        )
        .where(F.length("cnpj") == 14)
        .dropDuplicates(["cnpj"])
    )


def ler_empresas(mes: str):
    df = ler_csv_receita("empresas", mes, COLUNAS["empresas"])
    return (
        df.select(
            F.trim("cnpj_basico").alias("cnpj_basico"),
            limpo("razao_social").alias("razao_social"),
            _codigo("natureza_juridica", 4).alias("natureza_juridica"),
            _codigo("qualificacao_responsavel", 2).alias("qualificacao_responsavel"),
            decimal_br("capital_social").alias("capital_social"),
            _codigo("porte_empresa", 2).alias("porte_codigo"),
            limpo("ente_federativo_responsavel").alias("ente_federativo_responsavel"),
        )
        .where(F.length("cnpj_basico") == 8)
        .dropDuplicates(["cnpj_basico"])
    )


def ler_simples(mes: str):
    df = ler_csv_receita("simples", mes, COLUNAS["simples"])
    return (
        df.select(
            F.trim("cnpj_basico").alias("cnpj_basico"),
            (F.upper(F.trim("opcao_simples")) == "S").alias("opcao_simples"),
            data_aaaammdd("data_opcao_simples").alias("data_opcao_simples"),
            data_aaaammdd("data_exclusao_simples").alias("data_exclusao_simples"),
            (F.upper(F.trim("opcao_mei")) == "S").alias("opcao_mei"),
            data_aaaammdd("data_opcao_mei").alias("data_opcao_mei"),
            data_aaaammdd("data_exclusao_mei").alias("data_exclusao_mei"),
        )
        .where(F.length("cnpj_basico") == 8)
        .dropDuplicates(["cnpj_basico"])
    )


def _ler_dominio(tabela: str):
    def ler(mes: str):
        return (
            ler_csv_receita(tabela, mes, ["codigo", "descricao"])
            .select(F.trim("codigo").alias("codigo"), limpo("descricao").alias("descricao"))
            .where(F.col("codigo").isNotNull())
            .dropDuplicates(["codigo"])
        )

    return ler


dp.create_streaming_table(
    name=silver("cnpj_estabelecimentos"),
    comment="Estabelecimentos (matriz e filiais) da Receita Federal. SCD tipo 2: situação cadastral, CNAE principal, "
    "UF e município geram nova versão; filtre __END_AT IS NULL para o retrato atual.",
)
dp.create_auto_cdc_from_snapshot_flow(
    target=silver("cnpj_estabelecimentos"),
    source=proximo_snapshot("cnpj", "mensal", ler_estabelecimentos),
    keys=["cnpj"],
    stored_as_scd_type=2,
    track_history_column_list=["situacao_cadastral", "cnae_principal", "uf", "municipio_codigo"],
)

dp.create_streaming_table(
    name=silver("cnpj_empresas"),
    comment="Empresas (CNPJ básico): razão social, natureza jurídica, capital social e porte.",
)
dp.create_auto_cdc_from_snapshot_flow(
    target=silver("cnpj_empresas"),
    source=proximo_snapshot("cnpj", "mensal", ler_empresas),
    keys=["cnpj_basico"],
    stored_as_scd_type=1,
)

dp.create_streaming_table(
    name=silver("cnpj_simples"), comment="Opção pelo Simples Nacional e pelo MEI, com datas de entrada e exclusão."
)
dp.create_auto_cdc_from_snapshot_flow(
    target=silver("cnpj_simples"),
    source=proximo_snapshot("cnpj", "mensal", ler_simples),
    keys=["cnpj_basico"],
    stored_as_scd_type=1,
)

for _tabela, _descricao in DOMINIOS.items():
    dp.create_streaming_table(name=silver(f"cnpj_{_tabela}"), comment=f"{_descricao} (tabela de domínio da Receita).")
    dp.create_auto_cdc_from_snapshot_flow(
        target=silver(f"cnpj_{_tabela}"),
        source=proximo_snapshot("cnpj", "mensal", _ler_dominio(_tabela)),
        keys=["codigo"],
        stored_as_scd_type=1,
    )
