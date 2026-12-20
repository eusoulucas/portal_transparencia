"""Leitura do volume de landing a partir do pipeline.

O caminho do volume vem da configuração `radar.landing` do pipeline (resources/radar.pipeline.yml).
A ingestão grava um arquivo de controle por lote concluído em <landing>/<fonte>/_controle/<conjunto>/;
as leituras por snapshot só consideram versões que têm esse arquivo.
"""

from __future__ import annotations

import os
from collections.abc import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType


def sessao() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def landing() -> str:
    caminho = sessao().conf.get("radar.landing", "")
    if not caminho:
        raise ValueError("Configure radar.landing (caminho do volume de landing) nas configurações do pipeline.")
    return caminho.rstrip("/")


def _dbutils():
    try:
        from databricks.sdk.runtime import dbutils
    except ImportError:  # runtimes antigos
        from pyspark.dbutils import DBUtils

        return DBUtils(sessao())
    return dbutils


def _tem_fuse() -> bool:
    return os.path.isdir("/Volumes")


def listar(caminho: str) -> list[str]:
    """Nomes dentro de uma pasta do volume ([] se ela não existe)."""
    if _tem_fuse():
        try:
            return sorted(os.listdir(caminho))
        except FileNotFoundError:
            return []
    try:
        return sorted(item.name.rstrip("/") for item in _dbutils().fs.ls(caminho))
    except Exception as erro:  # dbutils não tem exceção própria para caminho inexistente
        if "FileNotFound" in str(erro) or "does not exist" in str(erro):
            return []
        raise


def existe(caminho: str) -> bool:
    pai, nome = caminho.rstrip("/").rsplit("/", 1)
    return nome in listar(pai)


def garantir_pasta(caminho: str) -> str:
    if _tem_fuse():
        os.makedirs(caminho, exist_ok=True)
    else:
        _dbutils().fs.mkdirs(caminho)
    return caminho


def versoes_concluidas(fonte: str, conjunto: str) -> list[str]:
    """Versões (dias ou meses) com arquivo de controle, em ordem crescente."""
    pasta = f"{landing()}/{fonte}/_controle/{conjunto}"
    return sorted(n[: -len(".json")] for n in listar(pasta) if n.endswith(".json") and not n.startswith("."))


# Versão inicial vazia: menor que qualquer data ou mês. Dá à tabela o esquema certo mesmo quando a
# ingestão ainda não concluiu nenhum lote (ex.: primeira execução com a fonte fora do ar).
VERSAO_VAZIA = "0000"


def proximo_snapshot(fonte: str, conjunto: str, ler: Callable[[str], DataFrame]):
    """Fonte para dp.create_auto_cdc_from_snapshot_flow: entrega, em ordem, cada versão ainda não processada.

    `ler(versao)` precisa devolver um DataFrame vazio, com o esquema final, quando a pasta da versão não existe.
    """

    def proximo(ultima_versao):
        pendentes = [v for v in versoes_concluidas(fonte, conjunto) if ultima_versao is None or v > ultima_versao]
        if not pendentes:
            if ultima_versao is None:
                return ler(VERSAO_VAZIA), VERSAO_VAZIA
            return None
        return ler(pendentes[0]), pendentes[0]

    return proximo


def ler_jsonl_stream(subpasta: str) -> DataFrame:
    """Auto Loader sobre os JSONL do landing: cada linha vira um VARIANT na coluna `registro`."""
    caminho = garantir_pasta(f"{landing()}/{subpasta}")
    return (
        sessao()
        .readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("pathGlobFilter", "*.jsonl")
        .option("cloudFiles.partitionColumns", "")
        .load(caminho)
        .select(
            F.expr("try_parse_json(value)").alias("registro"),
            F.col("_metadata.file_path").alias("_arquivo"),
            F.current_timestamp().alias("_ingerido_em"),
        )
    )


def ler_jsonl_lote(caminho: str) -> DataFrame:
    """Leitura em lote (para snapshots) de uma pasta de JSONL, também como VARIANT (vazia se a pasta não existe)."""
    if existe(caminho):
        texto = sessao().read.option("pathGlobFilter", "*.jsonl").text(caminho)
    else:
        texto = sessao().createDataFrame([], "value string")
    return texto.select(F.expr("try_parse_json(value)").alias("registro")).where(F.col("registro").isNotNull())


def ler_csv_receita(tabela: str, mes: str, colunas: list[str]) -> DataFrame:
    """CSV da Receita (sem cabeçalho, ';', ISO-8859-1); tudo como texto — a tipagem é feita depois."""
    esquema = StructType([StructField(c, StringType()) for c in colunas])
    caminho = f"{landing()}/cnpj/{tabela}/ref={mes}"
    if not existe(caminho):
        return sessao().createDataFrame([], esquema)
    return (
        sessao()
        .read.schema(esquema)
        .option("sep", ";")
        .option("quote", '"')
        .option("escape", '"')
        .option("encoding", "ISO-8859-1")
        .option("header", "false")
        .option("mode", "PERMISSIVE")
        .option("pathGlobFilter", "*.csv")
        .csv(caminho)
    )
