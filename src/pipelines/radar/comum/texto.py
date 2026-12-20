"""Expressões Spark para limpar e tipar campos das fontes brasileiras.

Tudo usa funções `try_*`: com o modo ANSI do serverless, um valor inválido vira nulo em vez
de derrubar a atualização. As verificações de qualidade (expectations) medem esses nulos.
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

ACENTOS = "ÁÀÃÂÄÉÈÊËÍÌÎÏÓÒÕÔÖÚÙÛÜÇÑáàãâäéèêëíìîïóòõôöúùûüçñ"
SEM_ACENTOS = "AAAAAEEEEIIIIOOOOOUUUUCNaaaaaeeeeiiiiooooouuuucn"
MARCADORES_NULOS = [
    "",
    "-",
    "null",
    "none",
    "nan",
    "sem informacao",
    "sem informação",
    "nao se aplica",
    "não se aplica",
    "nao informado",
    "não informado",
]


def _col(valor) -> Column:
    return F.col(valor) if isinstance(valor, str) else valor


def campo(caminho: str, tipo: str = "string", coluna: str = "registro") -> Column:
    """Lê um campo do VARIANT da bronze: campo('orgaoEntidade.cnpj') ou campo('valorGlobal', 'decimal(18,2)')."""
    return F.expr(f"try_variant_get({coluna}, '$.{caminho}', '{tipo}')")


def normalizar(valor) -> Column:
    """Minúsculas e sem acentos, para busca por palavras-chave."""
    return F.lower(F.translate(_col(valor), ACENTOS, SEM_ACENTOS))


def limpo(valor) -> Column:
    """Remove espaços nas pontas e troca marcadores de ausência ('Sem informação', '-') por nulo."""
    texto = F.trim(_col(valor))
    return F.when(F.lower(texto).isin(MARCADORES_NULOS), F.lit(None)).otherwise(texto)


def decimal_br(valor) -> Column:
    """'1.234,56', '-791,64' ou '1234.56' -> decimal(18,2)."""
    numero = F.regexp_replace(_col(valor), r"[^0-9,.\-]", "")
    numero = F.when(numero.contains(","), F.regexp_replace(F.regexp_replace(numero, r"\.", ""), ",", ".")).otherwise(
        numero
    )
    return numero.try_cast("decimal(18,2)")


def data_br(valor) -> Column:
    """'16/12/2026' -> date."""
    return F.try_to_timestamp(_col(valor), F.lit("dd/MM/yyyy")).cast("date")


def data_aaaammdd(valor) -> Column:
    """'20261216' -> date; '0' e '00000000' (sem data, na Receita) -> nulo."""
    texto = F.trim(_col(valor))
    return F.when(
        texto.rlike(r"^[0-9]{8}$") & (texto != "00000000"), F.try_to_timestamp(texto, F.lit("yyyyMMdd")).cast("date")
    )


def documento(valor) -> Column:
    """Mantém só letras maiúsculas e dígitos ('12.345.678/0001-90' -> '12345678000190')."""
    return F.regexp_replace(F.upper(_col(valor)), r"[^0-9A-Z*]", "")


def tipo_pessoa(valor) -> Column:
    """'PJ': CNPJ (14 posições, alfanumérico desde 2026); 'PF': CPF, inclusive mascarado; 'OUTRO': UG, códigos."""
    doc = documento(valor)
    return (
        F.when(doc.rlike(r"^[0-9A-Z]{12}[0-9]{2}$"), F.lit("PJ"))
        .when(doc.contains("*") | doc.rlike(r"^[0-9]{11}$"), F.lit("PF"))
        .otherwise(F.lit("OUTRO"))
    )


def formato_reais(valor) -> Column:
    """1234567.8 -> 'R$ 1.234.568' (para textos explicativos)."""
    return F.concat(F.lit("R$ "), F.translate(F.format_number(_col(valor), 0), ",", "."))
