"""Códigos de domínio do PNCP (Manual de Integração do PNCP) e faixas usadas na camada gold."""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

ESFERAS = {"F": "Federal", "E": "Estadual", "M": "Municipal", "D": "Distrital", "N": "Não se aplica"}
SITUACAO_DIVULGADA = 1  # situação da contratação; 2 revogada, 3 anulada, 4 suspensa
MODALIDADE_INEXIGIBILIDADE = 9  # contratação direta sem disputa: não há proposta a enviar
# Instrumentos que não são fornecimento de uma empresa ao órgão: 6 convênio, 7 empenho,
# 9 termo de execução descentralizada, 10 acordo de cooperação técnica, 11 termo de compromisso.
TIPOS_SEM_FORNECEDOR = [6, 7, 9, 10, 11]


def mapa(dicionario: dict) -> Column:
    return F.create_map(*[F.lit(valor) for par in dicionario.items() for valor in par])


def coluna_esfera(esfera_id: Column) -> Column:
    return F.try_element_at(mapa(ESFERAS), esfera_id)


def coluna_fornecimento(tipo_contrato_id: Column) -> Column:
    """True quando o instrumento é fornecimento de empresa ao órgão (tipo desconhecido conta como fornecimento)."""
    return ~F.coalesce(tipo_contrato_id.isin(TIPOS_SEM_FORNECEDOR), F.lit(False))


def coluna_faixa_valor(valor: Column) -> Column:
    return (
        F.when(valor.isNull() | (valor <= 0), F.lit("sem valor informado"))
        .when(valor < 50_000, F.lit("até R$ 50 mil"))
        .when(valor < 500_000, F.lit("R$ 50 mil a 500 mil"))
        .when(valor < 5_000_000, F.lit("R$ 500 mil a 5 milhões"))
        .otherwise(F.lit("acima de R$ 5 milhões"))
    )
