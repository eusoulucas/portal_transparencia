"""Normalização de texto e de nomes de colunas."""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Iterable


def sem_acentos(texto: str) -> str:
    """'Código Órgão' -> 'Codigo Orgao'."""
    return "".join(c for c in unicodedata.normalize("NFKD", texto) if not unicodedata.combining(c))


def nome_coluna(original: str) -> str:
    """Converte um cabeçalho em snake_case ASCII, aceito pelo Delta sem column mapping.

    'Valor do Pagamento Convertido pra R$' -> 'valor_do_pagamento_convertido_pra_r'
    """
    nome = re.sub(r"[^0-9a-z]+", "_", sem_acentos(original).lower()).strip("_")
    if not nome:
        return "coluna"
    return f"c_{nome}" if nome[0].isdigit() else nome


def nomes_colunas(originais: Iterable[str]) -> list[str]:
    """Normaliza uma lista de cabeçalhos garantindo nomes únicos (sufixo _2, _3...)."""
    contagem: dict[str, int] = {}
    saida = []
    for original in originais:
        nome = nome_coluna(original)
        contagem[nome] = contagem.get(nome, 0) + 1
        saida.append(nome if contagem[nome] == 1 else f"{nome}_{contagem[nome]}")
    return saida
