"""Radar: ingestão de dados abertos brasileiros para geração de leads B2B e B2G.

Cada módulo de fonte (pncp, cgu, receita) baixa os dados e grava arquivos brutos no
volume de landing do Unity Catalog; o pipeline Lakeflow (src/pipelines/radar) os
transforma nas camadas bronze, silver e gold.
"""

__version__ = "0.1.0"
