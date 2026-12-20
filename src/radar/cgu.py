"""Downloads em massa do Portal da Transparência (Controladoria-Geral da União).

Os arquivos diários ficam em https://portaldatransparencia.gov.br/download-de-dados/<conjunto>/<AAAAMMDD>,
que redireciona para um bucket; enquanto o arquivo do dia não é publicado, o bucket responde 403.
Despesas saem com 2 a 4 dias de atraso; CEIS e CNEP (cadastros completos de sanções), com 1 a 2.

Por que o download em massa, e não a API: a API de despesas exige consultar dia × fase × unidade
gestora (milhares de UGs), o que daria milhões de requisições sob limite de ~90/min. O ZIP diário
traz todos os empenhos e pagamentos do governo federal, com o CNPJ do favorecido, sem chave de API.

Os CSVs (Windows-1252, separador ';') são gravados no landing como JSONL UTF-8, com os nomes de
campo em snake_case: a bronze lê tudo como VARIANT e fica imune a colunas novas ou renomeadas.
"""

from __future__ import annotations

import csv
import io
import logging
import os
import tempfile
import zipfile
from datetime import date, timedelta
from typing import BinaryIO

from . import armazenamento as arm
from .http import baixar, criar_sessao
from .texto import nomes_colunas

log = logging.getLogger(__name__)

FONTE = "cgu"
URL = "https://portaldatransparencia.gov.br/download-de-dados/{conjunto}/{dia:%Y%m%d}"
AUSENTE = (403, 404)  # arquivo do dia ainda não publicado
ENCODING_ORIGEM = "cp1252"

# Arquivos do ZIP diário de despesas levados ao landing: sufixo do nome -> conjunto.
DESPESAS = {
    "_Despesas_Empenho.csv": "despesas_empenho",
    "_Despesas_Pagamento.csv": "despesas_pagamento",
}
# Cadastros de sanções: conjunto -> sufixo do CSV dentro do ZIP.
SANCOES = {"ceis": "_CEIS.csv", "cnep": "_CNEP.csv"}

csv.field_size_limit(16 * 1024 * 1024)


def csv_para_jsonl(origem: BinaryIO, destino: str, extras: dict) -> int:
    """Converte um CSV da CGU em JSONL UTF-8 (uma linha por registro); devolve o número de registros."""
    texto = io.TextIOWrapper(origem, encoding=ENCODING_ORIGEM, errors="replace", newline="")
    leitor = csv.reader(texto, delimiter=";", quotechar='"')
    cabecalho = nomes_colunas(next(leitor))

    def registros():
        for linha in leitor:
            if not linha or (len(linha) == 1 and not linha[0].strip()):
                continue
            registro = {campo: (valor.strip() or None) for campo, valor in zip(cabecalho, linha, strict=False)}
            if len(linha) > len(cabecalho):  # linha malformada: preserva o excedente para auditoria
                registro["_excedente"] = linha[len(cabecalho) :]
            registro.update(extras)
            yield registro

    return arm.gravar_jsonl(destino, registros())


def _extrair_membro(zf: zipfile.ZipFile, sufixo: str) -> str:
    for membro in zf.namelist():
        if membro.endswith(sufixo):
            return membro
    raise RuntimeError(f"Arquivo *{sufixo} não encontrado no ZIP (conteúdo: {zf.namelist()})")


def baixar_despesas(
    landing: str, dias: list[date], *, forcar: bool = False, sessao=None, tmpdir: str | None = None
) -> dict:
    """Baixa os ZIPs diários de despesas e grava empenhos e pagamentos no landing."""
    sessao = sessao or criar_sessao()
    execucao = arm.id_execucao()
    resumo: dict = {"baixados": {}, "indisponiveis": [], "pulados": []}
    with tempfile.TemporaryDirectory(dir=tmpdir) as tmp:
        for dia in dias:
            versao = dia.isoformat()
            if arm.lote_concluido(landing, FONTE, "despesas", versao) and not forcar:
                resumo["pulados"].append(versao)
                continue
            local = os.path.join(tmp, f"despesas_{dia:%Y%m%d}.zip")
            tamanho = baixar(sessao, URL.format(conjunto="despesas", dia=dia), local, ausentes=AUSENTE)
            if tamanho is None:
                resumo["indisponiveis"].append(versao)
                continue
            contagem = {}
            extras = {"_dia_ref": versao, "_extraido_em": arm.agora_utc(), "_execucao": execucao}
            with zipfile.ZipFile(local) as zf:
                for sufixo, conjunto in DESPESAS.items():
                    destino = f"{landing}/{FONTE}/{conjunto}/dia={versao}/{conjunto}_{dia:%Y%m%d}_{execucao}.jsonl"
                    with zf.open(_extrair_membro(zf, sufixo)) as origem:
                        contagem[conjunto] = csv_para_jsonl(origem, destino, extras)
            os.remove(local)
            arm.marcar_concluido(
                landing, FONTE, "despesas", versao, {"registros": contagem, "bytes_zip": tamanho, "execucao": execucao}
            )
            resumo["baixados"][versao] = contagem
            log.info("CGU despesas %s: %s", versao, contagem)
    return resumo


def baixar_sancoes(
    landing: str, hoje: date, *, janela: int = 7, forcar: bool = False, sessao=None, tmpdir: str | None = None
) -> dict:
    """Baixa o cadastro mais recente de CEIS e CNEP (cada arquivo diário é o cadastro completo).

    Cada dia vira uma versão (pasta dia=AAAA-MM-DD com um único arquivo); o pipeline compara as
    versões em sequência (Auto CDC from snapshot) e guarda o histórico de entradas e saídas.
    """
    sessao = sessao or criar_sessao()
    execucao = arm.id_execucao()
    resumo = {}
    with tempfile.TemporaryDirectory(dir=tmpdir) as tmp:
        for conjunto, sufixo in SANCOES.items():
            resumo[conjunto] = f"nenhum arquivo nos últimos {janela} dias"
            for atraso in range(janela):
                dia = hoje - timedelta(days=atraso)
                versao = dia.isoformat()
                if arm.lote_concluido(landing, FONTE, conjunto, versao) and not forcar:
                    resumo[conjunto] = f"{versao} (já baixado)"
                    break
                local = os.path.join(tmp, f"{conjunto}_{dia:%Y%m%d}.zip")
                if baixar(sessao, URL.format(conjunto=conjunto, dia=dia), local, ausentes=AUSENTE) is None:
                    continue
                destino = f"{landing}/{FONTE}/{conjunto}/dia={versao}/{conjunto}_{dia:%Y%m%d}.jsonl"
                extras = {"_dia_ref": versao, "_extraido_em": arm.agora_utc(), "_execucao": execucao}
                with zipfile.ZipFile(local) as zf, zf.open(_extrair_membro(zf, sufixo)) as origem:
                    quantidade = csv_para_jsonl(origem, destino, extras)
                os.remove(local)
                arm.marcar_concluido(landing, FONTE, conjunto, versao, {"registros": quantidade, "execucao": execucao})
                resumo[conjunto] = f"{versao}: {quantidade} registros"
                log.info("CGU %s %s: %d registros", conjunto, versao, quantidade)
                break
    return resumo
