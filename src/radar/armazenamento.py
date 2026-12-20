"""Gravação no volume de landing (Unity Catalog Volume, acessado como /Volumes/...).

Convenções:
- dados:     <landing>/<fonte>/<conjunto>/<particao>=<valor>/<arquivo>.(jsonl|csv)
- controle:  <landing>/<fonte>/_controle/<conjunto>/<versao>.json  (um por lote concluído)

Arquivos são gravados com nome temporário oculto (`.tmp-*`: o Spark e o Auto Loader ignoram
nomes iniciados por ponto, e o pipeline só lê *.jsonl e *.csv) e renomeados ao final: o pipeline
nunca vê um arquivo pela metade. Os arquivos de controle dizem quais lotes estão completos.
"""

from __future__ import annotations

import json
import os
import shutil
import uuid
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from typing import BinaryIO


def agora_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def id_execucao() -> str:
    """Identificador curto e ordenável da execução, usado no nome dos arquivos."""
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]


def caminho_landing(catalogo: str, schema: str, volume: str) -> str:
    return f"/Volumes/{catalogo}/{schema}/{volume}"


def gravar_atomico(destino: str, escrever: Callable[[BinaryIO], None]) -> None:
    pasta, nome = os.path.split(destino)
    os.makedirs(pasta, exist_ok=True)
    temporario = os.path.join(pasta, f".tmp-{uuid.uuid4().hex[:8]}-{nome}")
    try:
        with open(temporario, "wb") as arquivo:
            escrever(arquivo)
        shutil.move(temporario, destino)
    except BaseException:
        if os.path.exists(temporario):
            os.remove(temporario)
        raise


def gravar_jsonl(destino: str, registros: Iterable[dict]) -> int:
    quantidade = 0

    def escrever(arquivo: BinaryIO) -> None:
        nonlocal quantidade
        for registro in registros:
            arquivo.write(json.dumps(registro, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
            arquivo.write(b"\n")
            quantidade += 1

    gravar_atomico(destino, escrever)
    return quantidade


def caminho_controle(landing: str, fonte: str, conjunto: str, versao: str) -> str:
    return f"{landing}/{fonte}/_controle/{conjunto}/{versao}.json"


def lote_concluido(landing: str, fonte: str, conjunto: str, versao: str) -> bool:
    return os.path.exists(caminho_controle(landing, fonte, conjunto, versao))


def marcar_concluido(landing: str, fonte: str, conjunto: str, versao: str, metadados: dict) -> None:
    conteudo = json.dumps({"versao": versao, "concluido_em": agora_utc(), **metadados}, ensure_ascii=False, indent=1)
    gravar_atomico(caminho_controle(landing, fonte, conjunto, versao), lambda f: f.write(conteudo.encode("utf-8")))
