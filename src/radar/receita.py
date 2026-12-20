"""Base de CNPJ da Receita Federal (dados abertos), publicada uma vez por mês.

Desde 2026 os arquivos ficam num compartilhamento público Nextcloud
(https://arquivos.receitafederal.gov.br/index.php/s/<token>, pasta Dados/Cadastros/CNPJ/AAAA-MM).
Listamos as pastas por WebDAV (PROPFIND) e baixamos cada ZIP, que contém um CSV sem cabeçalho,
separado por ';' e em ISO-8859-1. O mês tem ~7 GB compactados (~25 GB de CSV).

Desde julho de 2026 há CNPJs alfanuméricos: o CNPJ é sempre tratado como texto.
Se a Receita trocar o token do compartilhamento, passe o novo em --cnpj_token.
"""

from __future__ import annotations

import logging
import os
import re
import shutil
import tempfile
import xml.etree.ElementTree as ET
import zipfile
from urllib.parse import unquote

from . import armazenamento as arm
from .http import baixar, criar_sessao, requisitar

log = logging.getLogger(__name__)

FONTE = "cnpj"
HOST = "https://arquivos.receitafederal.gov.br"
PASTA = "Dados/Cadastros/CNPJ"
TOKEN_PADRAO = "gn672Ad4CF8N6TK"
PADRAO_MES = re.compile(r"^\d{4}-\d{2}$")

# Prefixo do ZIP -> pasta/tabela no landing
TABELAS = {
    "Empresas": "empresas",
    "Estabelecimentos": "estabelecimentos",
    "Simples": "simples",
    "Socios": "socios",
    "Cnaes": "cnaes",
    "Municipios": "municipios",
    "Naturezas": "naturezas",
    "Motivos": "motivos",
    "Qualificacoes": "qualificacoes",
    "Paises": "paises",
}
# O quadro societário traz nome e CPF parcial de pessoas físicas. Fica fora por padrão
# (LGPD, princípio da minimização): o produto não precisa dele para os playbooks atuais.
FORA_POR_PADRAO = {"Socios"}


def parse_propfind(conteudo: bytes) -> list[dict]:
    """Interpreta a resposta multistatus do WebDAV: nome, tamanho e se é pasta."""
    ns = {"d": "DAV:"}
    itens = []
    for resposta in ET.fromstring(conteudo).findall("d:response", ns):
        href = unquote(resposta.findtext("d:href", default="", namespaces=ns))
        tamanho = resposta.findtext(".//d:getcontentlength", namespaces=ns)
        itens.append(
            {
                "href": href,
                "nome": href.rstrip("/").rsplit("/", 1)[-1],
                "pasta": resposta.find(".//d:resourcetype/d:collection", ns) is not None,
                "tamanho": int(tamanho) if tamanho else None,
                "modificado": resposta.findtext(".//d:getlastmodified", namespaces=ns),
            }
        )
    return itens


def _listar(sessao, caminho: str, token: str) -> list[dict]:
    resp = requisitar(
        sessao, "PROPFIND", f"{HOST}/public.php/webdav/{caminho}/", auth=(token, ""), headers={"Depth": "1"}
    )
    proprio = caminho.rstrip("/").rsplit("/", 1)[-1]
    return [item for item in parse_propfind(resp.content) if item["nome"] != proprio]


def listar_meses(sessao, token: str = TOKEN_PADRAO) -> list[str]:
    return sorted(i["nome"] for i in _listar(sessao, PASTA, token) if i["pasta"] and PADRAO_MES.match(i["nome"]))


def listar_zips(sessao, mes: str, token: str = TOKEN_PADRAO) -> list[dict]:
    return [
        i for i in _listar(sessao, f"{PASTA}/{mes}", token) if not i["pasta"] and i["nome"].lower().endswith(".zip")
    ]


def prefixo_do_zip(nome: str) -> str | None:
    """'Estabelecimentos3.zip' -> 'Estabelecimentos'; None se não for uma tabela conhecida."""
    prefixo = re.sub(r"\d*\.zip$", "", nome, flags=re.IGNORECASE)
    return prefixo if prefixo in TABELAS else None


def selecionar(zips: list[dict], arquivos: set[str] | None, incluir_socios: bool) -> list[tuple[str, dict]]:
    """Escolhe os ZIPs a baixar; `arquivos` aceita nomes ('Empresas1') ou prefixos ('Simples')."""
    escolhidos = []
    for item in zips:
        prefixo = prefixo_do_zip(item["nome"])
        if prefixo is None:
            continue
        if arquivos:
            if item["nome"][:-4] not in arquivos and prefixo not in arquivos:
                continue
        elif prefixo in FORA_POR_PADRAO and not incluir_socios:
            continue
        escolhidos.append((prefixo, item))
    return sorted(escolhidos, key=lambda par: par[1]["tamanho"] or 0)  # pequenos primeiro


def baixar_mes(
    landing: str,
    *,
    mes: str | None = None,
    arquivos: set[str] | None = None,
    incluir_socios: bool = False,
    forcar: bool = False,
    token: str = TOKEN_PADRAO,
    sessao=None,
    tmpdir: str | None = None,
) -> dict:
    """Baixa o mês pedido (padrão: o mais recente) e extrai cada CSV para o landing.

    O arquivo de controle só é gravado quando todos os ZIPs escolhidos foram extraídos; o
    pipeline ignora meses sem ele. Arquivos já extraídos são reaproveitados se a tarefa
    for reexecutada no meio de um mês. Com `arquivos` (amostra para desenvolvimento) o mês é
    marcado como parcial — não use em produção.
    """
    sessao = sessao or criar_sessao()
    meses = listar_meses(sessao, token)
    if not meses:
        raise RuntimeError("Nenhuma pasta AAAA-MM no compartilhamento da Receita: confira o token.")
    mes = mes or meses[-1]
    if mes not in meses:
        raise ValueError(f"Mês {mes} não publicado. Últimos disponíveis: {meses[-6:]}")
    if arm.lote_concluido(landing, FONTE, "mensal", mes) and not forcar:
        log.info("Receita: mês %s já baixado; nada a fazer.", mes)
        return {"mes": mes, "novo": False}

    escolhidos = selecionar(listar_zips(sessao, mes, token), arquivos, incluir_socios)
    if not escolhidos:
        raise RuntimeError(f"Nenhum arquivo selecionado em {mes} (filtro: {arquivos}).")
    log.info(
        "Receita %s: %d arquivos, %.1f GB compactados",
        mes,
        len(escolhidos),
        sum(i["tamanho"] or 0 for _, i in escolhidos) / 1e9,
    )

    extraidos = {}
    with tempfile.TemporaryDirectory(dir=tmpdir) as tmp:
        for prefixo, item in escolhidos:
            nome = item["nome"][:-4]
            destino = f"{landing}/{FONTE}/{TABELAS[prefixo]}/ref={mes}/{nome}.csv"
            if os.path.exists(destino) and not forcar:
                extraidos[nome] = os.path.getsize(destino)
                continue
            local = os.path.join(tmp, item["nome"])
            url = f"{HOST}/public.php/dav/files/{token}/{PASTA}/{mes}/{item['nome']}"
            baixar(sessao, url, local, auth=(token, ""))
            with zipfile.ZipFile(local) as zf:
                membros = [m for m in zf.infolist() if not m.is_dir()]
                if len(membros) != 1:
                    raise RuntimeError(f"{item['nome']}: esperado 1 arquivo dentro do ZIP, há {len(membros)}")
                with zf.open(membros[0]) as origem:
                    arm.gravar_atomico(
                        destino, lambda arquivo, origem=origem: shutil.copyfileobj(origem, arquivo, 16 << 20)
                    )
            os.remove(local)
            extraidos[nome] = os.path.getsize(destino)
            log.info("Receita %s: %s extraído (%.0f MB)", mes, nome, extraidos[nome] / 1e6)

    arm.marcar_concluido(landing, FONTE, "mensal", mes, {"arquivos": extraidos, "parcial": bool(arquivos)})
    return {
        "mes": mes,
        "novo": True,
        "arquivos": len(extraidos),
        "bytes_csv": sum(extraidos.values()),
        "parcial": bool(arquivos),
    }
