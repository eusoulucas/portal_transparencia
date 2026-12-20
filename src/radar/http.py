"""Cliente HTTP resiliente para as APIs e downloads de dados abertos do governo.

As fontes oscilam bastante (timeouts esporádicos do PNCP, 5xx em horário de pico,
limites de requisição); por isso toda chamada passa por `requisitar`, que tenta de
novo com espera exponencial, e os downloads grandes retomam de onde pararam (Range).
"""

from __future__ import annotations

import logging
import os
import random
import re
import time
from collections.abc import Callable
from email.utils import parsedate_to_datetime

import requests

log = logging.getLogger(__name__)

USER_AGENT = "Mozilla/5.0 (compatible; radar-dados-abertos/0.1)"
TIMEOUT_PADRAO = (20, 180)  # (conexão, leitura), em segundos


class ErroHTTP(RuntimeError):
    """Resposta de erro definitiva, ou tentativas esgotadas."""

    def __init__(self, mensagem: str, status: int | None = None):
        super().__init__(mensagem)
        self.status = status


def criar_sessao(user_agent: str = USER_AGENT) -> requests.Session:
    sessao = requests.Session()
    sessao.headers.update({"User-Agent": user_agent, "Accept": "application/json, */*;q=0.8"})
    adaptador = requests.adapters.HTTPAdapter(pool_connections=32, pool_maxsize=32)
    sessao.mount("https://", adaptador)
    sessao.mount("http://", adaptador)
    return sessao


def _espera(tentativa: int, base: float, teto: float = 300.0) -> float:
    """Espera exponencial com variação aleatória de ±25%, para não sincronizar novas tentativas."""
    return min(teto, base * 2 ** (tentativa - 1)) * (0.75 + random.random() / 2)


def _retry_after(resp: requests.Response) -> float | None:
    valor = resp.headers.get("Retry-After")
    if not valor:
        return None
    try:
        return max(1.0, float(valor))
    except ValueError:
        try:
            return max(1.0, parsedate_to_datetime(valor).timestamp() - time.time())
        except (TypeError, ValueError):
            return None


ERROS_DE_REDE = (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError)


def requisitar(
    sessao: requests.Session,
    metodo: str,
    url: str,
    *,
    ausentes: tuple[int, ...] = (),
    tentativas: int = 6,
    espera_base: float = 3.0,
    timeout: tuple[float, float] = TIMEOUT_PADRAO,
    dormir: Callable[[float], None] = time.sleep,
    **kwargs,
) -> requests.Response | None:
    """Faz a requisição, tentando de novo em falhas de rede, HTTP 429 e 5xx.

    Devolve a resposta (2xx/3xx), ou None quando o status está em `ausentes`
    (por exemplo 204 sem conteúdo, ou 403/404 de arquivo ainda não publicado).
    Levanta ErroHTTP para outros 4xx e quando as tentativas se esgotam.
    """
    motivo = ""
    for tentativa in range(1, tentativas + 1):
        try:
            resp = sessao.request(metodo, url, timeout=timeout, **kwargs)
        except ERROS_DE_REDE as erro:
            motivo = f"{type(erro).__name__}: {str(erro)[:200]}"
        else:
            if resp.status_code in ausentes:
                resp.close()
                return None
            if resp.status_code < 400:
                return resp
            if resp.status_code != 429 and resp.status_code < 500:
                raise ErroHTTP(f"HTTP {resp.status_code} em {metodo} {url}: {resp.text[:300]}", resp.status_code)
            motivo = f"HTTP {resp.status_code}"
            espera_pedida = _retry_after(resp)
            resp.close()
            if tentativa < tentativas:
                espera = espera_pedida or _espera(tentativa, espera_base)
                log.warning("%s em %s; tentativa %d/%d, nova em %.0fs", motivo, url, tentativa, tentativas, espera)
                dormir(espera)
            continue
        if tentativa < tentativas:
            espera = _espera(tentativa, espera_base)
            log.warning("%s em %s; tentativa %d/%d, nova em %.0fs", motivo, url, tentativa, tentativas, espera)
            dormir(espera)
    raise ErroHTTP(f"Sem resposta válida de {metodo} {url} após {tentativas} tentativas ({motivo}).")


def _tamanho_total(resp: requests.Response, ja_baixado: int) -> int | None:
    faixa = resp.headers.get("Content-Range", "")
    achado = re.search(r"/(\d+)$", faixa)
    if achado:
        return int(achado.group(1))
    tamanho = resp.headers.get("Content-Length")
    if tamanho is None:
        return None
    return int(tamanho) + (ja_baixado if resp.status_code == 206 else 0)


def baixar(
    sessao: requests.Session,
    url: str,
    destino: str,
    *,
    ausentes: tuple[int, ...] = (),
    tentativas: int = 8,
    bloco: int = 8 * 1024 * 1024,
    dormir: Callable[[float], None] = time.sleep,
    **kwargs,
) -> int | None:
    """Baixa `url` para o arquivo local `destino`, retomando com Range após falhas.

    Grava em `destino.part` e só renomeia quando o tamanho confere com o anunciado.
    Devolve o tamanho em bytes, ou None se o servidor responder um status de `ausentes`.
    """
    parcial = destino + ".part"
    motivo = ""
    for tentativa in range(1, tentativas + 1):
        ja_baixado = os.path.getsize(parcial) if os.path.exists(parcial) else 0
        cabecalhos = {"Range": f"bytes={ja_baixado}-"} if ja_baixado else {}
        try:
            resp = requisitar(
                sessao, "GET", url, ausentes=ausentes + (416,), stream=True, headers=cabecalhos,
                tentativas=3, dormir=dormir, **kwargs,
            )
            if resp is None:
                if ja_baixado:  # 416: o .part já estava completo
                    os.replace(parcial, destino)
                    return os.path.getsize(destino)
                return None
            if ja_baixado and resp.status_code != 206:
                ja_baixado = 0  # servidor ignorou o Range: recomeça do zero
            total = _tamanho_total(resp, ja_baixado)
            with resp, open(parcial, "ab" if ja_baixado else "wb") as arquivo:
                for pedaco in resp.iter_content(chunk_size=bloco):
                    arquivo.write(pedaco)
            obtido = os.path.getsize(parcial)
            if total is not None and obtido != total:
                raise ERROS_DE_REDE[0](f"download incompleto: {obtido} de {total} bytes")
            os.replace(parcial, destino)
            return obtido
        except ERROS_DE_REDE as erro:
            motivo = f"{type(erro).__name__}: {str(erro)[:200]}"
            if tentativa < tentativas:
                espera = _espera(tentativa, 5.0)
                log.warning("Download de %s interrompido (%s); retomando em %.0fs", url, motivo, espera)
                dormir(espera)
    raise ErroHTTP(f"Não foi possível baixar {url} após {tentativas} tentativas ({motivo}).")
