"""Extração do PNCP — Portal Nacional de Contratações Públicas (Lei 14.133/2021).

Todo órgão federal, estadual e municipal publica no PNCP seus editais, atas e contratos.
Usamos os endpoints de *atualização* da API de consulta (sem chave de acesso), que trazem
os registros incluídos **ou alterados** em cada dia. Assim a silver recebe também
suspensões, revogações, homologações e retificações, e não só publicações novas.

Limites observados (dez/2026): tamanhoPagina de 10 a 50 em contratações e de 10 a 500
em contratos; `codigoModalidadeContratacao` é obrigatório em contratações; dias sem
registros podem responder HTTP 204; timeouts esporádicos e HTTP 429 (limite de requisições)
com 4 consultas em paralelo. Por isso todas as threads dividem um Limitador de taxa.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date

from . import armazenamento as arm
from .http import Limitador, criar_sessao, requisitar

log = logging.getLogger(__name__)

BASE_URL = "https://pncp.gov.br/api/consulta/v1"
FONTE = "pncp"

MODALIDADES = {
    1: "Leilão - Eletrônico",
    2: "Diálogo Competitivo",
    3: "Concurso",
    4: "Concorrência - Eletrônica",
    5: "Concorrência - Presencial",
    6: "Pregão - Eletrônico",
    7: "Pregão - Presencial",
    8: "Dispensa de Licitação",
    9: "Inexigibilidade",
    10: "Manifestação de Interesse",
    11: "Pré-qualificação",
    12: "Credenciamento",
    13: "Leilão - Presencial",
}


@dataclass(frozen=True)
class Endpoint:
    nome: str
    caminho: str
    tamanho_pagina: int
    por_modalidade: bool


ENDPOINTS = {
    "contratacoes": Endpoint("contratacoes", "contratacoes/atualizacao", 50, True),
    "contratos": Endpoint("contratos", "contratos/atualizacao", 500, False),
}


def paginas(
    sessao, endpoint: Endpoint, dia: date, modalidade: int | None = None, limitador: Limitador | None = None
) -> Iterator[tuple[int, list[dict]]]:
    """Percorre as páginas de um dia (e modalidade) até a última; gera (número da página, registros)."""
    params = {"dataInicial": f"{dia:%Y%m%d}", "dataFinal": f"{dia:%Y%m%d}", "tamanhoPagina": endpoint.tamanho_pagina}
    if modalidade is not None:
        params["codigoModalidadeContratacao"] = modalidade
    pagina = 1
    while True:
        resp = requisitar(
            sessao,
            "GET",
            f"{BASE_URL}/{endpoint.caminho}",
            params={**params, "pagina": pagina},
            ausentes=(204,),
            tentativas=8,
            limitador=limitador,
        )
        if resp is None or not resp.content.strip():
            return
        corpo = resp.json()
        registros = corpo.get("data") or []
        if not registros:
            return
        yield pagina, registros
        total = corpo.get("totalPaginas") or pagina
        if pagina >= total or (corpo.get("paginasRestantes") or 0) <= 0:
            return
        pagina += 1


@dataclass
class Unidade:
    """Uma consulta: endpoint × dia × modalidade (quando o endpoint exige)."""

    endpoint: Endpoint
    dia: date
    modalidade: int | None


_local = threading.local()


def _sessao():
    if not hasattr(_local, "sessao"):
        _local.sessao = criar_sessao()
    return _local.sessao


def _extrair_unidade(landing: str, unidade: Unidade, execucao: str, limitador: Limitador | None = None) -> int:
    pasta = f"{landing}/{FONTE}/{unidade.endpoint.nome}/dia={unidade.dia.isoformat()}"
    prefixo = f"m{unidade.modalidade:02d}-" if unidade.modalidade is not None else ""
    total = 0
    for pagina, registros in paginas(_sessao(), unidade.endpoint, unidade.dia, unidade.modalidade, limitador):
        extraido_em = arm.agora_utc()
        linhas = (
            {**registro, "_dia_ref": unidade.dia.isoformat(), "_extraido_em": extraido_em, "_execucao": execucao}
            for registro in registros
        )
        total += arm.gravar_jsonl(f"{pasta}/{prefixo}p{pagina:05d}-{execucao}.jsonl", linhas)
    return total


def extrair(
    landing: str,
    dias: list[date],
    *,
    endpoints: list[str] | None = None,
    modalidades: list[int] | None = None,
    reextrair: set[date] | frozenset = frozenset(),
    forcar: bool = False,
    paralelismo: int = 4,
    requisicoes_por_segundo: float = 2.0,
) -> dict:
    """Extrai os dias pedidos e grava um JSONL por página no volume de landing.

    Um dia já concluído (arquivo de controle presente) é pulado, exceto se estiver em
    `reextrair` (os dias mais recentes, que ainda podem receber atualizações) ou com `forcar`.
    Falhas em algumas consultas não impedem as demais; ao final, se houve falha, levanta erro
    para a tarefa do job ser marcada como falha (e tentada de novo), sem marcar o dia como concluído.
    `requisicoes_por_segundo` vale para todas as threads juntas e cai sozinho quando o PNCP responde 429.
    """
    execucao = arm.id_execucao()
    limitador = Limitador(requisicoes_por_segundo)
    escolhidos = [ENDPOINTS[nome] for nome in (endpoints or list(ENDPOINTS))]
    mods = modalidades or list(MODALIDADES)

    unidades: list[Unidade] = []
    pulados = []
    for endpoint in escolhidos:
        for dia in dias:
            concluido = arm.lote_concluido(landing, FONTE, endpoint.nome, dia.isoformat())
            if concluido and not forcar and dia not in reextrair:
                pulados.append(f"{endpoint.nome}/{dia}")
                continue
            for modalidade in mods if endpoint.por_modalidade else [None]:
                unidades.append(Unidade(endpoint, dia, modalidade))

    log.info("PNCP: %d consultas planejadas, %d dias já concluídos pulados", len(unidades), len(pulados))
    contagem: dict[tuple[str, date], int] = {}
    falhas: dict[tuple[str, date], list[str]] = {}
    with ThreadPoolExecutor(max_workers=max(1, paralelismo)) as executor:
        futuros = {executor.submit(_extrair_unidade, landing, u, execucao, limitador): u for u in unidades}
        for futuro in as_completed(futuros):
            u = futuros[futuro]
            chave = (u.endpoint.nome, u.dia)
            try:
                quantidade = futuro.result()
                contagem[chave] = contagem.get(chave, 0) + quantidade
                log.info("PNCP %s %s modalidade=%s: %d registros", u.endpoint.nome, u.dia, u.modalidade, quantidade)
            except Exception as erro:  # noqa: BLE001 - registramos e seguimos com as demais consultas
                falhas.setdefault(chave, []).append(f"modalidade={u.modalidade}: {erro}")
                log.error("PNCP %s %s modalidade=%s falhou: %s", u.endpoint.nome, u.dia, u.modalidade, erro)

    for endpoint in escolhidos:
        for dia in dias:
            chave = (endpoint.nome, dia)
            planejado = any(u.endpoint is endpoint and u.dia == dia for u in unidades)
            if planejado and chave not in falhas:
                arm.marcar_concluido(
                    landing,
                    FONTE,
                    endpoint.nome,
                    dia.isoformat(),
                    {"registros": contagem.get(chave, 0), "execucao": execucao},
                )

    resumo = {
        "fonte": FONTE,
        "execucao": execucao,
        "consultas": len(unidades),
        "registros": sum(contagem.values()),
        "por_dia": {f"{e}/{d}": n for (e, d), n in sorted(contagem.items())},
        "pulados": pulados,
        "falhas": {f"{e}/{d}": msgs for (e, d), msgs in falhas.items()},
    }
    if falhas:
        log.error("PNCP: resumo parcial %s", resumo)
        raise RuntimeError(f"PNCP: {sum(len(v) for v in falhas.values())} consulta(s) falharam: {resumo['falhas']}")
    return resumo
