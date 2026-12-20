"""Pontos de entrada das tarefas python_wheel_task do job radar_diario.

Os parâmetros chegam como --nome=valor (named_parameters do job). Parâmetros desconhecidos
são ignorados, para que um parâmetro novo no job não quebre tarefas antigas.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
from datetime import date, datetime, timedelta, timezone

from . import cgu as fonte_cgu
from . import pncp as fonte_pncp
from . import receita as fonte_receita
from .armazenamento import caminho_landing

log = logging.getLogger("radar")

BRASILIA = timezone(timedelta(hours=-3))  # sem horário de verão desde 2019
JANELA_MINIMA_CGU = 7  # os arquivos da CGU saem com 2 a 4 dias de atraso


def hoje_brasilia() -> date:
    return datetime.now(BRASILIA).date()


def janela_de_dias(dias: int, inicio: date | None, fim: date | None, hoje: date) -> list[date]:
    """Sem datas, devolve os `dias` dias que terminam ontem; com datas, o intervalo fechado pedido."""
    fim = fim or hoje - timedelta(days=1)
    inicio = inicio or fim - timedelta(days=max(1, dias) - 1)
    if inicio > fim:
        raise ValueError(f"data_inicio ({inicio}) é posterior a data_fim ({fim}).")
    return [inicio + timedelta(days=i) for i in range((fim - inicio).days + 1)]


def _bool(valor) -> bool:
    return str(valor).strip().lower() in {"1", "true", "sim", "s", "yes", "y"}


def _data(valor) -> date | None:
    texto = (valor or "").strip()
    return date.fromisoformat(texto) if texto else None


def _lista(valor) -> list[str]:
    """'a,b', 'a+b', 'a;b' ou 'a b'. O '+' serve na CLI, onde a vírgula separa os parâmetros de --params."""
    return [item for item in re.split(r"[,;+\s]+", valor or "") if item]


def _inteiro(valor, padrao: int) -> int:
    texto = str(valor or "").strip()
    return int(texto) if texto else padrao


def _preparar(nome: str, argv, configurar) -> tuple[argparse.Namespace, str]:
    logging.basicConfig(
        level=logging.INFO, stream=sys.stdout, force=True, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(prog=nome)
    parser.add_argument("--catalogo", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--volume", default="landing")
    configurar(parser)
    args, ignorados = parser.parse_known_args(argv)
    if ignorados:
        log.info("Parâmetros ignorados por %s: %s", nome, ignorados)
    landing = caminho_landing(args.catalogo, args.schema, args.volume)
    if not os.path.isdir(landing):
        raise FileNotFoundError(f"Volume {landing} não encontrado: faça o deploy do bundle (ele cria o volume).")
    return args, landing


def _publicar(resumo: dict) -> dict:
    print(json.dumps(resumo, ensure_ascii=False, indent=1, default=str))
    return resumo


def pncp(argv=None) -> dict:
    def configurar(p):
        p.add_argument("--dias", default="2")
        p.add_argument("--data_inicio", default="")
        p.add_argument("--data_fim", default="")
        p.add_argument("--forcar", default="false")
        p.add_argument("--endpoints", default="contratacoes,contratos")
        p.add_argument("--modalidades", default="")
        p.add_argument("--paralelismo", default="4")

    args, landing = _preparar("radar-pncp", argv, configurar)
    hoje = hoje_brasilia()
    dias = janela_de_dias(_inteiro(args.dias, 2), _data(args.data_inicio), _data(args.data_fim), hoje)
    # Ontem e anteontem são sempre reextraídos: o PNCP ainda pode registrar alterações nesses dias.
    reextrair = set() if _data(args.data_inicio) else {hoje - timedelta(days=1), hoje - timedelta(days=2)}
    return _publicar(
        fonte_pncp.extrair(
            landing,
            dias,
            endpoints=_lista(args.endpoints) or None,
            modalidades=[int(m) for m in _lista(args.modalidades)] or None,
            reextrair=reextrair,
            forcar=_bool(args.forcar),
            paralelismo=_inteiro(args.paralelismo, 4),
        )
    )


def cgu(argv=None) -> dict:
    def configurar(p):
        p.add_argument("--dias", default="2")
        p.add_argument("--data_inicio", default="")
        p.add_argument("--data_fim", default="")
        p.add_argument("--forcar", default="false")
        p.add_argument("--conjuntos", default="despesas,sancoes")

    args, landing = _preparar("radar-cgu", argv, configurar)
    hoje = hoje_brasilia()
    if _data(args.data_inicio):
        dias = janela_de_dias(0, _data(args.data_inicio), _data(args.data_fim), hoje)
    else:
        dias = janela_de_dias(max(_inteiro(args.dias, 2), JANELA_MINIMA_CGU), None, None, hoje)
    conjuntos = set(_lista(args.conjuntos))
    resumo = {"fonte": "cgu"}
    if "despesas" in conjuntos:
        resumo["despesas"] = fonte_cgu.baixar_despesas(landing, dias, forcar=_bool(args.forcar))
    if "sancoes" in conjuntos:
        resumo["sancoes"] = fonte_cgu.baixar_sancoes(landing, hoje, forcar=_bool(args.forcar))
    return _publicar(resumo)


def receita(argv=None) -> dict:
    def configurar(p):
        p.add_argument("--cnpj_mes", default="")
        p.add_argument("--cnpj_arquivos", default="")
        p.add_argument("--cnpj_forcar", default="false")
        p.add_argument("--cnpj_token", default=fonte_receita.TOKEN_PADRAO)
        p.add_argument("--incluir_socios", default="false")
        p.add_argument("--tmp_dir", default="")

    args, landing = _preparar("radar-receita", argv, configurar)
    return _publicar(
        fonte_receita.baixar_mes(
            landing,
            mes=args.cnpj_mes.strip() or None,
            arquivos=set(_lista(args.cnpj_arquivos)) or None,
            incluir_socios=_bool(args.incluir_socios),
            forcar=_bool(args.cnpj_forcar),
            token=args.cnpj_token.strip() or fonte_receita.TOKEN_PADRAO,
            tmpdir=args.tmp_dir.strip() or None,
        )
    )
