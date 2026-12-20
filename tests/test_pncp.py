import json
from datetime import date

import pytest

from radar import armazenamento as arm
from radar import pncp

DIA = date(2026, 12, 1)


class Resposta:
    def __init__(self, corpo):
        self._corpo = corpo
        self.content = json.dumps(corpo).encode()

    def json(self):
        return self._corpo


def api_falsa(total_paginas, chamadas, falhar_modalidade=None):
    """Imita a API de consulta: `total_paginas` páginas com 2 registros (0 = HTTP 204)."""

    def requisitar(sessao, metodo, url, *, params, ausentes, **_):
        chamadas.append((url, dict(params)))
        modalidade = params.get("codigoModalidadeContratacao")
        if falhar_modalidade is not None and modalidade == falhar_modalidade:
            raise RuntimeError("timeout")
        if total_paginas == 0:
            return None
        pagina = params["pagina"]
        registros = [{"numeroControlePNCP": f"m{modalidade}-p{pagina}-{i}"} for i in range(2)]
        return Resposta({"data": registros, "totalPaginas": total_paginas, "paginasRestantes": total_paginas - pagina})

    return requisitar


def test_paginas_percorre_ate_a_ultima(monkeypatch):
    chamadas = []
    monkeypatch.setattr(pncp, "requisitar", api_falsa(3, chamadas))
    assert [pagina for pagina, _ in pncp.paginas(None, pncp.ENDPOINTS["contratos"], DIA)] == [1, 2, 3]
    assert chamadas[0][1] == {"dataInicial": "20261201", "dataFinal": "20261201", "tamanhoPagina": 500, "pagina": 1}


def test_paginas_dia_sem_registros(monkeypatch):
    monkeypatch.setattr(pncp, "requisitar", api_falsa(0, []))
    assert list(pncp.paginas(None, pncp.ENDPOINTS["contratacoes"], DIA, 6)) == []


def test_extrair_grava_jsonl_e_marca_o_dia(monkeypatch, tmp_path):
    landing = str(tmp_path)
    chamadas = []
    monkeypatch.setattr(pncp, "requisitar", api_falsa(2, chamadas))

    resumo = pncp.extrair(landing, [DIA], endpoints=["contratos"], paralelismo=2)

    assert resumo["registros"] == 4
    arquivos = sorted((tmp_path / "pncp" / "contratos" / "dia=2026-12-01").glob("*.jsonl"))
    assert [a.name[:6] for a in arquivos] == ["p00001", "p00002"]
    linha = json.loads(arquivos[0].read_text(encoding="utf-8").splitlines()[0])
    assert linha["_dia_ref"] == "2026-12-01"
    assert linha["_execucao"] == resumo["execucao"]
    assert arm.lote_concluido(landing, "pncp", "contratos", "2026-12-01")

    # Dia concluído é pulado, a não ser que esteja em `reextrair`
    chamadas.clear()
    assert pncp.extrair(landing, [DIA], endpoints=["contratos"])["pulados"] == ["contratos/2026-12-01"]
    assert chamadas == []
    pncp.extrair(landing, [DIA], endpoints=["contratos"], reextrair={DIA})
    assert len(chamadas) == 2


def test_extrair_com_falha_nao_marca_o_dia(monkeypatch, tmp_path):
    landing = str(tmp_path)
    monkeypatch.setattr(pncp, "requisitar", api_falsa(1, [], falhar_modalidade=6))

    with pytest.raises(RuntimeError, match="falharam"):
        pncp.extrair(landing, [DIA], endpoints=["contratacoes"], modalidades=[6, 8])

    assert not arm.lote_concluido(landing, "pncp", "contratacoes", "2026-12-01")
    assert list((tmp_path / "pncp" / "contratacoes" / "dia=2026-12-01").glob("m08-*.jsonl"))
