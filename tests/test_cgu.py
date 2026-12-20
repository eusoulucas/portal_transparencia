import io
import json
import zipfile
from datetime import date

from radar import armazenamento as arm
from radar import cgu

CABECALHO_EMPENHO = '"Código Empenho";"Data Emissão";"Valor do Empenho Convertido pra R$";"Observação"\r\n'


def _csv(cabecalho, *linhas):
    return (cabecalho + "".join(linhas)).encode("cp1252")


def _ler_jsonl(caminho):
    with open(caminho, encoding="utf-8") as arquivo:
        return [json.loads(linha) for linha in arquivo]


def test_csv_para_jsonl(tmp_path):
    origem = io.BytesIO(
        _csv(
            CABECALHO_EMPENHO,
            '"E1";"16/12/2026";"-791,64";"Ação de manutenção"\r\n',
            "\r\n",
            '"E2";"16/12/2026";"";"x";"campo a mais"\r\n',
        )
    )
    destino = str(tmp_path / "saida.jsonl")

    assert cgu.csv_para_jsonl(origem, destino, {"_dia_ref": "2026-12-16"}) == 2

    primeiro, segundo = _ler_jsonl(destino)
    assert primeiro == {
        "codigo_empenho": "E1",
        "data_emissao": "16/12/2026",
        "valor_do_empenho_convertido_pra_r": "-791,64",
        "observacao": "Ação de manutenção",
        "_dia_ref": "2026-12-16",
    }
    assert segundo["valor_do_empenho_convertido_pra_r"] is None
    assert segundo["_excedente"] == ["campo a mais"]


def _zip_despesas(caminho, dia):
    with zipfile.ZipFile(caminho, "w") as zf:
        zf.writestr(f"{dia:%Y%m%d}_Despesas_Empenho.csv", _csv(CABECALHO_EMPENHO, '"E1";"01/12/2026";"10,00";""\r\n'))
        zf.writestr(
            f"{dia:%Y%m%d}_Despesas_Pagamento.csv",
            _csv('"Código Pagamento";"Valor do Pagamento Convertido pra R$"\r\n', '"P1";"5,00"\r\n', '"P2";"6,00"\r\n'),
        )
        zf.writestr(f"{dia:%Y%m%d}_Despesas_Liquidacao.csv", b"ignorado")


def test_baixar_despesas(monkeypatch, tmp_path):
    landing = str(tmp_path / "landing")
    publicado, nao_publicado = date(2026, 12, 1), date(2026, 12, 2)
    pedidos = []

    def baixar_falso(sessao, url, destino, *, ausentes):
        pedidos.append(url)
        if url.endswith("20261202"):
            return None  # 403: arquivo do dia ainda não publicado
        _zip_despesas(destino, publicado)
        return 123

    monkeypatch.setattr(cgu, "baixar", baixar_falso)
    resumo = cgu.baixar_despesas(landing, [publicado, nao_publicado], sessao=object(), tmpdir=str(tmp_path))

    assert pedidos[0] == "https://portaldatransparencia.gov.br/download-de-dados/despesas/20261201"
    assert resumo["baixados"] == {"2026-12-01": {"despesas_empenho": 1, "despesas_pagamento": 2}}
    assert resumo["indisponiveis"] == ["2026-12-02"]
    assert arm.lote_concluido(landing, "cgu", "despesas", "2026-12-01")
    assert not arm.lote_concluido(landing, "cgu", "despesas", "2026-12-02")

    # Na próxima execução o dia concluído é pulado e o pendente é tentado de novo
    pedidos.clear()
    resumo = cgu.baixar_despesas(landing, [publicado, nao_publicado], sessao=object(), tmpdir=str(tmp_path))
    assert resumo["pulados"] == ["2026-12-01"]
    assert len(pedidos) == 1


def test_baixar_sancoes_pega_o_dia_publicado_mais_recente(monkeypatch, tmp_path):
    landing = str(tmp_path / "landing")

    def baixar_falso(sessao, url, destino, *, ausentes):
        if url.endswith("20261220"):
            return None
        conjunto = url.split("/")[-2]
        with zipfile.ZipFile(destino, "w") as zf:
            zf.writestr(
                f"20261219_{conjunto.upper()}.csv", _csv('"CÓDIGO DA SANÇÃO";"TIPO DE PESSOA"\r\n', '"1";"J"\r\n')
            )
        return 1

    monkeypatch.setattr(cgu, "baixar", baixar_falso)
    resumo = cgu.baixar_sancoes(landing, date(2026, 12, 20), sessao=object(), tmpdir=str(tmp_path))

    assert resumo == {"ceis": "2026-12-19: 1 registros", "cnep": "2026-12-19: 1 registros"}
    linhas = _ler_jsonl(f"{landing}/cgu/ceis/dia=2026-12-19/ceis_20261219.jsonl")
    assert linhas[0]["codigo_da_sancao"] == "1"
    assert arm.lote_concluido(landing, "cgu", "cnep", "2026-12-19")
