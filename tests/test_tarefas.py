from datetime import date

import pytest

from radar.tarefas import _bool, _lista, janela_de_dias

HOJE = date(2026, 12, 20)


def test_janela_padrao_termina_ontem():
    assert janela_de_dias(2, None, None, HOJE) == [date(2026, 12, 18), date(2026, 12, 19)]


def test_janela_com_datas_e_um_intervalo_fechado():
    assert janela_de_dias(2, date(2026, 12, 1), date(2026, 12, 3), HOJE) == [
        date(2026, 12, 1),
        date(2026, 12, 2),
        date(2026, 12, 3),
    ]


def test_janela_invertida():
    with pytest.raises(ValueError):
        janela_de_dias(1, date(2026, 12, 5), date(2026, 12, 1), HOJE)


@pytest.mark.parametrize(
    ("valor", "esperado"),
    [
        ("Cnaes,Simples", ["Cnaes", "Simples"]),
        ("Cnaes+Simples+Empresas1", ["Cnaes", "Simples", "Empresas1"]),
        (" a ; b  c ", ["a", "b", "c"]),
        ("", []),
        (None, []),
    ],
)
def test_lista(valor, esperado):
    assert _lista(valor) == esperado


def test_bool():
    assert _bool("true") and _bool("Sim") and _bool(" 1 ")
    assert not _bool("false") and not _bool("")
