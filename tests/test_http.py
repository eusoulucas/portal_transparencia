import pytest
import requests

from radar.http import ErroHTTP, Limitador, baixar, requisitar


class Resposta:
    def __init__(self, status=200, corpo=b"", cabecalhos=None, pedacos=None, erro_no_meio=None):
        self.status_code = status
        self.content = corpo
        self.text = corpo.decode("utf-8", "replace")
        self.headers = cabecalhos or {}
        self._pedacos = pedacos if pedacos is not None else [corpo]
        self._erro = erro_no_meio

    def iter_content(self, chunk_size=None):
        yield from self._pedacos
        if self._erro:
            raise self._erro

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class Sessao:
    """Devolve as respostas (ou levanta as exceções) na ordem dada e registra as chamadas."""

    def __init__(self, *roteiro):
        self.roteiro = list(roteiro)
        self.chamadas = []

    def request(self, metodo, url, **kwargs):
        self.chamadas.append((metodo, url, kwargs))
        item = self.roteiro.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_tenta_de_novo_em_429_respeitando_retry_after():
    esperas = []
    sessao = Sessao(Resposta(429, cabecalhos={"Retry-After": "7"}), Resposta(200, b"ok"))
    assert requisitar(sessao, "GET", "https://x", dormir=esperas.append).status_code == 200
    assert esperas == [7.0]


def test_tenta_de_novo_em_erro_de_rede_e_5xx():
    esperas = []
    sessao = Sessao(requests.ConnectionError("caiu"), Resposta(503), Resposta(200, b"ok"))
    assert requisitar(sessao, "GET", "https://x", dormir=esperas.append).status_code == 200
    assert len(esperas) == 2


class Relogio:
    def __init__(self):
        self.agora = 100.0

    def __call__(self):
        return self.agora

    def dormir(self, segundos):
        self.agora += segundos


def test_limitador_espaca_as_requisicoes_e_freia_todas_depois_de_429():
    relogio = Relogio()
    limitador = Limitador(2.0, relogio=relogio, dormir=relogio.dormir)
    for _ in range(3):
        limitador.aguardar()
    assert relogio.agora == pytest.approx(101.0)  # 2 por segundo: 0; 0,5; 1,0

    limitador.frear(30)
    limitador.aguardar()
    assert relogio.agora == pytest.approx(131.0)
    assert limitador.intervalo == pytest.approx(1.0)  # o ritmo cai pela metade...

    limitador.sucesso()
    assert limitador.intervalo == pytest.approx(0.95)  # ...e volta aos poucos


def test_429_sem_retry_after_espera_mais_e_freia_o_limitador():
    esperas = []
    relogio = Relogio()
    limitador = Limitador(1000.0, relogio=relogio, dormir=relogio.dormir)
    sessao = Sessao(Resposta(429), Resposta(200, b"ok"))
    requisitar(sessao, "GET", "https://x", limitador=limitador, dormir=esperas.append)
    assert 15 * 0.75 <= esperas[0] <= 15 * 1.25
    assert limitador.intervalo > limitador.intervalo_base


def test_status_ausente_devolve_none():
    assert requisitar(Sessao(Resposta(204)), "GET", "https://x", ausentes=(204,)) is None


def test_erro_4xx_nao_tenta_de_novo():
    sessao = Sessao(Resposta(400, b"tamanho de pagina invalido"))
    with pytest.raises(ErroHTTP) as erro:
        requisitar(sessao, "GET", "https://x", dormir=lambda _: None)
    assert erro.value.status == 400
    assert len(sessao.chamadas) == 1


def test_esgota_as_tentativas():
    esperas = []
    sessao = Sessao(*[requests.Timeout("lento")] * 3)
    with pytest.raises(ErroHTTP):
        requisitar(sessao, "GET", "https://x", tentativas=3, dormir=esperas.append)
    assert len(esperas) == 2


def test_baixar_retoma_de_onde_parou(tmp_path):
    destino = tmp_path / "arquivo.zip"
    sessao = Sessao(
        Resposta(
            200,
            cabecalhos={"Content-Length": "10"},
            pedacos=[b"abcd"],
            erro_no_meio=requests.exceptions.ChunkedEncodingError("conexão interrompida"),
        ),
        Resposta(206, cabecalhos={"Content-Range": "bytes 4-9/10", "Content-Length": "6"}, pedacos=[b"efghij"]),
    )
    assert baixar(sessao, "https://x/arquivo.zip", str(destino), dormir=lambda _: None) == 10
    assert destino.read_bytes() == b"abcdefghij"
    assert sessao.chamadas[1][2]["headers"] == {"Range": "bytes=4-"}
    assert not (tmp_path / "arquivo.zip.part").exists()


def test_baixar_arquivo_ainda_nao_publicado(tmp_path):
    destino = tmp_path / "x.zip"
    assert baixar(Sessao(Resposta(403)), "https://x", str(destino), ausentes=(403,)) is None
    assert not destino.exists()
