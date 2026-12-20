from radar import receita

PROPFIND = b"""<?xml version="1.0"?>
<d:multistatus xmlns:d="DAV:">
  <d:response>
    <d:href>/public.php/webdav/Dados/Cadastros/CNPJ/2026-12/</d:href>
    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/Dados/Cadastros/CNPJ/2026-12/Empresas1.zip</d:href>
    <d:propstat><d:prop>
      <d:resourcetype/><d:getcontentlength>320000000</d:getcontentlength>
      <d:getlastmodified>Sun, 13 Dec 2026 10:00:00 GMT</d:getlastmodified>
    </d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/Dados/Cadastros/CNPJ/2026-12/Layout%20CNPJ.pdf</d:href>
    <d:propstat><d:prop><d:resourcetype/><d:getcontentlength>1000</d:getcontentlength></d:prop></d:propstat>
  </d:response>
</d:multistatus>"""

ZIPS = [
    {"nome": "Estabelecimentos0.zip", "tamanho": 2_245_000_000},
    {"nome": "Empresas1.zip", "tamanho": 320_000_000},
    {"nome": "Socios0.zip", "tamanho": 660_000_000},
    {"nome": "Cnaes.zip", "tamanho": 22_000},
    {"nome": "Simples.zip", "tamanho": 301_000_000},
]


def test_parse_propfind():
    itens = receita.parse_propfind(PROPFIND)
    assert [(i["nome"], i["pasta"], i["tamanho"]) for i in itens] == [
        ("2026-12", True, None),
        ("Empresas1.zip", False, 320_000_000),
        ("Layout CNPJ.pdf", False, 1000),
    ]


def test_prefixo_do_zip():
    assert receita.prefixo_do_zip("Estabelecimentos3.zip") == "Estabelecimentos"
    assert receita.prefixo_do_zip("Simples.zip") == "Simples"
    assert receita.prefixo_do_zip("Layout CNPJ.pdf") is None
    assert receita.prefixo_do_zip("Outra9.zip") is None


def test_selecionar_por_padrao_deixa_socios_de_fora_e_comeca_pelos_menores():
    nomes = [item["nome"] for _, item in receita.selecionar(ZIPS, None, incluir_socios=False)]
    assert nomes == ["Cnaes.zip", "Simples.zip", "Empresas1.zip", "Estabelecimentos0.zip"]
    assert "Socios0.zip" in [item["nome"] for _, item in receita.selecionar(ZIPS, None, incluir_socios=True)]


def test_selecionar_por_nome_ou_prefixo():
    escolhidos = receita.selecionar(ZIPS, {"Empresas1", "Simples"}, incluir_socios=False)
    assert [(prefixo, item["nome"]) for prefixo, item in escolhidos] == [
        ("Simples", "Simples.zip"),
        ("Empresas", "Empresas1.zip"),
    ]
