"""Classificação do objeto de licitações e contratos em segmentos de mercado.

Regras por palavras-chave sobre o texto normalizado (minúsculas, sem acentos): transparentes,
baratas e fáceis de ajustar. A ordem importa: `segmento_principal` é o primeiro segmento que casar
(do mais específico para o mais genérico); `segmentos` guarda todos os que casaram.

Evolução prevista: trocar por ai_classify / embeddings quando houver exemplos rotulados pelos clientes.
As mesmas regras rodam em Python puro (`classificar`), o que permite testá-las sem Spark.
"""

from __future__ import annotations

import re
from dataclasses import dataclass


@dataclass(frozen=True)
class Segmento:
    codigo: str
    rotulo: str
    padroes: tuple[str, ...]

    @property
    def regex(self) -> str:
        return "|".join(f"(?:{p})" for p in self.padroes)


SEGMENTOS: tuple[Segmento, ...] = (
    Segmento(
        "locacao_imoveis",
        "Locação de imóveis",
        (r"(locacao|aluguel) de (um |uma )?(imove|predio|sala|galpao|espaco fisico)",),
    ),
    Segmento(
        "obras_engenharia",
        "Obras e serviços de engenharia",
        (
            r"\bobras?\b",
            r"construcao",
            r"\breforma",
            r"paviment",
            r"recapeament",
            r"drenagem",
            r"engenharia",
            r"edificac",
            r"\bampliacao\b",
            r"terraplenag",
            r"\bpontes?\b",
            r"calcament",
            r"asfalt",
        ),
    ),
    Segmento(
        "materiais_construcao",
        "Materiais de construção e manutenção predial",
        (
            r"materia(l|is) de construcao",
            r"\bcimento\b",  # sem as fronteiras casaria com "forne-cimento"
            r"\btintas?\b",
            r"material hidraulico",
            r"ferragens",
            r"manutencao predial",
            r"\bareia\b",
            r"\bbrita\b",
            r"tijolo",
        ),
    ),
    Segmento(
        "veiculos_combustiveis",
        "Veículos, frota e combustíveis",
        (
            r"veicul",
            r"automove",
            r"\bonibus\b",
            r"ambulanc",
            r"caminh(ao|oes)",
            r"\bpneus?\b",
            r"combustive",
            r"gasolina",
            r"\bdiesel\b",
            r"etanol",
            r"lubrificant",
            r"\bfrota\b",
            r"motociclet",
        ),
    ),
    Segmento(
        "alimentacao",
        "Alimentação e gêneros alimentícios",
        (
            r"generos? alimenticios?",
            r"(?<!fonte de )(?<!fontes de )alimenta(?!dor)",  # não "fonte de alimentação" nem "alimentador"
            r"merenda",
            r"refeic",
            r"hortifrut",
            r"\bcarnes?\b",
            r"\blanches?\b",
            r"cestas? basicas?",
            r"\bleite\b",
            r"panificac",
            r"\bcafe\b",
            r"agua mineral",
        ),
    ),
    Segmento(
        "saude",
        "Saúde: medicamentos, insumos e serviços",
        (
            r"medicament",
            r"farmac",
            r"hospitalar",  # "hospital" sozinho costuma ser só o local de entrega
            # Citar o órgão ("para a Secretaria de Saúde") não faz da compra um item de saúde.
            r"(?<!secretaria de )(?<!secretaria municipal de )(?<!fundo municipal de )\bsaude\b",
            r"odontolog",
            r"analises clinicas",
            r"exames? laborator",
            r"\bexames?\b",
            r"material medico",
            r"insumos? (medico|hospitalar)",
            r"oxigenio",
            r"curativ",
            r"seringa",
            r"\borteses?\b",
            r"\bproteses?\b",
            r"\bclinic",
            r"\bvacina",
            r"enfermag",
            r"fisioterap",
        ),
    ),
    Segmento(
        "ti_telecom",
        "Tecnologia da informação e telecomunicações",
        (
            r"software",
            r"informatica",
            r"computador",
            r"notebook",
            r"\bsistemas? (de gestao|integrados?|informatizados?|de informac)",  # não "sistema de abastecimento"
            r"licenc(a|as|iamento) de (uso|software|programa)",
            r"tecnologia da informacao",
            r"\btic\b",
            r"internet",
            r"telefon",
            r"telecomunica",
            r"\brede (logica|de dados)",
            r"servidor(es)? de (rede|dados|aplicac)",
            r"impressora",
            r"\bnuvem\b",
            r"\bcloud\b",
            r"desenvolvimento de (sistema|aplicativo|software)",
        ),
    ),
    Segmento(
        "limpeza_facilities",
        "Limpeza, conservação e facilities",
        (
            r"limpeza",
            r"higien",
            r"conservacao",
            r"zeladoria",
            r"jardinag",
            r"copeira",
            r"dedetiza",
            r"desinsetiza",
            r"lavanderia",
        ),
    ),
    Segmento(
        "seguranca",
        "Vigilância e segurança patrimonial",
        (
            r"vigilancia (armada|desarmada|patrimonial|ostensiva)",
            r"servicos? de vigilancia",
            r"seguranca (patrimonial|privada)",
            r"monitoramento (eletronico|por cameras)",
            r"\bcftv\b",
            r"\balarmes?\b",
            r"\bportaria\b",
        ),
    ),
    Segmento(
        "mao_de_obra",
        "Mão de obra terceirizada e apoio administrativo",
        (
            r"mao de obra",
            r"terceiriza",
            r"apoio administrativo",
            r"recepcionist",
            r"\bmotoristas?\b",
            r"servicos continuados",
            r"dedicacao exclusiva",
            r"postos? de trabalho",
        ),
    ),
    Segmento(
        "material_escritorio",
        "Material de expediente e gráfico",
        (
            r"material de expediente",
            r"\bexpediente\b",
            r"\bpapel\b",
            r"\btoner",
            r"cartuch",
            r"grafic",
            r"\bimpress(ao|os)\b",
        ),
    ),
    Segmento(
        "mobiliario_equipamentos",
        "Mobiliário, máquinas e equipamentos",
        (
            r"mobiliario",
            r"\bmoveis\b",
            r"\bcadeiras?\b",
            r"\bmesas?\b",
            r"armario",
            r"\bequipamentos?\b",
            r"\bmaquinas?\b",
            r"\btrator",
            r"retroescavadeira",
            r"ar(es)? condicionado",
            r"eletrodomestic",
            r"\bgeradores?\b",
        ),
    ),
    Segmento(
        "educacao",
        "Educação e material didático",
        (
            r"didatic",
            r"\blivros?\b",
            r"uniformes?",
            r"kits? escolar",
            r"transporte escolar",
            r"material escolar",
            r"\bensino\b",
            r"pedagogic",
            r"\bescolas?\b",
        ),
    ),
    Segmento(
        "eventos_comunicacao",
        "Eventos, publicidade e comunicação",
        (
            r"\beventos?\b",
            r"publicidade",
            r"propaganda",
            r"comunicacao (social|visual)",
            r"sonorizac",
            r"\bpalco",
            r"\bshows?\b",
            r"divulgac",
            r"marketing",
            r"\bbuffet\b",
            r"decoracao",
        ),
    ),
    Segmento(
        "energia_iluminacao",
        "Energia, iluminação e serviços elétricos",
        (
            r"energia (eletrica|solar|fotovoltaica)",
            r"fotovolt",
            r"usina solar",
            r"iluminacao",
            r"luminaria",
            r"\bled\b",
            r"eletric",
            r"subestac",
        ),
    ),
    Segmento(
        "saneamento_residuos",
        "Saneamento, água e resíduos",
        (
            r"saneamento",
            r"abastecimento de agua",
            r"esgot",
            r"residuos",
            r"coleta de lixo",
            r"aterro sanitario",
            r"\blixo\b",
            r"reciclag",
        ),
    ),
    Segmento(
        "consultoria_treinamento",
        "Consultoria, assessoria e capacitação",
        (
            r"consultoria",
            r"assessoria",
            r"auditoria",
            r"capacitac",
            r"treinamento",
            r"\bcursos?\b",
            r"palestra",
            r"pericia",
        ),
    ),
    Segmento(
        "servicos_financeiros",
        "Seguros, serviços bancários e benefícios",
        (
            r"\bseguros?\b",
            r"seguradora",
            r"bancari",
            r"folha de pagamento",
            r"cartao (alimentacao|refeicao|combustivel)",
            r"administracao de (cartao|beneficio)",
        ),
    ),
    Segmento(
        "agro_ambiente",
        "Agropecuária e meio ambiente",
        (
            r"agricol",
            r"\bsementes?\b",
            r"\bmudas?\b",
            r"fertiliz",
            r"veterinar",
            r"\bracao\b",
            r"ambiental",
            r"reflorestamento",
        ),
    ),
)

OUTROS = "outros"
ROTULOS = {s.codigo: s.rotulo for s in SEGMENTOS} | {OUTROS: "Outros"}

_ACENTOS = str.maketrans(
    "ÁÀÃÂÄÉÈÊËÍÌÎÏÓÒÕÔÖÚÙÛÜÇÑáàãâäéèêëíìîïóòõôöúùûüçñ", "AAAAAEEEEIIIIOOOOOUUUUCNaaaaaeeeeiiiiooooouuuucn"
)
_COMPILADOS = tuple((s.codigo, re.compile(s.regex)) for s in SEGMENTOS)


def normalizar(texto: str) -> str:
    """Mesma normalização de comum.texto.normalizar, em Python."""
    return texto.translate(_ACENTOS).lower()


def classificar(texto: str | None) -> list[str]:
    """Todos os segmentos que casam com o texto, na ordem de prioridade."""
    if not texto:
        return []
    normal = normalizar(texto)
    return [codigo for codigo, regex in _COMPILADOS if regex.search(normal)]


def principal(texto: str | None) -> str:
    achados = classificar(texto)
    return achados[0] if achados else OUTROS


def coluna_segmentos(texto_normalizado):
    """array<string> com os segmentos que casam com uma coluna de texto já normalizada."""
    from pyspark.sql import functions as F

    candidatos = [F.when(texto_normalizado.rlike(s.regex), F.lit(s.codigo)) for s in SEGMENTOS]
    return F.filter(F.array(*candidatos), lambda codigo: codigo.isNotNull())


def coluna_segmento_principal(segmentos):
    from pyspark.sql import functions as F

    return F.coalesce(F.try_element_at(segmentos, F.lit(1)), F.lit(OUTROS))


def coluna_rotulo_segmento(codigo):
    """Rótulo legível: 'ti_telecom' -> 'Tecnologia da informação e telecomunicações'."""
    from pyspark.sql import functions as F

    rotulos = F.create_map(*[F.lit(valor) for par in ROTULOS.items() for valor in par])
    return F.coalesce(F.try_element_at(rotulos, codigo), F.lit(ROTULOS[OUTROS]))
