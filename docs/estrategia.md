# Estratégia de produto

## Recomendação

Comece com um **SaaS de radar de licitações e contratos para pequenas e médias empresas que vendem ao governo**
(B2G). Use o mesmo motor de dados para vender um **feed de sinais (DaaS)** a bancos, fintechs, seguradoras e
contabilidades.

O SaaS dá volume de clientes e receita recorrente. O DaaS dá contratos de ticket maior, com poucos clientes.
Os dois saem das mesmas tabelas gold deste repositório.

## Por que começar por quem vende ao governo

- **Muitos clientes possíveis.** Todo mês milhares de empresas, a maioria pequenas, assinam contratos com
  prefeituras, estados e a União. A própria `gold_fornecedores_governo` lista essas empresas.
- **Dor diária, com prazo.** Os editais saem todo dia, de milhares de órgãos. No pregão para bens comuns são só
  8 dias úteis entre a publicação e as propostas (Lei 14.133, art. 55). Perder o edital é perder a venda.
  Hoje as empresas pagam alguém para garimpar portais ou assinam serviços de alerta.
- **Disposição a pagar já comprovada.** Há anos existe no Brasil um mercado de serviços pagos de busca e alerta
  de licitações. O cliente já paga; a disputa é por cobertura, relevância e inteligência.
- **Dados completos e gratuitos.** Desde a Lei 14.133, o PNCP reúne editais e contratos de todas as esferas, sem
  chave de acesso. O custo de dados é quase zero, e a base cobre o país inteiro.
- **Retorno fácil de mostrar.** Um contrato ganho paga anos de assinatura.

## Diferenciais

1. **Contratos a vencer.** Quem fornece hoje, quanto vale e quando vence: o vendedor se prepara antes do edital
   sair (`gold_leads_contratos_a_vencer`). Serviços de alerta comuns só mostram o edital depois de publicado.
2. **Inteligência de concorrência.** Quem ganha, de quais órgãos e por quanto (`gold_fornecedores_governo`). Com o
   próximo passo do roadmap (resultados por item), também o preço praticado.
3. **Risco.** Sanções vigentes de concorrentes, parceiros e subcontratados (`gold_sancoes_vigentes`).
4. **Relevância.** Alertas por segmento, UF, esfera e faixa de valor. Depois, também por CNAE e histórico de vitórias.

## Segundo motor: feed de sinais (DaaS)

| Quem compra | Sinais (`gold_sinais`) | Para quê |
|---|---|---|
| Bancos e fintechs de crédito para empresas, FIDCs | `CONTRATO_ASSINADO`, `EMPENHO_FEDERAL`, `PAGAMENTO_FEDERAL` | Capital de giro e antecipação de recebíveis de contratos públicos |
| Seguradoras e corretoras de garantia | `CONTRATO_ASSINADO`; resultados de licitação (roadmap) | Seguro-garantia e garantia de proposta |
| Contabilidades, bancos, maquininhas, software de gestão | `EMPRESA_ABERTA`, `DESENQUADRADA_DO_MEI`, `EXCLUIDA_DO_SIMPLES` | Abertura de conta, contabilidade, troca de regime |
| Compliance e crédito | `SANCAO_VIGENTE` | Due diligence de fornecedores e clientes |

A entrega é por Delta Sharing (o cliente lê na ferramenta dele), por API ou por arquivo, com contrato anual.
`gold_tipos_de_sinal` descreve cada sinal, e `id_sinal` permite entregar só o que é novo.

## Hipóteses de preço (para testar, não são dados de mercado)

| Plano | Para quem | O que inclui | Hipótese a testar |
|---|---|---|---|
| Essencial | PME, 1 usuário | Alertas diários de editais por segmento e UF | Faixa de R$ 100 a 300 por mês |
| Profissional | PME que licita toda semana | + contratos a vencer, concorrentes e sanções, 3 usuários | Faixa de R$ 300 a 900 por mês |
| Equipe e consultorias | Assessorias de licitação | Vários clientes ou perfis, exportação | Por perfil monitorado |
| DaaS | Bancos, seguradoras, fintechs | Feed de sinais com histórico | Contrato anual por tipo de sinal e volume |

Teste os preços na landing page (três planos, com clique em "assinar" levando à lista de espera) antes de
fixá-los.

## Como chegar aos clientes

1. **Lista de prospecção própria.** `gold_fornecedores_governo` já é a lista de clientes ideais, com segmento,
   UF, porte e volume de contratos.
2. **Relatório grátis como isca.** Por e-mail: editais abertos no segmento e UF do prospect e os contratos dos
   concorrentes que vencem nos próximos meses.
3. **Páginas públicas para busca no Google.** Por exemplo, "licitações abertas de {segmento} em {UF}",
   geradas das tabelas gold e atualizadas todo dia.
4. **Parcerias** com assessorias de licitação e contadores, que usam a ferramenta ou revendem.
5. **DaaS** por venda direta a 5 ou 10 contas, com uma amostra real de `gold_sinais` na primeira reunião.

## Validação em 30 dias

- **Semana 1:** 15 a 20 entrevistas com fornecedores tirados da `gold_fornecedores_governo`, variando segmento
  e porte. Pergunte como acham editais hoje, quanto pagam e quantos editais perderam no último trimestre.
- **Semana 2:** landing page com os planos e lista de espera; relatório grátis para 100 prospects. Meça
  respostas e cliques nos planos.
- **Semana 3:** 5 conversas com fintechs, seguradoras ou contabilidades, mostrando dados reais de `gold_sinais`.
- **Semana 4:** beta pago com desconto de fundador. Meta: 10 clientes pagantes ou 2 cartas de intenção de DaaS.

Se menos de 3% dos prospects responderem ao relatório grátis, mude o segmento ou a proposta antes de construir
o app.

## Arquitetura do SaaS

- **Databricks como plataforma de dados** (este repositório): ingestão, pipeline, regras de qualidade
  (expectations), agendamento e alertas de falha.
- **Banco do app:** Lakebase (Postgres gerenciado do Databricks) com tabelas sincronizadas a partir das gold,
  para leituras rápidas das telas e dos alertas. Telas analíticas podem consultar um SQL warehouse serverless.
- **App web multi-cliente fora do Databricks** (por exemplo, Next.js ou FastAPI, com login próprio). O
  Databricks Apps exige login de usuários do workspace: serve para backoffice e demonstrações, não para
  clientes externos.
- **Alertas:** uma tarefa diária cruza `gold_oportunidades` com o perfil de cada cliente e envia e-mail (depois,
  WhatsApp).
- **DaaS:** Delta Sharing aberto e exportações.
- **Custo:** o job roda em serverless no modo STANDARD, e a base da Receita só é reprocessada quando sai um mês novo.

## Riscos e como tratar

| Risco | Tratamento |
|---|---|
| Fonte pública muda de endereço ou formato (a Receita mudou em 2026) | Alertas de falha por e-mail (já configurados), leitura tolerante a colunas novas (VARIANT) e testes |
| LGPD | Minimização no pipeline e pendências jurídicas em [lgpd.md](lgpd.md) |
| Concorrentes estabelecidos em alertas | Diferenciar por contratos a vencer, concorrência, sanções e sinais |
| Municípios pequenos fora do PNCP até abril de 2027 | Diários oficiais municipais (Querido Diário) no roadmap |
| Classificação de segmentos por palavras-chave | Testes de regressão e, depois, `ai_classify` com exemplos rotulados |
