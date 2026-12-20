# Radar: leads a partir de dados abertos

O Radar cruza dados públicos de compras do governo, despesas federais, sanções e o cadastro de CNPJ. Com isso
gera **oportunidades e listas de leads** para empresas que vendem ao governo e para quem vende a elas
(bancos, seguradoras, contabilidades e fornecedores B2B). Tudo roda no Databricks, com código e deploy versionados no GitHub.

Estratégia de produto: [docs/estrategia.md](docs/estrategia.md) · Fontes: [docs/fontes.md](docs/fontes.md) ·
LGPD: [docs/lgpd.md](docs/lgpd.md)

## O que ele entrega

| Tabela | O que é | Para quem |
|---|---|---|
| `gold_oportunidades` | Licitações com propostas abertas agora, de todas as esferas, com prazo, valor e segmento | Empresas que vendem ao governo (SaaS B2G) |
| `gold_leads_contratos_a_vencer` | Contratos que vencem em até 180 dias: o órgão vai recontratar | Concorrentes, consultorias de licitação |
| `gold_fornecedores_governo` | Perfil de cada fornecedor: contratos, órgãos clientes, pagamentos federais, sanções | Inteligência competitiva, prospecção |
| `gold_leads_garantia_credito` | Quem acabou de assinar contrato público, com score de 0 a 100 e os motivos | Bancos, fintechs, seguradoras |
| `gold_leads_novas_empresas` | Empresas abertas nos últimos 90 dias | Contabilidades, bancos, software de gestão |
| `gold_sinais` | Feed de eventos por CNPJ (contrato assinado, pagamento, empenho, sanção, abertura, saída do Simples/MEI) | DaaS: assinatura de sinais |
| `gold_mercado_publico_mensal`, `gold_afinidade_cnae_segmento` | Tamanho do mercado público e perfil de quem vende em cada segmento | Planejamento comercial |
| `gold_empresas`, `gold_contratos`, `gold_sancoes_vigentes` | Dimensões que alimentam as demais | Todas |

## Arquitetura

```mermaid
flowchart LR
  subgraph Fontes["Fontes abertas"]
    PNCP["PNCP<br/>editais e contratos"]
    CGU["CGU<br/>despesas e sanções"]
    RFB["Receita Federal<br/>CNPJ"]
  end
  subgraph DBX["Databricks"]
    JOB["Job radar_diario<br/>ingestão em Python"] --> VOL[("Volume landing")]
    VOL --> BR["bronze_*"] --> SI["silver_*"] --> GO["gold_*"]
  end
  PNCP --> JOB
  CGU --> JOB
  RFB --> JOB
  GO --> SAAS["SaaS<br/>Lakebase ou SQL warehouse"]
  GO --> DAAS["DaaS<br/>Delta Sharing"]
```

- **Ingestão** (`src/radar`, pacote Python instalado nas tarefas do job): baixa as fontes com novas tentativas
  e retomada de download, e grava no volume `landing` um arquivo de controle por lote concluído.
- **Pipeline** (`src/pipelines/radar`, Lakeflow Spark Declarative Pipelines, serverless):
  - **bronze**: Auto Loader lendo JSONL como VARIANT;
  - **silver**: Auto CDC, mantendo a versão mais recente de editais, contratos e despesas, e o histórico
    (SCD2) de estabelecimentos e sanções;
  - **gold**: views materializadas com as regras de negócio.
- **Orquestração** (`resources/`, Declarative Automation Bundle): job diário às 6h30 (Brasília), com as três
  ingestões em paralelo e depois o pipeline.

## Onde ver no Databricks

As mudanças só aparecem no workspace **depois de um deploy** (`databricks bundle deploy`, ou o botão de
deploy da extensão Databricks do VS Code). Um commit ou push no GitHub sozinho não publica nada.

| | Dev (padrão) | Produção |
|---|---|---|
| Job | `[dev <seu usuário>] radar_diario` | `radar_diario` |
| Pipeline | `[dev <seu usuário>] radar_pipeline` | `radar_pipeline` |
| Tabelas | `workspace.dev_<seu usuário>_radar` | `workspace.radar` |
| Arquivos | `/Users/<você>/.bundle/radar/dev/files` | `/Users/<você>/.bundle/radar/prod/files` |

Em dev o agendamento fica pausado: rode o job manualmente.

## Como rodar

Pré-requisitos: [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install) autenticada no workspace
e [uv](https://docs.astral.sh/uv/) (gera o wheel no deploy).

```bash
databricks bundle validate --strict      # confere a configuração
databricks bundle deploy                 # publica no dev
databricks bundle run radar_diario       # ingestão + pipeline (últimos 2 dias)
```

Parâmetros úteis do job (`--params`; numa lista use `+`, porque a vírgula separa os parâmetros):

```bash
# Carga histórica do PNCP e da CGU, em blocos de até 3 meses (cada tarefa tem limite de 6 horas)
databricks bundle run radar_diario --params data_inicio=2026-09-01,data_fim=2026-11-30
# Teste rápido da Receita com poucos arquivos (o mês completo tem ~7 GB)
databricks bundle run radar_diario --params cnpj_arquivos=Cnaes+Municipios+Naturezas+Simples+Empresas1+Estabelecimentos1
# Só o pipeline
databricks bundle run radar_pipeline
```

## Desenvolvimento

```bash
uv sync --extra dev
uv run pytest            # testes da ingestão e do classificador de segmentos (sem Spark)
uv run ruff check src tests && uv run ruff format src tests
```

```
databricks.yml                 bundle: alvos dev e prod, artefato wheel
resources/                     job, pipeline, schema e volume
src/radar/                     ingestão: pncp.py, cgu.py, receita.py, http.py, tarefas.py
src/pipelines/radar/comum/     funções compartilhadas pelo pipeline (leitura, limpeza, segmentos)
src/pipelines/radar/transformations/{bronze,silver,gold}/
tests/                         pytest
```

## CI/CD (GitHub Actions)

- [`ci.yml`](.github/workflows/ci.yml): lint, formatação e testes em todo PR e push. Também valida o bundle
  quando o Databricks está configurado.
- [`deploy.yml`](.github/workflows/deploy.yml): deploy de produção a cada push na `main`.

Os dois ficam desligados para o Databricks até você configurar o repositório:

1. Crie um service principal no workspace com OAuth (client ID e secret) e dê a ele permissão no catálogo.
2. Em *Settings › Secrets and variables › Actions*, crie os secrets `DATABRICKS_CLIENT_ID` e
   `DATABRICKS_CLIENT_SECRET` e as variáveis `DATABRICKS_ENABLED=true` e `EMAIL_ALERTAS`.
3. Opcional: crie o environment `producao` com aprovação obrigatória.

## Próximos passos

1. **Resultados das licitações** (vencedor e preço por item, no PNCP): é o melhor gatilho para seguro-garantia,
   que pela Lei 14.133 é prestado entre a homologação e a assinatura (art. 96, §3º). Também é a base de
   inteligência de preços.
2. **Atas de registro de preços** (adesões, ou "caronas").
3. **Diários oficiais municipais** ([Querido Diário](https://queridodiario.ok.org.br/)), para cobrir municípios
   que ainda não publicam no PNCP.
4. **Perfil do cliente**: recomendar editais por CNAE e histórico de vitórias, em vez de só por segmento.
5. **Classificação de segmentos com IA** (`ai_classify` ou embeddings) quando houver exemplos rotulados.
6. **Entrega**: tabelas sincronizadas no Lakebase para o app, Delta Sharing para clientes DaaS e lista de
   supressão (LGPD).

O job antigo "Portal da Transparência - Despesas" e os notebooks em `/Users/<você>/portal_transparencia`
continuam no workspace, sem alteração. Este projeto os substitui: o download em massa da CGU cobre todas as
unidades gestoras sem depender da API com chave.
