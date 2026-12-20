# Fontes de dados

| Fonte | O que traz | Como baixamos | Frequência | Chave |
|---|---|---|---|---|
| **PNCP** (API de consulta) | Editais e contratos de todas as esferas (Lei 14.133) | Endpoints de *atualização*, dia a dia | Diária; os 2 últimos dias são reextraídos | Não |
| **CGU** (download de dados) | Empenhos e pagamentos federais; sanções CEIS e CNEP | ZIP diário por conjunto | Despesas com 2 a 4 dias de atraso; sanções com 1 a 2 | Não |
| **Receita Federal** (CNPJ) | Empresas, estabelecimentos, Simples/MEI e tabelas de domínio | Compartilhamento público via WebDAV | Mensal (~7 GB compactados) | Não |

## PNCP

- Base: `https://pncp.gov.br/api/consulta/v1` ([Swagger](https://pncp.gov.br/api/consulta/swagger-ui/index.html)).
- Usamos `contratacoes/atualizacao` e `contratos/atualizacao`, que trazem os registros **incluídos ou alterados**
  no dia. Assim a silver também recebe suspensões, revogações, homologações e retificações.
- `codigoModalidadeContratacao` é obrigatório em contratações (1 a 13); fazemos uma consulta por modalidade.
- Tamanho de página: de 10 a 50 em contratações e de 10 a 500 em contratos (fora disso, HTTP 400).
- Dia sem registros responde HTTP 204.
- A API tem timeouts esporádicos (vimos 60 s sem resposta e, logo depois, 0,7 s): `radar.http.requisitar`
  tenta de novo com espera exponencial.
- **Limite de requisições**: com 4 consultas em paralelo, o PNCP passou a responder HTTP 429 depois de alguns
  minutos. As threads dividem um `Limitador` (padrão de 2 requisições por segundo no total). Num 429, todas
  pausam e o ritmo cai pela metade, voltando aos poucos. No serverless o IP de saída pode ser compartilhado
  com outros clientes, então o limite pode aparecer mesmo com pouco tráfego nosso.
- Uma carga histórica longa do PNCP passa de 6 horas (o tempo máximo da tarefa). Faça em blocos de 1 a 3 meses.
- Volume observado em dez/2026: cerca de 4,3 mil contratações de pregão eletrônico e 15 mil contratos
  atualizados por dia.
- Municípios com até 20 mil habitantes têm até abril de 2027 para cumprir as regras de divulgação da
  Lei 14.133 (art. 176). Parte das compras deles ainda não aparece no PNCP.

## CGU (Portal da Transparência)

- `https://portaldatransparencia.gov.br/download-de-dados/{despesas|ceis|cnep}/AAAAMMDD` redireciona
  para um bucket. Enquanto o arquivo do dia não sai, a resposta é HTTP 403, que tratamos como "ainda não publicado".
- CSV em Windows-1252, separado por `;`, com vírgula decimal (`-791,64`) e datas `dd/MM/aaaa`.
- O favorecido pode ser um CNPJ (14 posições), um CPF mascarado (`***.123.456-**`) ou um código de unidade
  gestora. Pessoas físicas não entram na silver (ver [lgpd.md](lgpd.md)).
- O arquivo de liquidações não tem valor. Usamos o empenho (o compromisso) e o pagamento (o dinheiro saindo).
- No landing gravamos JSONL UTF-8 com cabeçalhos em snake_case, que a bronze lê como VARIANT. Assim o
  pipeline não quebra com colunas novas ou renomeadas.
- CEIS e CNEP: o cabeçalho original tem o erro "ABRAGÊNCIA" (`abragencia_da_sancao`).
- A API com chave do Portal da Transparência não serve para despesas em escala: ela exige consultar unidade
  gestora × dia × fase, com limite de requisições por minuto.

## Receita Federal (CNPJ)

- Desde 2026 os arquivos ficam num compartilhamento Nextcloud público (`arquivos.receitafederal.gov.br`,
  token `gn672Ad4CF8N6TK` em dez/2026), na pasta `Dados/Cadastros/CNPJ/AAAA-MM`. Listamos por WebDAV
  (PROPFIND) e baixamos com retomada (Range). Se o token mudar, passe o novo em `--cnpj_token`.
- CSV sem cabeçalho, separado por `;`, com aspas e em ISO-8859-1.
- Os municípios usam código próprio da Receita (4 dígitos), diferente do código IBGE.
- Há CNPJs alfanuméricos desde julho de 2026. O CNPJ é sempre tratado como texto.
- Um mês completo tem cerca de 7 GB compactados; só `Estabelecimentos0.zip` tem ~2,2 GB.
- O quadro de sócios fica fora por padrão (dados de pessoas físicas).

## Referências

- [Swagger da API de consulta do PNCP](https://pncp.gov.br/api/consulta/swagger-ui/index.html)
- [Download de dados do Portal da Transparência](https://portaldatransparencia.gov.br/download-de-dados)
- [Dados abertos da Receita Federal](https://www.gov.br/receitafederal/dados)
- [rictom/cnpj-sqlite](https://github.com/rictom/cnpj-sqlite): projeto que documenta o novo endereço dos arquivos de CNPJ
