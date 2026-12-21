# LGPD: como o Radar trata dados pessoais

O produto é sobre **empresas**. Dados de pessoas físicas só entram quando não dá para separá-los, e sempre
reduzidos ao mínimo necessário (princípio da necessidade, art. 6º, III).

> Este documento descreve as decisões técnicas do pipeline. Não é parecer jurídico: antes de vender, valide
> o modelo com um advogado especializado em proteção de dados.

## O que fica de fora

| Dado | Onde aparece | O que o pipeline faz |
|---|---|---|
| Quadro de sócios (nome e CPF parcial) | Receita, arquivos `Socios*` | Não baixa (só com `--incluir_socios`) |
| Fornecedor pessoa física | PNCP, contratos | Mantém o contrato, sem CPF e sem nome |
| Favorecido pessoa física (diárias, bolsas, auxílios) | CGU, empenhos e pagamentos | Descarta a linha na silver |
| Observação de pagamento a pessoa física | CGU | Descarta (costuma trazer nomes) |
| Sancionado pessoa física | CGU, CEIS e CNEP | Descarta a linha |

## O que exige cuidado

**MEI e empresário individual.** A razão social leva o nome do titular e, nos cadastros antigos, também o
CPF. E-mail e telefone são da pessoa. Na `gold.empresas`:

- o CPF é removido da razão social;
- `contato_pessoa_fisica = true` marca esses cadastros (e também os de natureza jurídica desconhecida);
- as listas de leads (`gold.leads_*`) não trazem e-mail nem telefone quando `contato_pessoa_fisica = true`.

**Contato de empresas em prospecção B2B.** A base legal costuma ser o legítimo interesse (art. 7º, IX, e
art. 10). Ele exige finalidade legítima numa situação concreta, só os dados estritamente necessários,
transparência e respeito à oposição do titular. Documente um teste de balanceamento (LIA) para cada playbook.
Veja o Guia Orientativo sobre Legítimo Interesse publicado pela ANPD em 2024.

**Dados de acesso público.** Estar publicado não libera qualquer uso. O tratamento deve considerar a finalidade,
a boa-fé e o interesse público que justificaram a publicação (art. 7º, §3º).

## Antes de vender

1. Parecer jurídico sobre o modelo (SaaS e DaaS).
2. LIA para cada playbook (licitações, crédito e garantia, novas empresas).
3. Lista de supressão (CNPJ, e-mail e telefone) aplicada antes de qualquer entrega, e uma página de oposição (opt-out).
4. Aviso de privacidade e termos de uso, com cláusulas para os clientes: uso só B2B, proibição de revenda e
   respeito à oposição.
5. Registro de quais listas foram entregues a quem (art. 37) e indicação do encarregado (art. 41).
