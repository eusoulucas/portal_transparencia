-- Catálogos do Radar: um por ferramenta, criados uma vez antes do primeiro deploy de cada alvo.
-- Os schemas (bronze, silver, gold), o volume landing, o pipeline e o job são criados pelo bundle.
--
-- Por que fora do bundle: nesta conta o Unity Catalog só cria catálogo no armazenamento padrão
-- (Default Storage) pela interface ou por SQL; a API usada pelo bundle exige um local de armazenamento.
--
-- Rode num SQL warehouse (editor SQL) ou pela CLI:
--   databricks experimental aitools tools query "$(cat scripts/criar_catalogos.sql)"

CREATE CATALOG IF NOT EXISTS radar_dev
COMMENT 'Radar (desenvolvimento): leads a partir de dados abertos. Um schema por camada: bronze, silver e gold.';

CREATE CATALOG IF NOT EXISTS radar
COMMENT 'Radar: leads a partir de dados abertos (PNCP, CGU e Receita Federal). Um schema por camada: bronze, silver e gold.';
