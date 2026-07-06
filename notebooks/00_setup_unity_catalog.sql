-- ============================================================================
-- 00_setup_unity_catalog.sql
-- Governance foundation for the Nordic Fashion Lakehouse.
--
-- Runs on Databricks (Unity Catalog enabled, incl. Free Edition). Establishes the
-- three-level namespace, medallion schemas, a landing Volume for raw files, and
-- least-privilege grants. PII columns are tagged so they can be governed centrally.
--
-- Talking point: in a real Nordic customer (GDPR), this is where the SA conversation
-- with the CISO / DPO happens -- catalog isolation, PII tags, row/column masking,
-- and audit via system tables.
-- ============================================================================

-- 1) Catalog: the isolation boundary. In prod you'd have one per environment
--    (nordic_fashion_dev / _prod) or per business unit.
CREATE CATALOG IF NOT EXISTS nordic_fashion
  COMMENT 'Omnichannel fashion retail lakehouse — medallion architecture';

USE CATALOG nordic_fashion;

-- 2) Medallion schemas
CREATE SCHEMA IF NOT EXISTS bronze COMMENT 'Raw, append-only, full fidelity + lineage';
CREATE SCHEMA IF NOT EXISTS silver COMMENT 'Cleansed, conformed, deduplicated, PII-tagged';
CREATE SCHEMA IF NOT EXISTS gold   COMMENT 'Dimensional model + governed business marts';

-- 3) Managed Volume for raw file landing (Auto Loader source)
CREATE VOLUME IF NOT EXISTS bronze.landing
  COMMENT 'Raw source files: customers, products, stores, sales';

-- 4) Least-privilege grants (illustrative principals)
--    Engineers build; analysts read Gold; the data scientist reads Silver+Gold.
GRANT USE CATALOG ON CATALOG nordic_fashion TO `data_engineers`;
GRANT USE CATALOG ON CATALOG nordic_fashion TO `analysts`;
GRANT ALL PRIVILEGES ON SCHEMA bronze TO `data_engineers`;
GRANT ALL PRIVILEGES ON SCHEMA silver TO `data_engineers`;
GRANT ALL PRIVILEGES ON SCHEMA gold   TO `data_engineers`;
GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `analysts`;

-- 5) PII governance — tag sensitive columns (built after Silver exists).
--    Databricks can then enforce column masks / access policies centrally.
--    (Run these AFTER the silver.customer_scd table has been created.)
-- ALTER TABLE silver.customer_scd ALTER COLUMN email SET TAGS ('pii' = 'email');
-- ALTER TABLE silver.customer_scd ALTER COLUMN birth_year SET TAGS ('pii' = 'dob');

-- Example column mask: analysts see a masked email, engineers see the real value.
-- CREATE FUNCTION gold.mask_email(email STRING)
--   RETURN CASE WHEN is_account_group_member('data_engineers') THEN email
--               ELSE regexp_replace(email, '(^.).*(@.*$)', '$1***$2') END;
-- ALTER TABLE silver.customer_scd ALTER COLUMN email SET MASK gold.mask_email;

-- 6) Audit & lineage come free via Unity Catalog system tables, e.g.:
-- SELECT * FROM system.access.audit WHERE service_name = 'unityCatalog' LIMIT 100;
