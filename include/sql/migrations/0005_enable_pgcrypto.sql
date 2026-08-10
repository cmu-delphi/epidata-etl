-- =============================================================================
-- 0005: enable pgcrypto
--
-- The sleepcycle DP noise step now runs in-database (see
-- dags/common/pipeline/utils/dp_noise.py) and needs pgcrypto's hmac() for
-- the PRF. Extensions are per-database; run this once against the pipeline
-- database. Requires a role with CREATE privilege on the database (a no-op
-- NOTICE if the extension already exists).
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS pgcrypto;
