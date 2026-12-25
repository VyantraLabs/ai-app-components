-- aiplane connectors schema (connections, manifest approvals, audit, call ledger). Idempotent.
-- No secrets are stored here: a connection holds `secret_ref`, a reference into the SecretStore.
--
-- Run the service as an ordinary role: superusers and roles with BYPASSRLS skip row-level
-- security. The per-tenant tables use FORCE ROW LEVEL SECURITY so the table owner is bound too.
-- Each store method sets the transaction-local setting aiplane.tenant_id.

CREATE TABLE IF NOT EXISTS ai_connections (
    tenant_id     text NOT NULL,
    connection_id text NOT NULL,
    connector     text NOT NULL,
    version       text NOT NULL,
    enabled       boolean NOT NULL DEFAULT true,
    allowed_roles text[] NOT NULL DEFAULT '{}',
    secret_ref    text,
    settings      jsonb NOT NULL DEFAULT '{}',
    PRIMARY KEY (tenant_id, connection_id)
);

-- Manifest approvals are PLATFORM-WIDE, not per tenant: a manifest describes a connector
-- definition shared by every tenant, so one approval (pinned by fingerprint) covers all of
-- them. There is deliberately no tenant_id column and no row-level security here. Data-plane
-- roles are granted SELECT only; INSERT and UPDATE belong to an admin role that approves manifests.
-- One exception: the ingest worker's role may UPDATE the blocked_at column alone, to block an
-- approval whose remote server no longer matches the reviewed definitions. A blocked row is not
-- an approval until the manifest is approved again.
CREATE TABLE IF NOT EXISTS ai_manifest_approvals (
    name        text NOT NULL,
    version     text NOT NULL,
    fingerprint text NOT NULL,
    approved_by text NOT NULL,
    approved_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (name, version)
);
ALTER TABLE ai_manifest_approvals ADD COLUMN IF NOT EXISTS blocked_at timestamptz;

-- Append-only audit trail, one row per AuditRecord and nothing else (no arguments, no results).
-- The role the service connects as must be granted INSERT and SELECT only, for example:
--     GRANT INSERT, SELECT ON ai_connector_audit TO aiplane_service;
--     GRANT USAGE ON SEQUENCE ai_connector_audit_id_seq TO aiplane_service;
-- The policies below add a second layer: there is no UPDATE or DELETE policy, so a role bound
-- by row-level security cannot change or remove a row. That guarantee holds for a service role
-- granted INSERT and SELECT only, and the service role must never own the table: an owner can
-- ALTER it, disable the trigger or drop the policies. TRUNCATE and owner-level ALTER are outside
-- row-level security; the trigger below refuses TRUNCATE for every role that has not disabled it.
CREATE TABLE IF NOT EXISTS ai_connector_audit (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id     text NOT NULL,
    ts            double precision NOT NULL,
    user_id       text NOT NULL,
    connection_id text,
    connector     text NOT NULL,
    operation     text NOT NULL,
    kind          text,
    args_hash     text NOT NULL,
    outcome       text NOT NULL,
    detail        text NOT NULL DEFAULT '',
    result_bytes  bigint NOT NULL DEFAULT 0,
    duration_ms   bigint NOT NULL DEFAULT 0
);
ALTER TABLE ai_connector_audit ADD COLUMN IF NOT EXISTS correlation_id text;

CREATE INDEX IF NOT EXISTS ai_connector_audit_tenant_idx ON ai_connector_audit (tenant_id, id);

-- Call ledger: an 'intent' row before each external call and an 'outcome' row after it, sharing
-- call_id. Append-only like the audit table (grant INSERT and SELECT only). The primary key makes
-- a replayed outcome a no-op. No arguments, results or credentials are stored.
CREATE TABLE IF NOT EXISTS ai_connector_calls (
    tenant_id      text NOT NULL,
    call_id        text NOT NULL,
    phase          text NOT NULL CHECK (phase IN ('intent', 'outcome')),
    ts             double precision NOT NULL,
    user_id        text,
    connection_id  text,
    connector      text,
    operation      text,
    kind           text,
    correlation_id text,
    outcome        text,
    detail         text NOT NULL DEFAULT '',
    result_bytes   bigint NOT NULL DEFAULT 0,
    duration_ms    bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, call_id, phase)
);
CREATE INDEX IF NOT EXISTS ai_connector_calls_intent_idx ON ai_connector_calls (ts) WHERE phase = 'intent';

-- After a transaction-local set_config PostgreSQL leaves the setting as '' (not NULL) for the
-- rest of the session. The policies map '' to NULL, which matches no row, and the CHECK refuses
-- a stored empty tenant id, so a pooled connection that sets no tenant sees and writes nothing.
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['ai_connections', 'ai_connector_audit', 'ai_connector_calls'] LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
        EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', t);
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = to_regclass(t) AND conname = t || '_tenant_nonempty') THEN
            EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I CHECK (tenant_id <> '''')', t, t || '_tenant_nonempty');
        END IF;
    END LOOP;
END $$;

DROP POLICY IF EXISTS tenant_isolation ON ai_connections;
CREATE POLICY tenant_isolation ON ai_connections
    USING (tenant_id = nullif(current_setting('aiplane.tenant_id', true), ''))
    WITH CHECK (tenant_id = nullif(current_setting('aiplane.tenant_id', true), ''));

DROP POLICY IF EXISTS audit_insert ON ai_connector_audit;
DROP POLICY IF EXISTS audit_select ON ai_connector_audit;
CREATE POLICY audit_insert ON ai_connector_audit FOR INSERT
    WITH CHECK (tenant_id = nullif(current_setting('aiplane.tenant_id', true), ''));
CREATE POLICY audit_select ON ai_connector_audit FOR SELECT
    USING (tenant_id = nullif(current_setting('aiplane.tenant_id', true), ''));

-- The stale-intent sweep looks across tenants, and only at the ledger: it sets aiplane.sweep.
DROP POLICY IF EXISTS calls_insert ON ai_connector_calls;
DROP POLICY IF EXISTS calls_select ON ai_connector_calls;
CREATE POLICY calls_insert ON ai_connector_calls FOR INSERT
    WITH CHECK (tenant_id = nullif(current_setting('aiplane.tenant_id', true), ''));
CREATE POLICY calls_select ON ai_connector_calls FOR SELECT
    USING (tenant_id = nullif(current_setting('aiplane.tenant_id', true), '')
           OR current_setting('aiplane.sweep', true) = 'on');

CREATE OR REPLACE FUNCTION ai_connector_audit_refuse_truncate() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ai_connector_audit is append-only';
END $$;

DROP TRIGGER IF EXISTS ai_connector_audit_no_truncate ON ai_connector_audit;
CREATE TRIGGER ai_connector_audit_no_truncate BEFORE TRUNCATE ON ai_connector_audit
    FOR EACH STATEMENT EXECUTE FUNCTION ai_connector_audit_refuse_truncate();

DROP TRIGGER IF EXISTS ai_connector_calls_no_truncate ON ai_connector_calls;
CREATE TRIGGER ai_connector_calls_no_truncate BEFORE TRUNCATE ON ai_connector_calls
    FOR EACH STATEMENT EXECUTE FUNCTION ai_connector_audit_refuse_truncate();
