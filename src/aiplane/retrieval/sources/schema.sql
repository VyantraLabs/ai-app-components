-- aiplane source registry and per-item sync state. Idempotent.
-- Run the service as an ordinary role: superusers and roles with BYPASSRLS skip row-level
-- security. FORCE applies the policy to the table owner too. Each store method sets the
-- transaction-local setting aiplane.tenant_id.
-- No foreign key from items to sources: the in-memory store accepts items for an unknown
-- source and ignores them in find_by_doc, and the Postgres store keeps that behaviour.

CREATE TABLE IF NOT EXISTS ai_sources (
    tenant_id    text NOT NULL,
    source_id    text NOT NULL,
    ref          jsonb NOT NULL,
    registered_by text NOT NULL,
    cursor       text,
    frozen_at    double precision,
    last_sync_at double precision,
    PRIMARY KEY (tenant_id, source_id)
);
ALTER TABLE ai_sources ADD COLUMN IF NOT EXISTS schedule_assigned boolean NOT NULL DEFAULT false;
-- No backfill: forced row-level security hides rows from an UPDATE here; the store reads
-- a row with frozen_at as frozen whatever this column says.
ALTER TABLE ai_sources ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'active';

CREATE TABLE IF NOT EXISTS ai_source_items (
    tenant_id  text NOT NULL,
    source_id  text NOT NULL,
    item_key   text NOT NULL,
    doc_id     text NOT NULL,
    etag       text,
    principals text[] NOT NULL DEFAULT '{}',
    item       jsonb NOT NULL,
    PRIMARY KEY (tenant_id, source_id, item_key)
);

CREATE INDEX IF NOT EXISTS ai_source_items_doc_idx ON ai_source_items (tenant_id, doc_id);

-- After a transaction-local set_config PostgreSQL leaves the setting as '' (not NULL) for the
-- rest of the session. The policy maps '' to NULL, which matches no row, and the CHECK refuses
-- a stored empty tenant id, so a pooled connection that sets no tenant sees and writes nothing.
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['ai_sources', 'ai_source_items'] LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
        EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', t);
        EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I', t);
        EXECUTE format(
            'CREATE POLICY tenant_isolation ON %I'
            ' USING (tenant_id = nullif(current_setting(''aiplane.tenant_id'', true), ''''))'
            ' WITH CHECK (tenant_id = nullif(current_setting(''aiplane.tenant_id'', true), ''''))', t);
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = to_regclass(t) AND conname = t || '_tenant_nonempty') THEN
            EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I CHECK (tenant_id <> '''')', t, t || '_tenant_nonempty');
        END IF;
    END LOOP;
END $$;
