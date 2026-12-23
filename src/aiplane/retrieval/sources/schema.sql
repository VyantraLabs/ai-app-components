-- aiplane source registry and per-item sync state. Idempotent.
-- Run the service as an ordinary role: superusers and roles with BYPASSRLS skip row-level
-- security. FORCE applies the policy to the table owner too. Each store method sets the
-- transaction-local setting aiplane.tenant_id.
-- No foreign key from items to sources: put_item itself writes only for an existing source
-- that is not being removed.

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

-- The run that owns the source's sync (a workflow id) and the cursor it will store when it ends.
ALTER TABLE ai_sources ADD COLUMN IF NOT EXISTS sync_owner text;
ALTER TABLE ai_sources ADD COLUMN IF NOT EXISTS sync_cursor text;
-- Set when the owner ended its run; the owner stays so that a repeated end is told from a takeover.
ALTER TABLE ai_sources ADD COLUMN IF NOT EXISTS sync_done boolean NOT NULL DEFAULT false;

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

-- Set while the item's document may exist without the item being committed (see docs/SOURCES.md).
ALTER TABLE ai_source_items ADD COLUMN IF NOT EXISTS pending_at double precision;

CREATE INDEX IF NOT EXISTS ai_source_items_doc_idx ON ai_source_items (tenant_id, doc_id);

-- One sync run: the plan, and per item the fetched bytes and parsed tree until commit.
CREATE TABLE IF NOT EXISTS ai_source_staging (
    tenant_id     text NOT NULL,
    source_id     text NOT NULL,
    item_key      text NOT NULL,
    action        text NOT NULL CHECK (action IN ('index', 'access', 'delete')),
    status        text NOT NULL CHECK (status IN
                  ('planned', 'staged', 'parsed', 'indexing', 'done', 'rejected', 'held', 'failed')),
    item          jsonb,
    doc_id        text NOT NULL DEFAULT '',
    acl           text[],
    filename      text NOT NULL DEFAULT '',
    collection_id text,
    data          bytea,
    tree          jsonb,
    reject_reason text NOT NULL DEFAULT '',
    result        text NOT NULL DEFAULT '',
    warnings      text[] NOT NULL DEFAULT '{}',
    updated_at    double precision NOT NULL,
    PRIMARY KEY (tenant_id, source_id, item_key)
);

-- Staged bytes live in object storage; the row keeps the key. `data` stays for rows written before
-- that and is dropped in a later release (docs/SOURCES.md).
ALTER TABLE ai_source_staging ADD COLUMN IF NOT EXISTS data_key text NOT NULL DEFAULT '';

-- Tenant ids only, no row-level security: the orphan sweep has no tenant to set until it knows one.
-- Filled by put_source and update_source, and backfilled at the end of this file for older sources.
CREATE TABLE IF NOT EXISTS ai_source_tenants (
    tenant_id text PRIMARY KEY CHECK (tenant_id <> '')
);

-- After a transaction-local set_config PostgreSQL leaves the setting as '' (not NULL) for the
-- rest of the session. The policy maps '' to NULL, which matches no row, and the CHECK refuses
-- a stored empty tenant id, so a pooled connection that sets no tenant sees and writes nothing.
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['ai_sources', 'ai_source_items', 'ai_source_staging'] LOOP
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

-- Backfill the tenant listing from sources that predate it. Forced row-level security hides every
-- row from the owner, so it is lifted for this one statement. DDL is transactional and the file runs
-- as one transaction, so no other session ever sees the table unforced; the last line fails the
-- whole file if the force is not back on.
ALTER TABLE ai_sources NO FORCE ROW LEVEL SECURITY;
INSERT INTO ai_source_tenants (tenant_id) SELECT DISTINCT tenant_id FROM ai_sources ON CONFLICT DO NOTHING;
ALTER TABLE ai_sources FORCE ROW LEVEL SECURITY;
DO $$
BEGIN
    IF NOT (SELECT relforcerowsecurity FROM pg_class WHERE oid = 'ai_sources'::regclass) THEN
        RAISE EXCEPTION 'ai_sources lost forced row-level security';
    END IF;
END $$;
