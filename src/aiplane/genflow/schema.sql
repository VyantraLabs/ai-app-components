-- aiplane genflow schema: parsed document trees (kept out of Temporal payloads) and the per-tenant
-- job slots. Row-level security as in retrieval/schema.sql.
CREATE TABLE IF NOT EXISTS ai_document_trees (
    tenant_id  text NOT NULL,
    doc_id     text NOT NULL,
    tree       jsonb NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, doc_id)
);

-- The parse step's own idempotency record (it used to live in ai_activity_cache, which the parse
-- role cannot reach): the hash of the parsed bytes and the outline returned to the workflow.
ALTER TABLE ai_document_trees ADD COLUMN IF NOT EXISTS parse_key text NOT NULL DEFAULT '';
ALTER TABLE ai_document_trees ADD COLUMN IF NOT EXISTS parsed_ref jsonb;

-- One row per bulk or ingest job that holds, or queues for, one of its tenant's slots.
CREATE TABLE IF NOT EXISTS ai_job_slots (
    tenant_id   text NOT NULL,
    workflow_id text NOT NULL,
    state       text NOT NULL CHECK (state IN ('waiting', 'running')),
    queued_at   timestamptz NOT NULL,
    seen_at     timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, workflow_id)
);

-- After a transaction-local set_config PostgreSQL leaves the setting as '' (not NULL) for the
-- rest of the session. The policy maps '' to NULL, which matches no row, and the CHECK refuses
-- a stored empty tenant id, so a pooled connection that sets no tenant sees and writes nothing.
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['ai_document_trees', 'ai_job_slots'] LOOP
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
