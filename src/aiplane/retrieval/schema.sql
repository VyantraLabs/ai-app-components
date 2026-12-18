-- aiplane retrieval schema. `__DIM__` is replaced with the embedding dimension at creation
-- (PostgresChunkStore.create_schema). Requires the pgvector extension.
-- Text search uses the 'simple' configuration (no stemming, language-agnostic, so Arabic and
-- English documents share one index). Queries must use the same configuration.
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS ai_documents (
    tenant_id      text NOT NULL,
    doc_id         text NOT NULL,
    title          text NOT NULL DEFAULT '',
    collection_id  text,
    acl_principals text[] NOT NULL DEFAULT '{}',
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, doc_id)
);

CREATE TABLE IF NOT EXISTS ai_sections (
    tenant_id    text NOT NULL,
    doc_id       text NOT NULL,
    section_id   text NOT NULL,
    ord          int  NOT NULL,
    title        text NOT NULL DEFAULT '',
    level        int  NOT NULL DEFAULT 1,
    page_start   int,
    heading_path text[] NOT NULL DEFAULT '{}',
    body         text NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, doc_id, section_id)
);

CREATE TABLE IF NOT EXISTS ai_chunks (
    tenant_id      text NOT NULL,
    doc_id         text NOT NULL,
    chunk_id       text NOT NULL,
    section_id     text NOT NULL,
    ord            int  NOT NULL,
    text           text NOT NULL,
    page           int,
    heading_path   text[] NOT NULL DEFAULT '{}',
    block_ids      text[] NOT NULL DEFAULT '{}',
    collection_id  text,
    acl_principals text[] NOT NULL DEFAULT '{}',
    content_hash   text NOT NULL,
    embed_model    text,
    embedding      vector(__DIM__),
    tsv            tsvector GENERATED ALWAYS AS (to_tsvector('simple', text)) STORED,
    PRIMARY KEY (tenant_id, chunk_id)
);

CREATE INDEX IF NOT EXISTS ai_chunks_tsv_idx  ON ai_chunks USING gin (tsv);
CREATE INDEX IF NOT EXISTS ai_chunks_acl_idx  ON ai_chunks USING gin (acl_principals);
CREATE INDEX IF NOT EXISTS ai_chunks_vec_idx  ON ai_chunks USING hnsw (embedding vector_cosine_ops);
CREATE INDEX IF NOT EXISTS ai_chunks_doc_idx  ON ai_chunks (tenant_id, doc_id);
CREATE INDEX IF NOT EXISTS ai_chunks_coll_idx ON ai_chunks (tenant_id, collection_id);

-- Row-level security: a connection sees only the tenant named by the transaction-local
-- setting aiplane.tenant_id (the store sets it with set_config(..., true) on every
-- transaction). FORCE applies the policy to the table owner too. PostgreSQL superusers and
-- roles with BYPASSRLS still bypass it, so run the service as an ordinary role.
-- After a transaction-local set_config PostgreSQL leaves the setting as '' (not NULL) for the
-- rest of the session. The policy maps '' to NULL, which matches no row, and the CHECK refuses
-- a stored empty tenant id, so a pooled connection that sets no tenant sees and writes nothing.
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['ai_documents', 'ai_sections', 'ai_chunks'] LOOP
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
