-- aiplane speech schema: transcript segments, voice group names, resume offsets, excluded time
-- spans (never why) and enrolled voice prints. Row-level security as in retrieval/schema.sql. ai_voice_prints holds biometric
-- data and only ever the Fernet ciphertext of the embedding.
CREATE TABLE IF NOT EXISTS ai_segments (
    tenant_id      text NOT NULL,
    session_id     text NOT NULL,
    segment_id     text NOT NULL,
    pass_          text NOT NULL,
    start_ms       bigint NOT NULL,
    end_ms         bigint NOT NULL,
    text           text NOT NULL,
    language       text NOT NULL,
    voice_group_id text,
    speaker_id     text,
    confidence     double precision NOT NULL,
    is_final       boolean NOT NULL,
    source         text NOT NULL,
    PRIMARY KEY (tenant_id, session_id, segment_id)
);

CREATE TABLE IF NOT EXISTS ai_voice_groups (
    tenant_id  text NOT NULL,
    session_id text NOT NULL,
    group_id   text NOT NULL,
    speaker_id text NOT NULL,
    PRIMARY KEY (tenant_id, session_id, group_id)
);

CREATE TABLE IF NOT EXISTS ai_session_offsets (
    tenant_id         text NOT NULL,
    session_id        text NOT NULL,
    acked_offset_ms   bigint NOT NULL,
    PRIMARY KEY (tenant_id, session_id)
);

CREATE TABLE IF NOT EXISTS ai_voice_prints (
    tenant_id     text NOT NULL,
    speaker_id    text NOT NULL,
    embedding_enc bytea NOT NULL,
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, speaker_id)
);

CREATE TABLE IF NOT EXISTS ai_excluded_spans (
    tenant_id  text NOT NULL,
    session_id text NOT NULL,
    start_ms   bigint NOT NULL,
    end_ms     bigint,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ai_excluded_spans_session ON ai_excluded_spans (tenant_id, session_id);

-- After a transaction-local set_config PostgreSQL leaves the setting as '' (not NULL) for the
-- rest of the session. The policy maps '' to NULL, which matches no row, and the CHECK refuses
-- a stored empty tenant id, so a pooled connection that sets no tenant sees and writes nothing.
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['ai_segments', 'ai_voice_groups', 'ai_session_offsets', 'ai_voice_prints', 'ai_excluded_spans'] LOOP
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
