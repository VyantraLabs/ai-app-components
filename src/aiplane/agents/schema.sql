-- aiplane agents schema: conversation memory. Row-level security as in retrieval/schema.sql:
-- a transaction sees only the tenant named by aiplane.tenant_id. Run the service as an
-- ordinary role; superusers and BYPASSRLS roles skip the policy.
CREATE TABLE IF NOT EXISTS ai_conversations (
    tenant_id        text NOT NULL,
    user_id          text NOT NULL,
    conversation_id  text NOT NULL,
    summary          text NOT NULL DEFAULT '',
    summarised_turns int  NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, user_id, conversation_id)
);

CREATE TABLE IF NOT EXISTS ai_conversation_turns (
    tenant_id       text NOT NULL,
    user_id         text NOT NULL,
    conversation_id text NOT NULL,
    ord             int  NOT NULL,
    role            text NOT NULL,
    content         text NOT NULL,
    PRIMARY KEY (tenant_id, user_id, conversation_id, ord),
    FOREIGN KEY (tenant_id, user_id, conversation_id)
        REFERENCES ai_conversations ON DELETE CASCADE
);

-- After a transaction-local set_config PostgreSQL leaves the setting as '' (not NULL) for the
-- rest of the session. The policy maps '' to NULL, which matches no row, and the CHECK refuses
-- a stored empty tenant id, so a pooled connection that sets no tenant sees and writes nothing.
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['ai_conversations', 'ai_conversation_turns'] LOOP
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
