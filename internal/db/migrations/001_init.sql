-- Initial schema for the Submission API.
--
-- Integrity is enforced at the database layer, not only in application code:
-- the UNIQUE constraint on idempotency_key is what makes duplicate submissions
-- impossible when concurrent requests race each other. Application-level checks
-- produce friendly 400 responses; these constraints are the source of truth.

CREATE TABLE IF NOT EXISTS submissions (
    id              BIGSERIAL   PRIMARY KEY,
    form_id         TEXT        NOT NULL,
    idempotency_key TEXT        NOT NULL,
    email           TEXT        NOT NULL,
    data            JSONB       NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT submissions_idempotency_key_unique UNIQUE (idempotency_key),

    CONSTRAINT submissions_form_id_valid
        CHECK (char_length(form_id) BETWEEN 1 AND 255),

    CONSTRAINT submissions_idempotency_key_valid
        CHECK (char_length(idempotency_key) BETWEEN 1 AND 255),

    -- Mirrors submission.EmailPattern in Go. Keep the two in sync.
    CONSTRAINT submissions_email_valid
        CHECK (
            char_length(email) BETWEEN 3 AND 320
            AND email ~ '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$'
        ),

    CONSTRAINT submissions_data_is_object
        CHECK (jsonb_typeof(data) = 'object')
);

-- Serves the paginated retrieval query: newest submissions for one form.
-- The id tie-breaker makes ordering deterministic when timestamps collide.
CREATE INDEX IF NOT EXISTS submissions_form_created_idx
    ON submissions (form_id, created_at DESC, id DESC);
