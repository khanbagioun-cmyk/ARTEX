-- Deliberate replay can retain only a capped prefix of an oversized response.
-- resp_len remains the origin's declared length or observed lower bound, while
-- snapshots use their existing resp_len for the actual stored-prefix length.
ALTER TABLE traffic_evidence_snapshots ADD COLUMN IF NOT EXISTS response_original_len BIGINT NOT NULL DEFAULT 0;
ALTER TABLE traffic_evidence_snapshots ADD COLUMN IF NOT EXISTS response_truncated BOOLEAN NOT NULL DEFAULT false;
