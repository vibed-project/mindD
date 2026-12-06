-- derived_from: what an event was derived from, as a JSON array of references
-- (see internal/lineage). Never NULL, so a row written before this migration
-- reads as "no references". An older binary ignores the column.
ALTER TABLE episodic_events
    ADD COLUMN IF NOT EXISTS derived_from jsonb NOT NULL DEFAULT '[]'::jsonb;
