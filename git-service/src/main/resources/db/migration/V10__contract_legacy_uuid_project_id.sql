-- Contract phase (Q-G1): guarded cutover from legacy UUID project_id to canonical BIGINT project_id.
-- Fails safely if an uninspected external environment still has unreconciled legacy UUID links or undrained pre-v2 outbox events.

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
          FROM connected_repositories
         WHERE project_id IS NOT NULL
           AND project_id_v2 IS NULL
    ) THEN
        RAISE EXCEPTION 'Cannot contract connected_repositories.project_id: unreconciled legacy UUID project_id rows exist. Reconcile into project_id_v2 or unlink before applying V10.';
    END IF;

    IF EXISTS (
        SELECT 1
          FROM analysis_outbox_events
         WHERE status IN ('PENDING', 'PUBLISHING')
           AND event_version < '2.0'
    ) THEN
        RAISE EXCEPTION 'Cannot contract git-service schema: undrained pre-v2 outbox events exist in analysis_outbox_events. Drain or quarantine before applying V10.';
    END IF;
END $$;

DROP INDEX IF EXISTS idx_connected_repository_project;

ALTER TABLE connected_repositories
    DROP CONSTRAINT IF EXISTS chk_connected_repo_inactive_must_be_unlinked,
    DROP CONSTRAINT IF EXISTS chk_connected_repo_project_id_v2_safe_int;

ALTER TABLE connected_repositories
    DROP COLUMN project_id;

ALTER TABLE connected_repositories
    RENAME COLUMN project_id_v2 TO project_id;

ALTER TABLE connected_repositories
    ADD CONSTRAINT chk_connected_repo_project_id_safe_int
        CHECK (project_id IS NULL OR (project_id > 0 AND project_id <= 9007199254740991)),
    ADD CONSTRAINT chk_connected_repo_inactive_must_be_unlinked
        CHECK (is_active = TRUE OR project_id IS NULL);

CREATE INDEX idx_connected_repo_active_project
    ON connected_repositories(project_id)
    WHERE project_id IS NOT NULL AND is_active = TRUE;
