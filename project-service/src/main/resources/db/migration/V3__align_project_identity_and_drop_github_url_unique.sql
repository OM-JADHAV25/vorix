ALTER TABLE projects DROP CONSTRAINT IF EXISTS projects_github_url_key;
DROP INDEX IF EXISTS projects_github_url_key;

ALTER SEQUENCE projects_id_seq MAXVALUE 9007199254740991 NO CYCLE;

ALTER TABLE projects
    ADD CONSTRAINT chk_projects_id_safe_int
        CHECK (id > 0 AND id <= 9007199254740991);

CREATE INDEX IF NOT EXISTS idx_projects_owner_id
    ON projects(owner_id);
