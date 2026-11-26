CREATE SCHEMA ops;
CREATE SCHEMA bronze;
CREATE SCHEMA silver;
CREATE SCHEMA gold;

-- One row per migration file that has been applied to this database.
-- The checksum lets the runner notice when an applied file was edited later.
CREATE TABLE ops.schema_migrations (
    filename   TEXT PRIMARY KEY,
    checksum   TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
