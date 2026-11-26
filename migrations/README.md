# Migrations

Apply pending files with `python -m quake_pipeline.db.migrate`.

- Name files `NNN_name.sql`: three digits, then lower case letters, digits and underscores.
- Numbers and owners are listed in [contract section 7](../docs/contract.md#7-database).
- Write plain SQL without `BEGIN` or `COMMIT`. The runner puts each file in one transaction, so
  statements such as `CREATE INDEX CONCURRENTLY` do not work here.
- Never edit a merged file. Put the change in a new file; the runner rejects an edited one.
- Integration tests empty the pipeline tables, so they refuse to run unless `POSTGRES_DB` ends in
  `_test`, for example `quakes_test`.

If you edited a file that is not merged yet but is already applied locally, recreate your local
database (this deletes its data), then apply the migrations again. Example for the test container:

```bash
docker exec quake-pg psql -U quake -d postgres -c "DROP DATABASE quakes_test WITH (FORCE)" -c "CREATE DATABASE quakes_test"
```
