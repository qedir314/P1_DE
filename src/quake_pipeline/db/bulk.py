"""Load many rows at once: COPY into a temporary table, then one INSERT ... ON CONFLICT."""

import logging
from collections.abc import Iterable

from psycopg import sql
from psycopg.pq import TransactionStatus
from psycopg.types.json import Jsonb

logger = logging.getLogger(__name__)

_STAGE_TABLE = "_bulk_upsert_stage"


def bulk_upsert(
    conn,
    table: str,
    columns: list[str],
    rows: Iterable[tuple],
    conflict_columns: list[str],
    update_columns: list[str] | None = None,
) -> int:
    """Insert rows into `table` ("schema.table") and return how many were inserted or updated.

    Must run inside `with conn.transaction():` and does not commit, so the caller can write its
    checkpoint or watermark in the same transaction. The rows are streamed once and never held
    in memory.

    With `update_columns=None` existing keys are left alone (ON CONFLICT DO NOTHING) and the
    return value counts only the rows really inserted. With `update_columns` existing keys get
    those columns from the new row, and the return value counts every distinct key in the
    batch, also when the new values equal the old ones.

    When the same key appears twice in `rows`, the first row wins in "do nothing" mode and the
    last row wins in update mode, as row-by-row statements in input order would do. A row with
    NULL in a conflict column raises ValueError: a unique key treats NULLs as distinct, so the
    same row would be inserted again on every call. A plain dict value is stored as JSONB.
    """
    schema, name = _validate_arguments(table, columns, conflict_columns, update_columns)
    if conn.autocommit and conn.info.transaction_status == TransactionStatus.IDLE:
        raise RuntimeError("bulk_upsert must be called inside `with conn.transaction():`")

    target = sql.Identifier(schema, name)
    # Always pg_temp: a bare name could resolve to a permanent table earlier in search_path.
    stage = sql.Identifier("pg_temp", _STAGE_TABLE)
    column_list = sql.SQL(", ").join(map(sql.Identifier, columns))
    stage_columns = sql.SQL(", ").join(map(sql.Identifier, [*columns, "_row_no"]))
    key_list = sql.SQL(", ").join(map(sql.Identifier, conflict_columns))
    key_positions = [columns.index(column) for column in conflict_columns]

    with conn.cursor() as cursor:
        # CREATE TABLE AS copies names and types only: no NOT NULL, default or identity.
        cursor.execute(
            sql.SQL(
                "CREATE TEMP TABLE {stage} ON COMMIT DROP AS "
                "SELECT {columns}, NULL::bigint AS _row_no FROM {target} WITH NO DATA"
            ).format(stage=stage, columns=column_list, target=target)
        )

        staged = 0
        copy_statement = sql.SQL("COPY {stage} ({columns}) FROM STDIN").format(
            stage=stage, columns=stage_columns
        )
        with cursor.copy(copy_statement) as copy:
            for row_no, row in enumerate(rows):
                if len(row) != len(columns):
                    raise ValueError(f"Row {row_no} has {len(row)} values, expected {len(columns)}")
                if any(row[position] is None for position in key_positions):
                    raise ValueError(f"Row {row_no} has NULL in a conflict column")
                values = [Jsonb(value) if type(value) is dict else value for value in row]
                copy.write_row([*values, row_no])
                staged += 1

        cursor.execute(_insert_statement(target, stage, column_list, key_list, update_columns))
        affected = cursor.rowcount
        cursor.execute(sql.SQL("DROP TABLE {stage}").format(stage=stage))

    logger.debug("bulk_upsert into %s: %d rows staged, %d affected", table, staged, affected)
    return affected


def _insert_statement(
    target: sql.Identifier,
    stage: sql.Identifier,
    column_list: sql.Composable,
    key_list: sql.Composable,
    update_columns: list[str] | None,
) -> sql.Composed:
    """Build the INSERT that keeps one row per key and resolves conflicts with the target."""
    if update_columns is None:
        # The first row of a key wins, and an existing key is left alone.
        order, action = sql.SQL("ASC"), sql.SQL("DO NOTHING")
    else:
        # The last row of a key wins, and it overwrites the listed columns.
        assignments = sql.SQL(", ").join(
            sql.SQL("{column} = EXCLUDED.{column}").format(column=sql.Identifier(column))
            for column in update_columns
        )
        order, action = sql.SQL("DESC"), sql.SQL("DO UPDATE SET {}").format(assignments)

    # DISTINCT ON keeps one row per key: ON CONFLICT DO UPDATE fails if a key appears twice.
    return sql.SQL(
        "INSERT INTO {target} ({columns}) "
        "SELECT DISTINCT ON ({keys}) {columns} FROM {stage} "
        "ORDER BY {keys}, _row_no {order} "
        "ON CONFLICT ({keys}) {action}"
    ).format(
        target=target,
        columns=column_list,
        keys=key_list,
        stage=stage,
        order=order,
        action=action,
    )


def _validate_arguments(
    table: str,
    columns: list[str],
    conflict_columns: list[str],
    update_columns: list[str] | None,
) -> tuple[str, str]:
    """Check the arguments before any SQL is sent and return (schema, table name)."""
    parts = table.split(".")
    if len(parts) != 2 or not all(parts):
        raise ValueError(f"table must look like 'schema.table', got {table!r}")
    if not columns:
        raise ValueError("columns must not be empty")
    if len(set(columns)) != len(columns):
        raise ValueError(f"columns contains a duplicate: {columns}")
    if not conflict_columns:
        raise ValueError("conflict_columns must not be empty")
    if not set(conflict_columns) <= set(columns):
        raise ValueError(f"conflict_columns must be listed in columns: {conflict_columns}")
    if update_columns is not None:
        if not update_columns:
            raise ValueError("update_columns must be None or a non-empty list")
        if not set(update_columns) <= set(columns):
            raise ValueError(f"update_columns must be listed in columns: {update_columns}")
        if set(update_columns) & set(conflict_columns):
            raise ValueError(f"update_columns must not include a conflict column: {update_columns}")
    return parts[0], parts[1]
