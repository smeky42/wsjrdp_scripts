"""``datev_seen_at`` of the master-data number tables.

It is the creation time of the last DATEV file that contained the number,
stored as naive UTC like the Rails timestamps. It is written beside the upsert
plan, without ``updated_at``, and only moves forward.
"""

from __future__ import annotations

import dataclasses as _dataclasses
import datetime as _datetime
import typing as _typing


if _typing.TYPE_CHECKING:
    import psycopg.sql as _psycopg_sql


@_dataclasses.dataclass(frozen=True)
class DatevSeen:
    """The numbers one DATEV file contained and when that file was created."""

    source: str
    seen_at: _datetime.datetime
    numbers: frozenset[str]


def _naive_utc(value: _datetime.datetime) -> _datetime.datetime:
    return value.astimezone(_datetime.UTC).replace(tzinfo=None)


def _stale_condition() -> _psycopg_sql.Composable:
    import psycopg.sql

    return psycopg.sql.SQL(
        "number = ANY(%(numbers)s)"
        " AND (datev_seen_at IS NULL OR datev_seen_at < %(seen_at)s)"
    )


def _params(seen: DatevSeen) -> dict[str, object]:
    return {"numbers": sorted(seen.numbers), "seen_at": _naive_utc(seen.seen_at)}


def datev_seen_at_update(
    table: str, seen: DatevSeen
) -> tuple[_psycopg_sql.Composed, dict[str, object]]:
    """The UPDATE that moves ``datev_seen_at`` of the file's numbers forward."""
    import psycopg.sql

    query = psycopg.sql.SQL(
        "UPDATE {table} SET datev_seen_at = %(seen_at)s WHERE {condition}"
    ).format(table=psycopg.sql.Identifier(table), condition=_stale_condition())
    return query, _params(seen)


def count_datev_seen_at_updates(conn, table: str, seen: DatevSeen) -> int:
    """How many stored rows the UPDATE for ``seen`` would change."""
    import psycopg.sql

    query = psycopg.sql.SQL("SELECT count(*) FROM {table} WHERE {condition}").format(
        table=psycopg.sql.Identifier(table), condition=_stale_condition()
    )
    row = conn.execute(query, _params(seen)).fetchone()
    return int(row[0]) if row else 0


def apply_datev_seen_at(conn, table: str, seen: DatevSeen) -> int:
    """Run the UPDATE for ``seen``; return the number of changed rows."""
    query, params = datev_seen_at_update(table, seen)
    return conn.execute(query, params).rowcount


def numbers_not_in_file(conn, table: str, seen: DatevSeen) -> list[str]:
    """The numbers of ``table`` that the file of ``seen`` did not contain."""
    import psycopg.sql

    query = psycopg.sql.SQL(
        "SELECT number FROM {table} WHERE NOT (number = ANY(%(numbers)s))"
        " ORDER BY number"
    ).format(table=psycopg.sql.Identifier(table))
    rows = conn.execute(query, {"numbers": sorted(seen.numbers)}).fetchall()
    return [row[0] for row in rows]


def log_numbers_not_in_file(conn, table: str, seen: DatevSeen, logger) -> None:
    """Log the numbers of ``table`` that the file of ``seen`` did not contain."""
    missing = numbers_not_in_file(conn, table, seen)
    if missing:
        logger.info(
            "%s: %d number(s) of %s not in the file: %s",
            seen.source,
            len(missing),
            table,
            ", ".join(missing),
        )
    else:
        logger.info("%s: the file contains every number of %s.", seen.source, table)
