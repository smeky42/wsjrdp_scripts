#!/usr/bin/env -S uv run
"""Import cost-center master data from DATEV KOST-Stammdaten reports into
wsjrdp_cost_centers.

Each file is a KOST-Stammdaten report (.xlsx, header row containing
"Kostenstelle/-träger"). It writes ONLY number, name (Langbezeichnung) and
short_name (Kurzbezeichnung). The report is CP1252-limited: name and
short_name are compared transliteration-aware, so a stored Unicode value is
never degraded by its DATEV transliteration (see doc/fin/datev_cp1252.md in
the wagon); an empty field never clears a stored value. A number that is not
only letters and digits, or that is on more than one row, is skipped with a
warning.

datev_seen_at of every number in a file becomes the file's creation time when
that is newer. After the import, the script logs the stored numbers the file
did not contain.

Before writing, the stored rows are loaded (read-only) and diffed against the
files. Cost centers whose target state equals the stored state are NOT
touched; the remainder is split into explicit INSERTs (unknown number) and
UPDATEs (no upsert), so a re-run of the same files touches nothing.
created_at / updated_at are set here (created_at only on insert). All files
are merged (in argument order) into ONE plan with a single apply() at the
end. The production approval is only requested when there is something to
write.
"""

from __future__ import annotations

import logging as _logging
import pathlib as _pathlib
import sys as _sys

import wsjrdp2027
from wsjrdp2027._internal.account_numbers import (
    drop_duplicate_numbers,
    drop_irregular_numbers,
)
from wsjrdp2027._internal.datev_seen_at import (
    DatevSeen,
    apply_datev_seen_at,
    count_datev_seen_at_updates,
    log_numbers_not_in_file,
)
from wsjrdp2027._internal.single_table_upsert_plan import (
    SingleTableUpsertPlanBuilder,
)


_SELF_NAME = _pathlib.Path(__file__).stem
_LOGGER = _logging.getLogger(__name__)

_TABLE_NAME = "wsjrdp_cost_centers"


def _require_datev_kost(path: _pathlib.Path) -> None:
    if path.suffix.lower() not in (".xlsx", ".xlsm", ".xls"):
        raise SystemExit(
            f"{path}: unbekanntes Kostenstellen-Format (erwartet DATEV "
            f"KOST-Stammdaten .xlsx)."
        )


_DATEV_KOST_HEADER = ("Kostenstelle/-träger", "Langbezeichnung", "Kurzbezeichnung")


def _read_datev_kost(path: _pathlib.Path) -> list[dict]:
    """Read the DATEV KOST-Stammdaten report (.xlsx). The report carries a
    few metadata lines before the actual header row; locate the header by its
    "Kostenstelle/-träger" cell and take only number, Langbezeichnung and
    Kurzbezeichnung from the rows below."""
    import openpyxl

    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        rows = list(wb[wb.sheetnames[0]].iter_rows(values_only=True))
    finally:
        wb.close()

    def norm(value: object) -> str:
        return "" if value is None else str(value).strip()

    header_index = columns = None
    for i, row in enumerate(rows):
        cells = [norm(c) for c in (row or [])]
        if _DATEV_KOST_HEADER[0] in cells:
            try:
                columns = tuple(cells.index(h) for h in _DATEV_KOST_HEADER)
            except ValueError as e:
                raise SystemExit(f"{path}: KOST-Headerzeile unvollständig: {e}")
            header_index = i
            break
    if header_index is None or columns is None:
        raise SystemExit(
            f"{path}: keine Headerzeile mit {_DATEV_KOST_HEADER[0]!r} gefunden."
        )

    out: list[dict] = []
    for row in rows[header_index + 1 :]:
        if not row:
            continue
        number = norm(row[columns[0]] if columns[0] < len(row) else None)
        if not number:
            continue
        # An empty report field is OMITTED: not mentioning a column leaves the
        # stored value untouched (an empty DATEV field never clears).
        record: dict = {"number": number}
        name = norm(row[columns[1]] if columns[1] < len(row) else None)
        if name:
            record["name"] = name
        short_name = norm(row[columns[2]] if columns[2] < len(row) else None)
        if short_name:
            record["short_name"] = short_name
        out.append(record)
    return out


def _kost_rows(path: _pathlib.Path) -> list[dict]:
    rows = drop_irregular_numbers(_read_datev_kost(path), path.name, _LOGGER)
    return drop_duplicate_numbers(rows, path.name, _LOGGER)


def create_argument_parser():
    import argparse

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "files",
        nargs="+",
        help="DATEV KOST-Stammdaten .xlsx files.",
    )
    p.add_argument(
        "--rollback-for-testing",
        action="store_true",
        default=False,
        help="Apply the plan, then ROLLBACK instead of committing (testing).",
    )
    return p


def _log_plan_summary(planned, seen_at_updates: int) -> None:
    """Show what an approval would apply -- logged BEFORE the production
    approval is requested."""
    for table, counts in planned.operation_counts().items():
        _LOGGER.info(
            "Planned for %s: %d INSERTs, %d UPDATEs, %d DELETEs (%d untouched); "
            "datev_seen_at moves forward on %d stored row(s).",
            table,
            counts.inserts,
            counts.updates,
            counts.deletes,
            len(planned.untouched_keys),
            seen_at_updates,
        )
    for label, rows in (("INSERT", planned.inserts), ("UPDATE", planned.updates)):
        if not rows:
            continue
        keys = [str(row["number"]) for row in rows]
        shown = ", ".join(keys[:10])
        if len(keys) > 10:
            shown += f", ... (+{len(keys) - 10} more)"
        _LOGGER.info("  %s: %s", label, shown)


def main(argv=None):
    ctx = wsjrdp2027.WsjRdpContext(
        argument_parser=create_argument_parser(),
        argv=argv,
        __file__=__file__,
    )
    out_base = ctx.make_out_path(_SELF_NAME + "_{{ filename_suffix }}")
    ctx.configure_log_file(out_base.with_suffix(".log"))

    # All files are merged into ONE plan builder (in argument order; a later
    # file wins on colliding columns), so there is exactly one plan and at
    # most one write() at the end.
    builder = SingleTableUpsertPlanBuilder(
        _TABLE_NAME, "number", [], time_zone=ctx.hitobito_time_zone
    )
    cp1252_columns: set[str] = set()
    seens: list[DatevSeen] = []
    for raw_path in ctx.parsed_args.files:
        path = _pathlib.Path(raw_path)
        _require_datev_kost(path)
        rows = _kost_rows(path)
        # A mere CP1252 transliteration keeps an existing Unicode value, both
        # when merging files and when comparing with the database.
        file_columns = sorted({c for r in rows for c in r if c != "number"})
        cp1252_columns.update(file_columns)
        builder.merge_values(rows, keep_existing_for_cp1252_equality=file_columns)
        seens.append(
            DatevSeen(
                path.name,
                wsjrdp2027.datev.datev_file_created_at(path),
                frozenset(r["number"] for r in rows),
            )
        )
        _LOGGER.info("%s: %d Kostenstellen aus %s", path.name, len(rows), path)

    with ctx:
        ro_conn = ctx.hitobito_psycopg_connection(read_only=True)
        builder.load_existing(ro_conn)
        planned = builder.plan(
            skip_update_for_cp1252_equality=sorted(cp1252_columns) or False
        )
        seen_at_updates = sum(
            count_datev_seen_at_updates(ro_conn, _TABLE_NAME, seen) for seen in seens
        )
        _log_plan_summary(planned, seen_at_updates)

        if not planned.inserts and not planned.updates and not seen_at_updates:
            _LOGGER.info(
                "Cost centers: nothing to write (%d untouched); skipping write.",
                len(planned.untouched_keys),
            )
        elif ctx.dry_run:
            _LOGGER.info("[dry-run] Not applying the plan.")
        else:
            # The plan summary above shows exactly what this approval applies.
            ctx.require_approval_to_run_in_prod()
            rw_conn = ctx.hitobito_psycopg_connection(read_only=False)
            # Aware start time; the pg_table_* helpers turn it into
            # Rails-compatible UTC-naive created_at/updated_at stamps via the
            # session time zone.
            inserted, updated = planned.apply(rw_conn, now=ctx.start_time)
            seen_updated = sum(
                apply_datev_seen_at(rw_conn, _TABLE_NAME, seen) for seen in seens
            )
            _LOGGER.info(
                "Cost centers: %d inserted, %d updated, %d untouched (identical); "
                "datev_seen_at moved forward on %d row(s).",
                len(inserted),
                len(updated),
                len(planned.untouched_keys),
                seen_updated,
            )
            if ctx.parsed_args.rollback_for_testing:
                _LOGGER.warning(
                    "ROLLBACK (--rollback-for-testing given) - no changes committed"
                )
                rw_conn.rollback()
        for seen in seens:
            log_numbers_not_in_file(ro_conn, _TABLE_NAME, seen, _LOGGER)
        # The commit happens implicitly when the `with ctx:` block exits
        # cleanly; an exception before that leaves the database untouched.


if __name__ == "__main__":
    _sys.exit(main())
