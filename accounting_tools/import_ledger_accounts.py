#!/usr/bin/env -S uv run
"""Import ledger-account (Sachkonto) master data into wsjrdp_ledger_accounts,
auto-detecting the source of each given file.

Supported sources (detected by extension + header):

  * DATEV Sachkonten export (.xlsx, or .csv with a "Konto von" column) --
    writes: name, account_kind (derived from the number for now), datev_purpose
    ("Kontenzweck"), datev_function_type ("HFTyp"), datev_function_number
    ("Funktion"), datev_additional_function ("Zusatzfunktion") and any remaining
    populated columns into other_datev_columns (FE, Anlagenspiegelfkt.,
    non-standard S/B/K/I herkunft, ...). datev_seen_at of every number in the
    file becomes the file's creation time when that is newer; after the
    import, the script logs the stored numbers the file did not contain.
  * Hitobito accounts CSV -- columns number,name,short_name. Writes: name,
    short_name (Hitobito-only), account_kind (derived from the number).

Rules:
  * `number` is the shared key; account numbers are left-padded with zeros to
    the Sachkontenlänge of the latest DATEV batch, 5 by default (Excel drops
    the leading zero of class-0 accounts).
  * Both sources MAY overwrite `name`; a mismatch against the stored name is
    logged, then overwritten. A DATEV name equal to the stored name in CP1252
    does not overwrite it.
  * Each branch touches ONLY its own columns: short_name is written only by
    the Hitobito branch; no branch touches aliases, description, comment,
    status, additional_info and moss_uuid (display_short_name is
    database-generated).
  * Before writing, the stored rows are loaded (read-only) and diffed against
    the incoming data (CP1252-transliteration-aware for DATEV text). Accounts
    whose target state equals the stored state are NOT touched at all; the
    remainder is split into explicit INSERTs (unknown number) and UPDATEs
    (no upsert). Idempotent: a re-run of the same files touches nothing.
  * The other_datev_columns JSONB is MERGED per key: a file is authoritative
    only for the keys its format covers -- covered keys are set (or DELETED
    when the export carries no value for them), other keys are preserved.
  * A number that is not only letters and digits, a longer number that is no
    personal account number, and a number on more than one row (after
    padding) are skipped with a warning.
  * Numbers with one digit more than the Sachkontenlänge (debtors 1...,
    creditors 7...-9...) are personal accounts (wsjrdp_personal_accounts);
    they abort the run.
"""

from __future__ import annotations

import csv as _csv
import logging as _logging
import pathlib as _pathlib
import sys as _sys
import typing as _typing

import wsjrdp2027
from wsjrdp2027 import SpecialValue
from wsjrdp2027._internal.account_numbers import (
    drop_duplicate_numbers,
    drop_irregular_numbers,
    drop_rows,
    is_personal_account_number,
    is_regular_number,
    ledger_account_number,
    ledger_account_number_length,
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

_TABLE_NAME = "wsjrdp_ledger_accounts"

# Column order of the DATEV Sachkonten export (positional -- the three "S/B/K/I"
# herkunft columns share a header, so we cannot read it as a dict).
_DATEV_HEADER = [
    "Konto von",
    "Konto bis",
    "S/B/K/I",
    "Beschriftung",
    "S/B/K/I",
    "Zusatzfunktion",
    "HFTyp",
    "Funktion",
    "FE",
    "Faktor 2",
    "Konto 1",
    "Konto 2",
    "S/B/K/I",
    "Anlagenspiegelfkt.",
    "S/B/I",
    "Kontenzweck",
]


def _norm(value: object) -> str:
    return "" if value is None else str(value).strip()


def _int_or_none(value: object) -> int | None:
    s = _norm(value)
    return int(s) if s.lstrip("-").isdigit() else None


def _check_no_personal_accounts(
    numbers: _typing.Iterable[str], source: str, length: int
) -> None:
    """Numbers with one digit more than the Sachkontenlänge are personal
    accounts (debtors 1..., creditors 7...-9...) and belong to
    wsjrdp_personal_accounts. Abort before writing anything."""
    personal = sorted({n for n in numbers if is_personal_account_number(n, length)})
    if personal:
        _LOGGER.error(
            "%s: %d personal account number(s): %s",
            source,
            len(personal),
            ", ".join(personal[:10]),
        )
        raise SystemExit(
            f"Import aborted ({source}): personal account numbers (Debitoren/Kreditoren) "
            "belong to wsjrdp_personal_accounts (import_personal_accounts.py), not "
            "ledger accounts. Re-export the Sachkonten WITHOUT bespielte Personenkonten."
        )


def _drop_too_long_numbers(rows: list[dict], source: str, length: int) -> list[dict]:
    """Rows without regular numbers longer than the Sachkontenlänge. Personal
    account numbers stay: they abort the run."""

    def too_long(number: object) -> bool:
        s = str(number)
        return (
            is_regular_number(s)
            and len(s) > length
            and not is_personal_account_number(s, length)
        )

    return drop_rows(
        rows, too_long, f"is longer than {length} characters", source, _LOGGER
    )


# --- source detection --------------------------------------------------------


def _iter_rows(path: _pathlib.Path) -> _typing.Iterator[list]:
    """Yield each row as a positional list, for .xlsx or .csv alike."""
    if path.suffix.lower() in (".xlsx", ".xlsm", ".xls"):
        import openpyxl

        wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
        try:
            for row in wb[wb.sheetnames[0]].iter_rows(values_only=True):
                yield list(row)
        finally:
            wb.close()
    else:
        with path.open(encoding="utf-8-sig", newline="") as f:
            for row in _csv.reader(f):
                yield row


def _detect_source(path: _pathlib.Path) -> str:
    if path.suffix.lower() in (".xlsx", ".xlsm", ".xls"):
        return "datev"
    with path.open(encoding="utf-8-sig", newline="") as f:
        header = f.readline()
    if "Konto von" in header:
        return "datev"
    if "short_name" in header:
        return "hitobito"
    raise SystemExit(f"{path}: unbekanntes Stammdaten-Format (Header: {header!r})")


# --- readers (return list of column dicts) -----------------------------------


def _read_datev(path: _pathlib.Path, length: int) -> list[dict]:
    rows = _iter_rows(path)
    header = [_norm(c) for c in next(rows, [])]
    if len(header) < 16 or header[0] != "Konto von" or header[15] != "Kontenzweck":
        raise SystemExit(
            f"{path}: unerwartete DATEV-Sachkonten-Spalten (erwartet 'Konto von' "
            f"... 'Kontenzweck', gefunden: {header[:2]} ... {header[-1:]})"
        )
    out: list[dict] = []
    for r in rows:
        r = list(r) + [None] * (16 - len(r))
        number = ledger_account_number(r[0], length)
        if not number:
            continue
        konto_bis = ledger_account_number(r[1], length)
        if konto_bis and konto_bis != number:
            _LOGGER.warning(
                "Konto %s: Bereich Konto von != Konto bis (%s..%s) -- als "
                "Einzelkonto %s behandelt",
                number,
                number,
                konto_bis,
                number,
            )
        # The export is authoritative for exactly these keys: a meaningful
        # value is set, an empty/default one DELETES the key; keys from other
        # sources inside the JSONB stay untouched (SpecialValue.DELETE semantics).
        other: dict[str, object] = {}
        for idx, key in (
            (2, "S/B/K/I (Beschriftung)"),
            (4, "S/B/K/I (Kontenfunktion)"),
            (12, "S/B/K/I (Anlagenspiegel)"),
            (14, "S/B/I (Kontenzweck)"),
        ):
            v = _norm(r[idx])
            other[key] = v if (v and v != "S") else SpecialValue.DELETE
        for idx, key in ((8, "FE"), (13, "Anlagenspiegelfkt.")):
            n = _int_or_none(r[idx])
            other[key] = n if n else SpecialValue.DELETE
        out.append(
            {
                "number": number,
                "name": _norm(r[3]) or None,
                "account_kind": wsjrdp2027.datev.account_kind_for_account_number(
                    number, length
                ),
                "datev_purpose": _norm(r[15]) or None,
                "datev_function_type": _int_or_none(r[6]),  # HFTyp
                "datev_function_number": _int_or_none(r[7]),  # Funktion
                "datev_additional_function": _int_or_none(r[5]),  # Zusatzfunktion
                "other_datev_columns": other,
            }
        )
    return out


def _read_hitobito(path: _pathlib.Path, length: int) -> list[dict]:
    out: list[dict] = []
    with path.open(encoding="utf-8-sig", newline="") as f:
        for row in _csv.DictReader(f):
            number = ledger_account_number(row.get("number"), length)
            if not number:
                continue
            out.append(
                {
                    "number": number,
                    "name": _norm(row.get("name")) or None,
                    "short_name": _norm(row.get("short_name")) or None,
                    "account_kind": wsjrdp2027.datev.account_kind_for_account_number(
                        number, length
                    ),
                }
            )
    return out


# --- diff / plan / write -----------------------------------------------------


# Free-text columns of the DATEV branch: a DATEV export carries only their
# CP1252 form, so they are compared through to_win1252_compatible (see
# doc/fin/datev_cp1252.md in the hitobito_wsjrdp_2027 wagon).
_DATEV_TRANSLIT_COLUMNS = ("name", "datev_purpose", "other_datev_columns")


def _warn_name_drift(updates: list[dict], existing: dict) -> None:
    """A name inside an update delta is a genuine change (transliteration-equal
    values never reach the delta): where a name was stored before, the sources
    drifted apart."""
    drift = [
        (u["number"], existing.get(u["number"], {}).get("name"), u["name"])
        for u in updates
        if u.get("name") and existing.get(u["number"], {}).get("name") is not None
    ]
    for number, old, new in drift[:20]:
        _LOGGER.warning(
            "Namens-Drift Konto %s: gespeichert %r != importiert %r (Sync-Fehler?)",
            number,
            old,
            new,
        )
    if drift:
        _LOGGER.warning(
            "%d Konto/-en mit abweichendem Namen (Name wird ueberschrieben).",
            len(drift),
        )


def _log_plan_summary(planned, seen_at_updates: int) -> None:
    """Show what an approval would apply -- logged BEFORE the production
    approval is requested."""
    for table, counts in planned.operation_counts().items():
        _LOGGER.info(
            "Geplant fuer %s: %d INSERTs, %d UPDATEs, %d DELETEs (%d unangetastet); "
            "datev_seen_at rueckt bei %d gespeicherten Konten vor.",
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
            shown += f", ... (+{len(keys) - 10} weitere)"
        _LOGGER.info("  %s: %s", label, shown)


def _source_rows(source: str, path: _pathlib.Path, length: int) -> list[dict]:
    reader = _read_datev if source == "datev" else _read_hitobito
    rows = drop_irregular_numbers(reader(path, length), path.name, _LOGGER)
    rows = drop_duplicate_numbers(rows, path.name, _LOGGER)
    return _drop_too_long_numbers(rows, path.name, length)


def create_argument_parser():
    import argparse

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "files",
        nargs="+",
        help="Stammdaten-Dateien (DATEV .xlsx/.csv, Hitobito .csv); "
        "die Quelle wird je Datei automatisch erkannt.",
    )
    p.add_argument(
        "--rollback-for-testing",
        action="store_true",
        default=False,
        help="Apply the plan, then ROLLBACK instead of committing (testing).",
    )
    return p


def main(argv=None):
    ctx = wsjrdp2027.WsjRdpContext(
        argument_parser=create_argument_parser(), argv=argv, __file__=__file__
    )
    out_base = ctx.make_out_path(_SELF_NAME + "_{{ filename_suffix }}")
    ctx.configure_log_file(out_base.with_suffix(".log"))

    # All files are merged into ONE plan builder (in argument order; a later
    # file wins on colliding columns, and for DATEV files a mere CP1252
    # transliteration never overwrites an earlier Unicode value), so there is
    # exactly one plan and at most one apply() at the end.
    builder = SingleTableUpsertPlanBuilder(
        _TABLE_NAME, "number", [], time_zone=ctx.hitobito_time_zone
    )
    with ctx:
        ro_conn = ctx.hitobito_psycopg_connection(read_only=True)
        # Excel drops leading zeros; the latest DATEV batch says how many.
        length = ledger_account_number_length(ro_conn)
        plan_translit: set[str] = set()
        seens: list[DatevSeen] = []
        for path_str in ctx.parsed_args.files:
            path = _pathlib.Path(path_str)
            source = _detect_source(path)
            rows = _source_rows(source, path, length)
            _check_no_personal_accounts(
                (r["number"] for r in rows), f"{source}:{path.name}", length
            )
            _LOGGER.info(
                "%s: %d Konten aus %s (Quelle: %s)", path.name, len(rows), path, source
            )
            if source == "datev":
                file_columns = {column for row in rows for column in row}
                columns = [c for c in _DATEV_TRANSLIT_COLUMNS if c in file_columns]
                plan_translit.update(columns)
                builder.merge_values(rows, keep_existing_for_cp1252_equality=columns)
                seens.append(
                    DatevSeen(
                        path.name,
                        wsjrdp2027.datev.datev_file_created_at(path),
                        frozenset(r["number"] for r in rows),
                    )
                )
            else:
                builder.merge_values(rows)

        builder.load_existing(ro_conn)
        planned = builder.plan(
            skip_update_for_cp1252_equality=sorted(plan_translit) or False
        )
        _warn_name_drift(planned.updates, builder.existing)
        seen_at_updates = sum(
            count_datev_seen_at_updates(ro_conn, _TABLE_NAME, seen) for seen in seens
        )
        _log_plan_summary(planned, seen_at_updates)

        if not planned.inserts and not planned.updates and not seen_at_updates:
            _LOGGER.info(
                "Sachkonten: nichts zu schreiben (%d unangetastet).",
                len(planned.untouched_keys),
            )
        elif ctx.dry_run:
            _LOGGER.info("[dry-run] Plan wird nicht angewendet.")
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
                "Sachkonten: %d neu, %d aktualisiert, %d unangetastet (identisch); "
                "datev_seen_at bei %d Konten vorgerueckt.",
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
