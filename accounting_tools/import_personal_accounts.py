#!/usr/bin/env -S uv run
"""Import personal accounts from DATEV "Debitoren/Kreditoren" exports into
wsjrdp_personal_accounts.

Each file is a DTVF export (format category 16, CP1252, ";"). It writes name,
account_kind, iban, bic, the address, datev_short_name and
datev_nummer_fremdsystem; every other field goes to other_datev_columns.

  * An empty name keeps the stored name. Any other empty field clears the
    stored value.
  * IBAN and BIC come from the bank slot marked "Kennz. Hauptbankverb.";
    without exactly one marked slot both are empty. Every slot also stays in
    other_datev_columns.
  * A name equal to the stored name in CP1252 (the DATEV transliteration, see
    doc/fin/datev_cp1252.md in the hitobito_wsjrdp_2027 wagon) does not
    overwrite it.
  * Numbers must be personal account numbers: one digit more than the
    Sachkontenlänge of the latest DATEV batch. Anything else aborts the run.
    A number on more than one row is skipped.
  * datev_seen_at of every number in a file becomes the file's creation time
    when that is newer. After the import, the script logs the stored numbers
    the file did not contain.

All files are merged (in argument order) into ONE SingleTableUpsertPlanBuilder:
explicit INSERTs for unknown numbers and column-granular UPDATEs; accounts
whose target state equals the stored state are not touched. The
other_datev_columns JSONB is authoritative per covered key: keys the export
carries no value for are deleted, keys from other sources are preserved.
Inserts stamp created_at only. The import never touches short_name, aliases,
description, comment, status, represented_person_id, additional_info and
moss_uuid. The production approval is only requested when there is something
to write.
"""

from __future__ import annotations

import csv as _csv
import logging as _logging
import pathlib as _pathlib
import re as _re
import sys as _sys

import wsjrdp2027
from wsjrdp2027 import SpecialValue
from wsjrdp2027._internal.account_numbers import (
    drop_duplicate_numbers,
    is_personal_account_number,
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

_TABLE_NAME = "wsjrdp_personal_accounts"

_DATEV_FORMAT_NAME = "Debitoren/Kreditoren"

_DATEV_TO_COLUMN = {
    "Konto": "number",
    "Name (Adressattyp Unternehmen)": "name",
    "Kurzbezeichnung": "datev_short_name",
    "Nummer Fremdsystem": "datev_nummer_fremdsystem",
    "Straße (Rechnungsadresse)": "street",
    "Adresszusatz (Rechnungsadresse)": "address_second_line",
    "Postleitzahl (Rechnungsadresse)": "post_code",
    "Ort (Rechnungsadresse)": "city",
    "Land (Rechnungsadresse)": "country",
}

_MAIN_BANK_SLOT_MARKER = _re.compile(r"Kennz\.\s*Hauptbankverb\.\s*(\d+)")

# Values that carry no information in the DATEV export (structurally filled).
_DATEV_EMPTY_VALUES = {"", "0", "0,00"}


def _norm(value: object) -> str:
    return "" if value is None else str(value).strip()


def _require_datev_export(path: _pathlib.Path) -> None:
    with path.open(encoding="cp1252", newline="", errors="replace") as f:
        first = f.readline()
        second = f.readline()
    if not (_DATEV_FORMAT_NAME in first and "Konto" in second):
        raise SystemExit(
            f"{path}: unknown personal-accounts format (expected a DATEV "
            f"{_DATEV_FORMAT_NAME!r} DTVF export)."
        )


def _main_bank_slots(index: dict[str, int]) -> dict[str, int]:
    """Slot number -> column of its "Kennz. Hauptbankverb." field."""
    slots = {}
    for field, i in index.items():
        match = _MAIN_BANK_SLOT_MARKER.fullmatch(field)
        if match:
            slots[match.group(1)] = i
    return slots


def _main_bank_account(
    raw: list[str], index: dict[str, int], slots: dict[str, int], source: str
) -> tuple[str | None, str | None]:
    """IBAN and BIC of the one slot marked as main bank account, else empty."""
    marked = [slot for slot, i in slots.items() if _norm(raw[i]) == "1"]
    if len(marked) != 1:
        if marked:
            _LOGGER.warning(
                "%s: account %s marks %d bank slots as main; IBAN and BIC stay empty.",
                source,
                _norm(raw[index["Konto"]]),
                len(marked),
            )
        return None, None

    def field(name: str) -> str | None:
        i = index.get(f"{name} {marked[0]}")
        return (_norm(raw[i]) or None) if i is not None else None

    return field("IBAN-Nr."), field("SWIFT-Code")


def _read_datev(path: _pathlib.Path, length: int) -> list[dict[str, object]]:
    with path.open(encoding="cp1252", newline="") as f:
        raw_rows = list(_csv.reader(f, delimiter=";"))
    if len(raw_rows) < 2:
        raise SystemExit(f"{path}: too few lines for a DTVF export")
    header = [_norm(h) for h in raw_rows[1]]
    index = {h: i for i, h in enumerate(header)}
    missing = [h for h in _DATEV_TO_COLUMN if h not in index]
    if missing:
        raise SystemExit(f"{path}: DTVF header lacks expected field(s): {missing}")
    slots = _main_bank_slots(index)

    rows: list[dict[str, object]] = []
    for raw in raw_rows[2:]:
        raw = list(raw) + [""] * (len(header) - len(raw))
        number = _norm(raw[index["Konto"]])
        if not number:
            continue
        record: dict[str, object] = {
            "number": number,
            "account_kind": wsjrdp2027.datev.account_kind_for_account_number(
                number, length
            ),
        }
        for field, column in _DATEV_TO_COLUMN.items():
            record[column] = _norm(raw[index[field]]) or None
        if record["name"] is None:
            del record["name"]
        record["iban"], record["bic"] = _main_bank_account(raw, index, slots, path.name)
        record["other_datev_columns"] = {
            field: (value if value not in _DATEV_EMPTY_VALUES else SpecialValue.DELETE)
            for field, i in index.items()
            if field and field not in _DATEV_TO_COLUMN
            for value in [_norm(raw[i])]
        }
        rows.append(record)
    return drop_duplicate_numbers(rows, path.name, _LOGGER)


def _check_numbers(rows: list[dict[str, object]], source: str, length: int) -> None:
    """Personal account numbers have one digit more than the Sachkontenlänge;
    abort on anything else before writing."""
    bad = sorted(
        {
            str(r["number"])
            for r in rows
            if not is_personal_account_number(str(r["number"]), length)
        }
    )
    if bad:
        raise SystemExit(
            f"Import aborted ({source}): {len(bad)} account number(s) are not "
            f"{length + 1}-digit personal accounts: {', '.join(bad[:10])}"
        )


def _warn_name_drift(updates: list[dict], existing: dict[object, dict]) -> None:
    """A name inside an update delta is a genuine change (transliteration-equal
    values never reach the delta)."""
    drift = [
        (u["number"], existing.get(u["number"], {}).get("name"), u["name"])
        for u in updates
        if u.get("name") and existing.get(u["number"], {}).get("name") is not None
    ]
    for number, old, new in drift[:20]:
        _LOGGER.warning(
            "Name drift for %s: stored %r != incoming %r (incoming wins)",
            number,
            old,
            new,
        )
    if drift:
        _LOGGER.warning("%d name(s) differ (the incoming value wins).", len(drift))


def create_argument_parser():
    import argparse

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "files",
        nargs="+",
        help="DATEV Debitoren/Kreditoren DTVF exports.",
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
        argument_parser=create_argument_parser(), argv=argv, __file__=__file__
    )
    out_base = ctx.make_out_path(_SELF_NAME + "_{{ filename_suffix }}")
    ctx.configure_log_file(out_base.with_suffix(".log"))

    builder = SingleTableUpsertPlanBuilder(
        _TABLE_NAME, "number", [], time_zone=ctx.hitobito_time_zone
    )
    with ctx:
        ro_conn = ctx.hitobito_psycopg_connection(read_only=True)
        length = ledger_account_number_length(ro_conn)
        seens: list[DatevSeen] = []
        for raw_path in ctx.parsed_args.files:
            path = _pathlib.Path(raw_path)
            _require_datev_export(path)
            rows = _read_datev(path, length)
            _check_numbers(rows, path.name, length)
            _LOGGER.info("%s: %d personal accounts", path.name, len(rows))
            builder.merge_values(rows)
            seens.append(
                DatevSeen(
                    path.name,
                    wsjrdp2027.datev.datev_file_created_at(path),
                    frozenset(str(r["number"]) for r in rows),
                )
            )

        builder.load_existing(ro_conn)
        planned = builder.plan(skip_update_for_cp1252_equality=["name"])
        _warn_name_drift(planned.updates, builder.existing)
        seen_at_updates = sum(
            count_datev_seen_at_updates(ro_conn, _TABLE_NAME, seen) for seen in seens
        )
        _log_plan_summary(planned, seen_at_updates)

        if not planned.inserts and not planned.updates and not seen_at_updates:
            _LOGGER.info(
                "Personal accounts: nothing to write (%d untouched); skipping write.",
                len(planned.untouched_keys),
            )
        elif ctx.dry_run:
            _LOGGER.info("[dry-run] Not applying the plan.")
        else:
            # The plan summary above shows exactly what this approval applies.
            ctx.require_approval_to_run_in_prod()
            rw_conn = ctx.hitobito_psycopg_connection(read_only=False)
            inserted, updated = planned.apply(rw_conn, now=ctx.start_time)
            seen_updated = sum(
                apply_datev_seen_at(rw_conn, _TABLE_NAME, seen) for seen in seens
            )
            _LOGGER.info(
                "Personal accounts: %d inserted, %d updated, %d untouched "
                "(identical); datev_seen_at moved forward on %d row(s).",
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
