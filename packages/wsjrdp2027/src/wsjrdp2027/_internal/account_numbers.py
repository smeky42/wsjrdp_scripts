"""Account numbers of the Hitobito finance tables.

A ledger account number (Sachkonto) has the Sachkontenlänge L; Excel drops its
leading zeros. A personal account number has L + 1 digits: creditors start
with 7-9, debitors with 1-6. This module reads L from the latest DATEV batch,
5 by default. Hitobito has its own setting
``fin.ledger_account_number_length``.

The scripts import regular numbers only: letters and digits.
"""

from __future__ import annotations

import collections as _collections
import re as _re
import typing as _typing


DEFAULT_LEDGER_ACCOUNT_NUMBER_LENGTH = 5


def ledger_account_number_length(conn) -> int:
    """The Sachkontenlänge of the latest DATEV batch in Hitobito, else the default."""
    row = conn.execute(
        "SELECT ledger_account_number_length FROM datev_booking_batches"
        " WHERE ledger_account_number_length IS NOT NULL ORDER BY id DESC LIMIT 1"
    ).fetchone()
    return int(row[0]) if row else DEFAULT_LEDGER_ACCOUNT_NUMBER_LENGTH


def is_regular_number(number: str) -> bool:
    """Whether ``number`` is a regular master-data number: letters and digits only."""
    return _re.fullmatch(r"[A-Za-z0-9]+", number) is not None


def duplicate_numbers(numbers: _typing.Iterable[str], source: str, logger) -> set[str]:
    """Numbers that occur more than once; each is logged as an error."""
    counts = _collections.Counter(numbers)
    duplicates = {number for number, count in counts.items() if count > 1}
    for number in sorted(duplicates):
        logger.error(
            "%s: number %r occurs in more than one row; all its rows are skipped.",
            source,
            number,
        )
    return duplicates


def drop_rows(
    rows: list[dict],
    is_dropped: _typing.Callable[[_typing.Any], bool],
    reason: str,
    source: str,
    logger,
) -> list[dict]:
    """``rows`` without those whose ``number`` ``is_dropped``; each dropped
    number is logged as a warning with ``reason``."""
    kept = []
    for r in rows:
        number = r.get("number")
        if is_dropped(number):
            logger.warning("%s: number %r %s; row skipped.", source, number, reason)
        else:
            kept.append(r)
    return kept


def drop_irregular_numbers(rows: list[dict], source: str, logger) -> list[dict]:
    """``rows`` without those whose ``number`` is no regular number."""
    return drop_rows(
        rows,
        lambda n: not (isinstance(n, str) and is_regular_number(n)),
        "is not only letters and digits",
        source,
        logger,
    )


def drop_duplicate_numbers(rows: list[dict], source: str, logger) -> list[dict]:
    """``rows`` without those whose ``number`` occurs in more than one row."""
    duplicates = duplicate_numbers((r["number"] for r in rows), source, logger)
    return [r for r in rows if r["number"] not in duplicates]


def ledger_account_number(value: object, length: int) -> str:
    """Trimmed number; letters and digits shorter than ``length`` get leading zeros."""
    s = "" if value is None else str(value).strip()
    return s.zfill(length) if is_regular_number(s) and len(s) < length else s


def is_personal_account_number(number: str, length: int) -> bool:
    """Whether ``number`` is a personal account number for the Sachkontenlänge
    ``length``."""
    return _re.fullmatch(rf"[1-9][0-9]{{{length}}}", number) is not None
