"""Tests for the master-data number rules."""

import logging

import pytest
from wsjrdp2027._internal.account_numbers import (
    drop_duplicate_numbers,
    drop_irregular_numbers,
    drop_rows,
    is_personal_account_number,
    is_regular_number,
    ledger_account_number,
)


@pytest.mark.parametrize(
    ("number", "regular"),
    [
        ("12345", True),
        ("ab1", True),
        ("~0b1c", False),
        ("", False),
        ("12 34", False),
        ("ä1", False),
        ("1\n", False),
    ],
)
def test_regular_numbers_are_letters_and_digits(number, regular):
    assert is_regular_number(number) is regular


def test_ledger_account_number_pads_only_regular():
    assert ledger_account_number(" 12 ", 5) == "00012"
    assert ledger_account_number("~1", 5) == "~1"
    assert ledger_account_number(123456, 5) == "123456"


def test_personal_account_numbers_have_length_plus_one_ascii_digits():
    assert is_personal_account_number("700001", 5)
    assert is_personal_account_number("7000001", 6)
    assert not is_personal_account_number("070001", 5)
    assert not is_personal_account_number("7000001", 5)
    assert not is_personal_account_number("7٠٠٠٠١", 5)


def test_drop_irregular_numbers_warns(caplog):
    rows = [{"number": "1"}, {"number": "~a"}, {"number": None}, {"number": 12}]
    with caplog.at_level(logging.WARNING):
        kept = drop_irregular_numbers(rows, "f.csv", logging.getLogger("t"))
    assert kept == [{"number": "1"}]
    assert "'~a'" in caplog.text


def test_duplicate_numbers_skip_all_their_rows_and_log_each_once(caplog):
    rows = [{"number": n} for n in ("1", "2", "1", "3", "1", "3")]
    with caplog.at_level(logging.ERROR):
        kept = drop_duplicate_numbers(rows, "f.csv", logging.getLogger("t"))
    assert kept == [{"number": "2"}]
    assert [r.levelno for r in caplog.records] == [logging.ERROR, logging.ERROR]


def test_drop_rows_warns_once_per_dropped_row(caplog):
    rows = [{"number": "a"}, {"number": "b"}, {"number": "c"}]
    with caplog.at_level(logging.WARNING):
        kept = drop_rows(
            rows, lambda n: n != "a", "is not a", "f.csv", logging.getLogger("t")
        )
    assert kept == [{"number": "a"}]
    assert len(caplog.records) == 2
