import importlib.util
import logging
import pathlib

import pytest
from wsjrdp2027 import SpecialValue


_TOOLS = pathlib.Path(__file__).parents[4] / "accounting_tools"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, _TOOLS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def personal():
    return _load("import_personal_accounts")


@pytest.fixture(scope="module")
def ledger():
    return _load("import_ledger_accounts")


_DEBKRED_FIELDS = [
    "Konto",
    "Name (Adressattyp Unternehmen)",
    "Kurzbezeichnung",
    "Nummer Fremdsystem",
    "Straße (Rechnungsadresse)",
    "Adresszusatz (Rechnungsadresse)",
    "Postleitzahl (Rechnungsadresse)",
    "Ort (Rechnungsadresse)",
    "Land (Rechnungsadresse)",
    "IBAN-Nr. 1",
    "SWIFT-Code 1",
    "Kennz. Hauptbankverb. 1",
    "IBAN-Nr. 2",
    "SWIFT-Code 2",
    "Kennz. Hauptbankverb. 2",
]


def _debkred_file(tmp_path, rows: list[list[str]]) -> pathlib.Path:
    lines = [
        '"EXTF";700;16;"Debitoren/Kreditoren";5;20260115103000123',
        ";".join(_DEBKRED_FIELDS),
        *(";".join(row) for row in rows),
    ]
    path = tmp_path / "debkred.csv"
    path.write_text("\n".join(lines) + "\n", encoding="cp1252")
    return path


def test_personal_accounts_take_iban_and_bic_from_the_marked_slot_only(
    personal, tmp_path
):
    address = [""] * 5
    path = _debkred_file(
        tmp_path,
        [
            [
                "700001",
                "A",
                "",
                "",
                *address,
                "IBAN1",
                "BIC1",
                "0",
                "IBAN2",
                "BIC2",
                "1",
            ],
            ["700002", "", "", "", *address, "IBAN1", "BIC1", "0", "", "", "0"],
            ["700003", "C", "", "", *address, "IBAN1", "BIC1", "1", "IBAN2", "", "1"],
        ],
    )
    rows = personal._read_datev(path, 5)
    assert [(r["iban"], r["bic"]) for r in rows] == [
        ("IBAN2", "BIC2"),
        (None, None),
        (None, None),
    ]
    assert rows[0]["other_datev_columns"]["IBAN-Nr. 1"] == "IBAN1"
    assert rows[0]["other_datev_columns"]["Kennz. Hauptbankverb. 1"] is (
        SpecialValue.DELETE
    )


def test_personal_accounts_keep_only_an_empty_name(personal, tmp_path):
    row = ["700002", *[""] * 14]
    record = personal._read_datev(_debkred_file(tmp_path, [row]), 5)[0]
    assert "name" not in record
    assert record["street"] is None
    assert record["datev_short_name"] is None


def test_personal_account_numbers_follow_the_ledger_length(personal):
    personal._check_numbers([{"number": "7000001"}], "f", 6)
    with pytest.raises(SystemExit):
        personal._check_numbers([{"number": "700001"}], "f", 6)


def test_ledger_rows_skip_numbers_duplicated_after_padding(ledger, tmp_path, caplog):
    hitobito = tmp_path / "konten.csv"
    hitobito.write_text(
        "number,name,short_name\n123,A,a\n00123,B,b\n4000,C,c\n#1,D,d\n",
        encoding="utf-8",
    )
    with caplog.at_level(logging.WARNING):
        rows = ledger._source_rows("hitobito", hitobito, 5)
    assert [r["number"] for r in rows] == ["04000"]
    assert "'00123'" in caplog.text and "'#1'" in caplog.text
