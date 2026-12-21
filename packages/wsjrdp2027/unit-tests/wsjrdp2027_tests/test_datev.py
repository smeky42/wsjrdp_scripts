"""Tests for the DATEV helpers, mainly the CP1252 transliteration.

DATEV exports are Windows-1252. `to_win1252_compatible` reproduces the
transliteration DATEV applies, so it is also the canonical form for comparing a
value read from a DATEV export against a Unicode value in our database (see
doc/fin/datev_cp1252.md in the hitobito_wsjrdp_2027 wagon).
"""

import datetime
import os

import pytest
import wsjrdp2027


to_win1252_compatible = wsjrdp2027.datev.to_win1252_compatible
win1252_matches_stored = wsjrdp2027.datev.win1252_matches_stored


# (language, alphabet, expected). Characters contained in CP1252 must pass
# through unchanged; everything else degrades to its base letter.
LANGUAGE_ALPHABETS = [
    # Fully representable in CP1252 -> unchanged.
    ("German", "äöüÄÖÜß", "äöüÄÖÜß"),
    ("Danish", "æøåÆØÅ", "æøåÆØÅ"),
    ("Swedish", "åäöÅÄÖ", "åäöÅÄÖ"),
    ("Finnish", "äöåÄÖÅšžŠŽ", "äöåÄÖÅšžŠŽ"),
    ("Icelandic", "áéíóúýþðæöÁÉÍÓÚÝÞÐÆÖ", "áéíóúýþðæöÁÉÍÓÚÝÞÐÆÖ"),
    # Partly outside CP1252 -> those characters lose their diacritic.
    ("Polish", "ąćęłńóśźżĄĆĘŁŃÓŚŹŻ", "acelnószzACELNÓSZZ"),
    ("Czech", "áčďéěíňóřšťúůýžÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ", "ácdéeínórštúuýžÁCDÉEÍNÓRŠTÚUÝŽ"),
    ("Hungarian", "áéíóöőúüűÁÉÍÓÖŐÚÜŰ", "áéíóöoúüuÁÉÍÓÖOÚÜU"),
]


@pytest.mark.parametrize("language,alphabet,expected", LANGUAGE_ALPHABETS)
def test_alphabet(language: str, alphabet: str, expected: str):
    assert to_win1252_compatible(alphabet) == expected


@pytest.mark.parametrize("language,alphabet,expected", LANGUAGE_ALPHABETS)
def test_alphabet_survives_a_cp1252_roundtrip(
    language: str, alphabet: str, expected: str
):
    """The whole point: the result must be writable to a CP1252 file."""
    assert to_win1252_compatible(alphabet).encode("cp1252").decode("cp1252") == expected


@pytest.mark.parametrize(
    "char,expected",
    [
        # NFD exposes no base character for these (the stroke/bar is part of the
        # glyph), so they need the explicit fallback table.
        ("ł", "l"),
        ("Ł", "L"),
        ("đ", "d"),
        ("Đ", "D"),
        ("ħ", "h"),
        ("ŧ", "t"),
        ("ı", "i"),
        ("ẞ", "SS"),  # capital sharp s: no single CP1252 upper-case form
    ],
)
def test_character_without_nfd_base(char: str, expected: str):
    assert to_win1252_compatible(char) == expected


@pytest.mark.parametrize(
    "text,expected",
    [
        ("", ""),
        ("Konto 700026", "Konto 700026"),  # ASCII is never touched
        ("ZHP Chorągiew Gdańska", "ZHP Choragiew Gdanska"),
        ("Łódź", "Lódz"),  # ó is CP1252 and stays, Ł/ź do not
        ("STRAẞE", "STRASSE"),
        ("Müller & Co. KG", "Müller & Co. KG"),  # German umlaut stays
    ],
)
def test_text(text: str, expected: str):
    assert to_win1252_compatible(text) == expected


@pytest.mark.parametrize(
    "datev,stored,expected",
    [
        # Unchanged: identical, or the stored value reduced to CP1252.
        ("Müller", "Müller", True),
        ("", "", True),
        (None, None, True),
        ("Gdansk", "Gdańsk", True),
        ("Lódz", "Łódź", True),
        ("STRASSE", "STRAẞE", True),
        # Genuinely different.
        ("Danzig", "Gdańsk", False),
        ("Meier", "Müller", False),
        ("Gdansk ", "Gdańsk", False),  # trailing space is a real difference
        # DATEV delivers MORE than we hold -> a change, so the import upgrades.
        ("Gdańsk", "Gdansk", False),
        # None matches only None.
        (None, "Gdansk", False),
        ("Gdansk", None, False),
    ],
)
def test_win1252_matches_stored(datev: str | None, stored: str | None, expected: bool):
    """The importers' check: has this DATEV text changed against what we store?"""
    assert win1252_matches_stored(datev, stored) is expected


@pytest.mark.parametrize("rich,reduced", [("Gdańsk", "Gdansk"), ("Łódź", "Lódz")])
def test_win1252_matches_stored_is_deliberately_asymmetric(rich: str, reduced: str):
    """A reduced DATEV text against a rich stored one is "unchanged" (keep ours),
    but a rich DATEV text against a reduced stored one is a CHANGE -- that is how
    a future full-charset export upgrades our data."""
    assert win1252_matches_stored(reduced, rich) is True
    assert win1252_matches_stored(rich, reduced) is False


@pytest.mark.parametrize("rich,reduced", [("Gdańsk", "Gdansk"), ("Łódź", "Lódz")])
def test_stored_value_only_ever_ratchets_up(rich: str, reduced: str):
    """Repeated imports never fall back: once the rich form is stored, a reduced
    export leaves it alone; a reduced store is lifted by a rich export and then
    stays put."""
    stored = reduced
    for datev in (rich, reduced, rich, reduced):  # alternating export encodings
        if not win1252_matches_stored(datev, stored):
            stored = datev  # importer would update
    assert stored == rich


def test_account_kind_of_personal_accounts_follows_the_first_digit() -> None:
    kind = wsjrdp2027.datev.account_kind_for_account_number
    assert [kind(n) for n in ("700154", "812345", "912345")] == ["CREDITOR"] * 3
    assert [kind(n) for n in ("100001", "612345")] == ["DEBITOR"] * 2
    assert [kind(n) for n in ("012345", "7A0001", "７00001", "")] == ["UNKNOWN"] * 4
    assert kind("7000001", ledger_length=6) == "CREDITOR"


def test_dtvf_created_at_is_german_local_time_stored_as_utc(tmp_path) -> None:
    file_created_at = wsjrdp2027.datev.datev_file_created_at
    winter = tmp_path / "winter.csv"
    winter.write_text('"EXTF";700;16;"Debitoren/Kreditoren";5;20260115103000123;\n')
    summer = tmp_path / "summer.csv"
    summer.write_text('"DTVF";700;16;"Debitoren/Kreditoren";5;20260715103000123;\n')
    utc = datetime.UTC
    assert file_created_at(winter) == datetime.datetime(2026, 1, 15, 9, 30, tzinfo=utc)
    assert file_created_at(summer) == datetime.datetime(2026, 7, 15, 8, 30, tzinfo=utc)
    assert wsjrdp2027.datev.parse_dtvf_created_at("20261332000000000") is None


def test_file_without_dtvf_header_uses_xlsx_created_else_mtime(tmp_path) -> None:
    import openpyxl

    workbook = openpyxl.Workbook()
    workbook.properties.created = datetime.datetime(2026, 3, 1, 12, 0)  # noqa: DTZ001
    xlsx = tmp_path / "kost.xlsx"
    workbook.save(xlsx)
    plain = tmp_path / "konten.csv"
    plain.write_text("Konto von;Beschriftung\n")
    os.utime(plain, (0, 1_700_000_000))
    utc = datetime.UTC
    assert wsjrdp2027.datev.datev_file_created_at(xlsx) == datetime.datetime(
        2026, 3, 1, 12, 0, tzinfo=utc
    )
    assert wsjrdp2027.datev.datev_file_created_at(plain) == (
        datetime.datetime.fromtimestamp(1_700_000_000, utc)
    )
