#!/usr/bin/env -S uv run
"""Unverträglichkeits-/Essgewohnheiten-Liste pro Unit/Gruppe
(status = 'confirmed').

Die Excel-Datei enthält
  * als erstes Blatt die Zusammenfassung: eine Zeile pro Gruppe (sortiert nach
    primary_group_id) mit der Anzahl je Essensgewohnheit, der Anzahl Personen
    mit Essensbesonderheiten, Allergien bzw. Details zur Ernährung, der Anzahl
    je Lebensmittelallergie (aus den Jamboree-Daten) sowie eine Summenzeile,
    und
  * danach ein Blatt pro Gruppe mit einer Zeile pro Person: Link zum Profil,
    Essensgewohnheiten, Essensbesonderheiten, Allergien, Lebensmittelallergien,
    Details zur Ernährung, Alter und Geschlecht.

Platzhalter-Antworten wie "keine", "nein" oder "-" gelten als leer. Das Alter
wird zum Stichtag --age-date berechnet (Default: Beginn des Jamboree).

Run with:
  WSJRDP_SCRIPTS_CONFIG=config-prod.yml uv run statistic_tools/diet_by_group.py
"""

from __future__ import annotations

import argparse
import datetime
import re
import sys

import pandas as pd
import wsjrdp2027


BASE_URL = "https://anmeldung.worldscoutjamboree.de"
DEFAULT_AGE_DATE = datetime.date(2027, 7, 30)

# As in hitobito_wsjrdp_2027/config/settings.yml (diets)
DIETS = {
    "omnivorous": "Allesesser",
    "vegetarian": "Vegetarisch",
    "vegan": "Vegan",
    "kosher": "Koscher",
    "halal": "Halal",
    "hinduism_no_beef": "Hinduismus - kein Rindfleisch",
    "other": "Andere",
}
NO_DIET = "Essensgewohnheit ohne Angabe"

# As in Wsjrdp2027::Person::JamboreeData::ALLERGIES and the de locale
ALLERGIES = {
    "milk": "Milch",
    "casein": "Kasein",
    "egg": "Ei",
    "peanut": "Erdnuss",
    "tree_nuts": "Schalenfrüchte",
    "gluten": "Gluten",
    "soy": "Soja",
    "lupin": "Lupine",
    "mustard": "Senf",
    "crustaceans": "Krebstiere",
    "sesame": "Sesam",
    "molluscs": "Weichtiere",
    "sulfite": "Sulfit",
    "fruit": "Obst",
    "allium": "Lauch / Alliaceae",
    "fish": "Fisch",
    "seafood": "Meeresfrüchte",
}
SEVERITIES = {"mild": "mild", "medium": "mittel", "severe": "schwer"}
SEVERE_COLUMN = "Personen mit schwerer Lebensmittelallergie"

GENDERS = {"m": "männlich", "w": "weiblich", "d": "divers"}

_PLACEHOLDER_RE = re.compile(
    r"[\s\-/.\\]*|keine?( bekannt)?|nicht bekannt|nein|n\.?\s?/?\s?a\.?"
    r"|k\.?\s?a\.?|none|no|nichts",
    re.IGNORECASE,
)

TEXT_COLUMNS = {
    "medical_eating_disorders": "Essensbesonderheiten",
    "medical_allergies": "Allergien",
    "dietary_details": "Details zur Ernährung",
}


def _parse_date(value: str) -> datetime.date:
    for fmt in ("%Y-%m-%d", "%d.%m.%Y"):
        try:
            return datetime.datetime.strptime(value, fmt).date()
        except ValueError:
            pass
    raise argparse.ArgumentTypeError(
        f"Ungültiges Datum {value!r} (erwartet YYYY-MM-DD oder DD.MM.YYYY)"
    )


def create_argument_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--age-date",
        type=_parse_date,
        default=DEFAULT_AGE_DATE,
        help=f"Stichtag für das Alter (Default: {DEFAULT_AGE_DATE:%d.%m.%Y})",
    )
    return p


def load_dataframe(conn) -> pd.DataFrame:
    query = """SELECT
      p.primary_group_id,
      g.name AS group_name,
      p.id,
      p.diet,
      p.medical_eating_disorders,
      p.medical_allergies,
      p.jamboree_data->>'dietary_details' AS dietary_details,
      p.jamboree_data,
      p.birthday,
      p.gender
    FROM people p
    LEFT JOIN groups g ON g.id = p.primary_group_id
    WHERE p.status = 'confirmed'
    ORDER BY p.primary_group_id, p.id"""
    with conn.cursor() as cur:
        cur.execute(query)
        rows = cur.fetchall()
        columns = [d.name for d in cur.description]
    return pd.DataFrame(rows, columns=columns)


def _clean_text(val) -> str:
    text = (val or "").strip()
    return "" if _PLACEHOLDER_RE.fullmatch(text) else text


def _allergies(jamboree_data) -> dict[str, str]:
    """Map allergy key -> severity ("" if not given) for every allergy set."""
    data = jamboree_data or {}
    return {
        key: data.get(f"allergy_{key}_severity") or ""
        for key in ALLERGIES
        if data.get(f"allergy_{key}") is True
    }


def _allergies_label(allergies: dict[str, str]) -> str:
    return ", ".join(
        f"{ALLERGIES[key]} ({SEVERITIES.get(sev, 'Stärke ohne Angabe')})"
        for key, sev in allergies.items()
    )


def _age(birthday, ref: datetime.date):
    if birthday is None or pd.isna(birthday):
        return None
    return (
        ref.year
        - birthday.year
        - ((ref.month, ref.day) < (birthday.month, birthday.day))
    )


def prepare(df: pd.DataFrame, age_date: datetime.date) -> pd.DataFrame:
    df = df.copy()
    df["diet_label"] = df["diet"].map(lambda v: DIETS.get(v, v) if v else NO_DIET)
    for col in TEXT_COLUMNS:
        df[col] = df[col].map(_clean_text)
    df["allergies"] = df["jamboree_data"].map(_allergies)
    df["age"] = df["birthday"].map(lambda b: _age(b, age_date)).astype("Int64")
    return df


def build_summary(df: pd.DataFrame) -> pd.DataFrame:
    group_key = ["primary_group_id", "group_name"]
    by_group = [df[k] for k in group_key]

    summary = df.groupby(group_key).size().rename("Gesamt").to_frame()
    diet_columns = list(DIETS.values()) + [NO_DIET]
    summary = summary.join(
        pd.crosstab(by_group, df["diet_label"]).reindex(
            columns=diet_columns, fill_value=0
        )
    )
    for col, label in TEXT_COLUMNS.items():
        summary[f"mit {label}"] = (df[col] != "").groupby(by_group).sum()
    for key, label in ALLERGIES.items():
        summary[label] = (
            df["allergies"].map(lambda a, k=key: k in a).groupby(by_group).sum()
        )
    summary[SEVERE_COLUMN] = (
        df["allergies"].map(lambda a: "severe" in a.values()).groupby(by_group).sum()
    )
    summary = summary.fillna(0).astype(int)

    # Drop diets and allergies nobody has to keep the summary narrow.
    optional = diet_columns + list(ALLERGIES.values())
    summary = summary.drop(columns=[c for c in optional if summary[c].sum() == 0])

    summary = summary.reset_index().rename(
        columns={"primary_group_id": "Gruppen-ID", "group_name": "Gruppe"}
    )
    total = summary.drop(columns=["Gruppen-ID", "Gruppe"]).sum()
    total_row = {"Gruppen-ID": "", "Gruppe": "Summe", **total.to_dict()}
    return pd.concat([summary, pd.DataFrame([total_row])], ignore_index=True)


def build_details(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "Gruppen-ID": df["primary_group_id"],
            "Gruppe": df["group_name"],
            "Link": [
                f"{BASE_URL}/groups/{gid}/people/{pid}"
                for gid, pid in zip(df["primary_group_id"], df["id"])
            ],
            "Essensgewohnheiten": df["diet_label"],
            "Essensbesonderheiten": df["medical_eating_disorders"],
            "Allergien": df["medical_allergies"],
            "Lebensmittelallergien": df["allergies"].map(_allergies_label),
            "Details zur Ernährung": df["dietary_details"],
            "Alter": df["age"],
            "Geschlecht": df["gender"].map(lambda v: GENDERS.get(v, v or "")),
        }
    )


def _sheet_name(group_id, group_name, used: set[str]) -> str:
    """Excel sheet names: max. 31 chars, no []:*?/\\, unique."""
    name = str(group_name or f"Gruppe {group_id}")
    for ch in "[]:*?/\\":
        name = name.replace(ch, "-")
    name = name.strip("'")[:31] or f"Gruppe {group_id}"
    if name.lower() in used:
        suffix = f" ({group_id})"
        name = name[: 31 - len(suffix)] + suffix
    used.add(name.lower())
    return name


def write_xlsx(
    summary: pd.DataFrame, details: pd.DataFrame, age_date: datetime.date, path
) -> None:
    sheet = "Zusammenfassung"
    with pd.ExcelWriter(path, engine="xlsxwriter") as writer:
        workbook = writer.book
        bold = workbook.add_format({"bold": True})
        title = workbook.add_format({"bold": True, "font_size": 14})
        header = workbook.add_format(
            {"bold": True, "text_wrap": True, "valign": "top", "bottom": 1}
        )
        wrap = workbook.add_format({"text_wrap": True, "valign": "top"})

        summary_start = 1
        summary.to_excel(writer, sheet_name=sheet, startrow=summary_start, index=False)
        ws = writer.sheets[sheet]
        ws.write(
            0,
            0,
            "Essgewohnheiten / Unverträglichkeiten pro Unit/Gruppe"
            " (status = confirmed)",
            title,
        )
        for col, name in enumerate(summary.columns):
            ws.write(summary_start, col, name, header)
        ws.set_row(summary_start, 60)
        total_row = summary_start + len(summary)
        ws.set_row(total_row, None, bold)

        ws.freeze_panes(summary_start + 1, 2)
        ws.autofit()
        ws.set_column(0, 0, 11)
        ws.set_column(2, len(summary.columns) - 1, 12)

        wide_columns = {
            "Essensbesonderheiten",
            "Allergien",
            "Lebensmittelallergien",
            "Details zur Ernährung",
        }
        used = {sheet.lower()}
        for (group_id, group_name), group_df in details.groupby(
            ["Gruppen-ID", "Gruppe"], sort=True, dropna=False
        ):
            group_sheet = _sheet_name(group_id, group_name, used)
            group_df.to_excel(writer, sheet_name=group_sheet, index=False)
            gws = writer.sheets[group_sheet]
            for col, name in enumerate(group_df.columns):
                gws.write(0, col, name, header)
            gws.freeze_panes(1, 0)
            gws.autofilter(0, 0, len(group_df), len(group_df.columns) - 1)
            gws.autofit()
            for col, name in enumerate(group_df.columns):
                if name in wide_columns:
                    gws.set_column(col, col, 40, wrap)
            gws.write_comment(
                0, group_df.columns.get_loc("Alter"), f"Alter am {age_date:%d.%m.%Y}"
            )


def main(argv=None) -> int:
    ctx = wsjrdp2027.WsjRdpContext(
        argv=argv,
        argument_parser=create_argument_parser(),
        __file__=__file__,
    )
    args = ctx.parsed_args
    out_base = ctx.make_out_path("diet_by_group_{{ filename_suffix }}")
    ctx.configure_log_file(out_base.with_suffix(".log"))

    with ctx:
        ro_conn = ctx.hitobito_psycopg_connection(read_only=True)
        df = load_dataframe(ro_conn)
        ctx.logger.info("%d people with status=confirmed", len(df))
        if df.empty:
            return 0

        df = prepare(df, args.age_date)
        summary = build_summary(df)
        details = build_details(df)
        with pd.option_context("display.width", 250, "display.max_columns", None):
            print(summary.to_string(index=False))

        xlsx_path = out_base.with_suffix(".xlsx")
        write_xlsx(summary, details, args.age_date, xlsx_path)
        ctx.register_output_file("Excel", xlsx_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
