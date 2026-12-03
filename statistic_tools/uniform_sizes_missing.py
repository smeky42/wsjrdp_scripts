#!/usr/bin/env -S uv run
"""Vergleicht die Datenbank mit der zuletzt erzeugten Excel-Datei von
uniform_sizes_by_group.py und listet alle Personen (status = 'confirmed', die
nicht auf die Kluft verzichtet haben), die in der Excel-Datei ohne Kluftgröße
stehen oder dort ganz fehlen.

Die Spalte "Kluftgröße (aktuell)" zeigt die Kluftgröße laut Datenbank. Ist sie
leer, fehlt die Angabe noch immer; ist sie gefüllt, wurde die Größe erst nach
dem Erzeugen der Excel-Datei angegeben (bzw. die Person ist neu dazugekommen).

Ohne --xlsx wird die neueste Datei uniform_sizes_by_group_*.xlsx im
Ausgabeverzeichnis von uniform_sizes_by_group.py verwendet.

Run with:
  WSJRDP_SCRIPTS_CONFIG=config-prod.yml uv run statistic_tools/uniform_sizes_missing.py
"""

from __future__ import annotations

import argparse
import pathlib
import sys

import pandas as pd
import wsjrdp2027


BASE_URL = "https://anmeldung.worldscoutjamboree.de"
SUMMARY_SHEET = "Zusammenfassung"
HEADGEAR = {"cappy": "Cappy", "beanie": "Beanie"}
NOT_IN_XLSX = "nicht in Excel"
NO_SIZE_IN_XLSX = "in Excel ohne Kluftgröße"


def create_argument_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--xlsx",
        type=pathlib.Path,
        help="Excel-Datei von uniform_sizes_by_group.py (Default: die neueste)",
    )
    return p


def find_latest_xlsx(ctx: wsjrdp2027.WsjRdpContext) -> pathlib.Path:
    # Same output directory as uniform_sizes_by_group.py (see WsjRdpContext).
    xlsx_dir = pathlib.Path(
        ctx.render_template(
            "data/uniform_sizes_by_group{{ kind | omit_unless_prod | upper | to_ext }}"
        )
    ).resolve()
    # The file names end with a sortable timestamp (YYYYMMDD-HHMMSS).
    candidates = sorted(xlsx_dir.glob("uniform_sizes_by_group_*.xlsx"))
    if not candidates:
        raise FileNotFoundError(
            f"Keine uniform_sizes_by_group_*.xlsx in {xlsx_dir} gefunden"
        )
    return candidates[-1]


def load_xlsx(path: pathlib.Path) -> pd.DataFrame:
    sheets = pd.read_excel(path, sheet_name=None, dtype={"Kluftgröße": str})
    frames = [df for name, df in sheets.items() if name != SUMMARY_SHEET]
    if not frames:
        return pd.DataFrame(columns=["id", "Kluftgröße"])
    df = pd.concat(frames, ignore_index=True)
    df = df[["id", "Kluftgröße"]].dropna(subset=["id"])
    df["id"] = df["id"].astype(int)
    df["Kluftgröße"] = df["Kluftgröße"].fillna("").str.strip()
    return df.drop_duplicates(subset=["id"]).set_index("id")


def load_dataframe(conn) -> pd.DataFrame:
    query = """SELECT
      p.primary_group_id,
      g.name AS group_name,
      p.id,
      CONCAT_WS(' ', p.first_name, p.last_name) AS name,
      p.uniform_size,
      p.uniform_long_sleeve,
      p.uniform_order,
      p.headgear
    FROM people p
    LEFT JOIN groups g ON g.id = p.primary_group_id
    WHERE p.status = 'confirmed'
    ORDER BY p.primary_group_id, p.last_name, p.first_name, p.id"""
    with conn.cursor() as cur:
        cur.execute(query)
        rows = cur.fetchall()
        columns = [d.name for d in cur.description]
    return pd.DataFrame(rows, columns=columns)


def _sleeve_label(val) -> str:
    # Without an answer the form preselects long sleeves, so treat it as "lang".
    return "kurz" if val is False else "lang"


def build_missing(df: pd.DataFrame, xlsx: pd.DataFrame) -> pd.DataFrame:
    df = df[df["uniform_order"].map(lambda v: v is not False)]
    in_xlsx = df["id"].isin(xlsx.index)
    xlsx_size = df["id"].map(xlsx["Kluftgröße"]).fillna("")
    missing = ~in_xlsx | (xlsx_size == "")
    df = df[missing]
    return pd.DataFrame(
        {
            "Gruppen-ID": df["primary_group_id"],
            "Gruppe": df["group_name"],
            "id": df["id"],
            "Name": df["name"],
            "Grund": in_xlsx[missing].map({True: NO_SIZE_IN_XLSX, False: NOT_IN_XLSX}),
            "Kluftgröße (aktuell)": df["uniform_size"].fillna(""),
            "Ärmellänge": df["uniform_long_sleeve"].map(_sleeve_label),
            "Kopfbedeckung": df["headgear"].map(lambda v: HEADGEAR.get(v, v or "")),
            "Link": [
                f"{BASE_URL}/groups/{gid}/people/{pid}"
                for gid, pid in zip(df["primary_group_id"], df["id"])
            ],
        }
    )


def write_xlsx(missing: pd.DataFrame, xlsx_path: pathlib.Path, path) -> None:
    sheet = "Fehlende Kluftgröße"
    with pd.ExcelWriter(path, engine="xlsxwriter") as writer:
        workbook = writer.book
        title = workbook.add_format({"bold": True, "font_size": 14})
        header = workbook.add_format(
            {"bold": True, "text_wrap": True, "valign": "top", "bottom": 1}
        )
        start = 2
        missing.to_excel(writer, sheet_name=sheet, startrow=start, index=False)
        ws = writer.sheets[sheet]
        ws.write(0, 0, "Personen ohne Kluftgröße in der Excel-Datei", title)
        ws.write(1, 0, f"Verglichen mit: {xlsx_path.name}")
        for col, name in enumerate(missing.columns):
            ws.write(start, col, name, header)
        ws.freeze_panes(start + 1, 0)
        ws.autofilter(start, 0, start + len(missing), len(missing.columns) - 1)
        ws.autofit()


def main(argv=None) -> int:
    ctx = wsjrdp2027.WsjRdpContext(
        argv=argv,
        argument_parser=create_argument_parser(),
        __file__=__file__,
    )
    args = ctx.parsed_args
    out_base = ctx.make_out_path("uniform_sizes_missing_{{ filename_suffix }}")
    ctx.configure_log_file(out_base.with_suffix(".log"))

    with ctx:
        xlsx_path = (args.xlsx or find_latest_xlsx(ctx)).resolve()
        ctx.logger.info("Comparing with %s", xlsx_path)
        xlsx = load_xlsx(xlsx_path)
        ctx.logger.info("%d people in xlsx", len(xlsx))

        ro_conn = ctx.hitobito_psycopg_connection(read_only=True)
        df = load_dataframe(ro_conn)
        ctx.logger.info("%d people with status=confirmed", len(df))

        missing = build_missing(df, xlsx)
        ctx.logger.info(
            "%d people without uniform size in xlsx (%d %s, %d %s), "
            "%d of them still without uniform size in the database",
            len(missing),
            (missing["Grund"] == NOT_IN_XLSX).sum(),
            NOT_IN_XLSX,
            (missing["Grund"] == NO_SIZE_IN_XLSX).sum(),
            NO_SIZE_IN_XLSX,
            (missing["Kluftgröße (aktuell)"] == "").sum(),
        )
        with pd.option_context("display.width", 250, "display.max_columns", None):
            print(missing.drop(columns=["Link"]).to_string(index=False))

        out_xlsx = out_base.with_suffix(".xlsx")
        write_xlsx(missing, xlsx_path, out_xlsx)
        ctx.register_output_file("Excel", out_xlsx)
    return 0


if __name__ == "__main__":
    sys.exit(main())
