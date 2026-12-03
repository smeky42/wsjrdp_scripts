#!/usr/bin/env -S uv run
"""Excel-Liste aller Personen (status = 'confirmed'), die zwischen zwei Daten
Geburtstag haben (Default: das KoLa, 23.05.2027 - 31.05.2027).

Berücksichtigt werden nur die gewählten Rollen (Default: YP, IST, UL, CMT;
außerdem gibt es noch BMT). Spalten: Datum des Geburtstags im Zeitraum, Alter
an diesem Tag, Name, Rolle, Unit/Gruppe, Geburtsdatum und Link zum Profil,
sortiert nach dem Geburtstag im Zeitraum.

Run with:
  WSJRDP_SCRIPTS_CONFIG=config-prod.yml uv run statistic_tools/birthdays_between.py
  ... --start 2027-07-29 --end 2027-08-09
"""

from __future__ import annotations

import argparse
import datetime
import sys

import pandas as pd
import wsjrdp2027


BASE_URL = "https://anmeldung.worldscoutjamboree.de"
ROLES = ["YP", "IST", "UL", "CMT", "BMT"]
DEFAULT_ROLES = ["YP", "IST", "UL", "CMT"]
DEFAULT_START = datetime.date(2027, 5, 23)
DEFAULT_END = datetime.date(2027, 5, 31)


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
        "--start",
        type=_parse_date,
        default=DEFAULT_START,
        help=f"Erster Tag (inklusive, Default: {DEFAULT_START:%d.%m.%Y})",
    )
    p.add_argument(
        "--end",
        type=_parse_date,
        default=DEFAULT_END,
        help=f"Letzter Tag (inklusive, Default: {DEFAULT_END:%d.%m.%Y})",
    )
    p.add_argument(
        "--roles",
        nargs="+",
        choices=ROLES,
        default=DEFAULT_ROLES,
        help=f"Rollen (Default: {' '.join(DEFAULT_ROLES)})",
    )
    return p


def _role_sql() -> str:
    bmt_groups = ", ".join(str(g) for g in wsjrdp2027.Group.BMT_GROUPS)
    return f"""CASE
      WHEN p.payment_role LIKE '%::Group::Root::Member' THEN 'CMT'
      WHEN p.payment_role LIKE '%::Group::Unit::Leader' THEN 'UL'
      WHEN p.payment_role LIKE '%::Group::Unit::Member' THEN 'YP'
      WHEN p.payment_role LIKE '%::Group::Ist::Member'
           AND p.primary_group_id IN ({bmt_groups}) THEN 'BMT'
      WHEN p.payment_role LIKE '%::Group::Ist::Member' THEN 'IST'
      ELSE '?'
    END"""


def load_dataframe(conn) -> pd.DataFrame:
    query = f"""SELECT
      {_role_sql()} AS role,
      p.primary_group_id,
      g.name AS group_name,
      p.id,
      CONCAT_WS(' ', p.first_name, p.last_name) AS name,
      p.birthday
    FROM people p
    LEFT JOIN groups g ON g.id = p.primary_group_id
    WHERE p.status = 'confirmed' AND p.birthday IS NOT NULL"""
    with conn.cursor() as cur:
        cur.execute(query)
        rows = cur.fetchall()
        columns = [d.name for d in cur.description]
    return pd.DataFrame(rows, columns=columns)


def _birthday_in(
    birthday: datetime.date, start: datetime.date, end: datetime.date
) -> datetime.date | None:
    """Return the birthday anniversary within [start, end] or None."""
    for year in range(start.year, end.year + 1):
        try:
            day = birthday.replace(year=year)
        except ValueError:
            # Born on Feb 29: celebrate on Feb 28 in non-leap years.
            day = datetime.date(year, 2, 28)
        if start <= day <= end:
            return day
    return None


def build_list(
    df: pd.DataFrame, start: datetime.date, end: datetime.date, roles: list[str]
) -> pd.DataFrame:
    df = df[df["role"].isin(roles)].copy()
    df["day"] = df["birthday"].map(lambda b: _birthday_in(b, start, end))
    df = df[df["day"].notna()]
    df = df.sort_values(["day", "primary_group_id", "name"])
    return pd.DataFrame(
        {
            "Geburtstag": pd.to_datetime(df["day"]),
            "Alter": [d.year - b.year for d, b in zip(df["day"], df["birthday"])],
            "Name": df["name"],
            "Rolle": df["role"],
            "Unit/Gruppe": df["group_name"].fillna(""),
            "Geburtsdatum": pd.to_datetime(df["birthday"]),
            "Link": [
                f"{BASE_URL}/groups/{gid}/people/{pid}"
                for gid, pid in zip(df["primary_group_id"], df["id"])
            ],
        }
    )


def write_xlsx(
    birthdays: pd.DataFrame,
    start: datetime.date,
    end: datetime.date,
    roles: list[str],
    path,
) -> None:
    sheet = "Geburtstage"
    with pd.ExcelWriter(
        path,
        engine="xlsxwriter",
        date_format="dd.mm.yyyy",
        datetime_format="dd.mm.yyyy",
    ) as writer:
        workbook = writer.book
        title = workbook.add_format({"bold": True, "font_size": 14})
        header = workbook.add_format(
            {"bold": True, "text_wrap": True, "valign": "top", "bottom": 1}
        )

        start_row = 2
        birthdays.to_excel(writer, sheet_name=sheet, startrow=start_row, index=False)
        ws = writer.sheets[sheet]
        ws.write(
            0,
            0,
            f"Geburtstage {start:%d.%m.%Y} - {end:%d.%m.%Y} (status = confirmed)",
            title,
        )
        ws.write(1, 0, f"Rollen: {', '.join(roles)}; Anzahl: {len(birthdays)}")
        for col, name in enumerate(birthdays.columns):
            ws.write(start_row, col, name, header)
        ws.freeze_panes(start_row + 1, 0)
        ws.autofilter(
            start_row, 0, start_row + len(birthdays), len(birthdays.columns) - 1
        )
        ws.autofit()
        for col in ("Geburtstag", "Geburtsdatum"):
            idx = birthdays.columns.get_loc(col)
            ws.set_column(idx, idx, 12)


def main(argv=None) -> int:
    ctx = wsjrdp2027.WsjRdpContext(
        argv=argv,
        argument_parser=create_argument_parser(),
        __file__=__file__,
    )
    args = ctx.parsed_args
    if args.end < args.start:
        ctx.logger.error("--end (%s) liegt vor --start (%s)", args.end, args.start)
        return 1
    out_base = ctx.make_out_path(
        f"birthdays_{args.start:%Y%m%d}-{args.end:%Y%m%d}_{{{{ filename_suffix }}}}"
    )
    ctx.configure_log_file(out_base.with_suffix(".log"))

    with ctx:
        ro_conn = ctx.hitobito_psycopg_connection(read_only=True)
        df = load_dataframe(ro_conn)
        ctx.logger.info("%d people with status=confirmed and birthday", len(df))

        birthdays = build_list(df, args.start, args.end, args.roles)
        ctx.logger.info(
            "%d birthdays between %s and %s (roles: %s)",
            len(birthdays),
            args.start,
            args.end,
            ", ".join(args.roles),
        )
        with pd.option_context("display.width", 250, "display.max_columns", None):
            print(birthdays.drop(columns=["Link"]).to_string(index=False))

        xlsx_path = out_base.with_suffix(".xlsx")
        write_xlsx(birthdays, args.start, args.end, args.roles, xlsx_path)
        ctx.register_output_file("Excel", xlsx_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
