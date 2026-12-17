#!/usr/bin/env -S uv run
# install uv run playwright install chromium to set up the environment
# then run this script with: uv run wsjrdp_scripts/registration_poland_tools/data_extractor/main.py
import datetime
import json
import logging
import os
import time
from pathlib import Path

import wsjrdp2027
import yaml
from playwright.sync_api import Playwright, sync_playwright

_LOGGER = logging.getLogger(__name__)

REGISTRATION_NUMBER_COLUMN = "wsj_registration_number"


# Like the wsjrdp2027 context: honor WSJRDP_SCRIPTS_CONFIG when set, else
# default to the dev config.
CONFIG_FILE = os.environ.get("WSJRDP_SCRIPTS_CONFIG", "config-dev.yml")

with open(CONFIG_FILE, "r") as yamlfile:
    config = yaml.load(yamlfile, Loader=yaml.FullLoader)

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"

AUTH_FILE = DATA_DIR / "auth.json"

BASE_URL = f"https://{config["polen_url"]}"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:155.0) "
        "Gecko/20100101 Firefox/155.0"
    ),
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "X-Requested-With": "XMLHttpRequest",
    "Origin": BASE_URL,
}


def __delete(api_request_context, id):
    response = api_request_context.post(
        f"{BASE_URL}/Registration/Team/Cancellation/{id}",
        headers=HEADERS,
    )
    return response

def __export_to_json(array):
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    # Keep a timestamped copy of every export on disk (like the other scripts).
    timestamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    export_file = DATA_DIR / f"export-{timestamp}.json"
    with export_file.open("w", encoding="utf-8") as file:
        json.dump(array, file, indent=4, ensure_ascii=False)
    _LOGGER.info("Exported %d records to %s", len(array), export_file)


def __has_registration_number_column(conn) -> bool:
    query = """
SELECT 1
FROM information_schema.columns
WHERE table_name = 'people'
  AND column_name = %(column)s
""".strip()
    with conn.cursor() as cur:
        cur.execute(query, {"column": REGISTRATION_NUMBER_COLUMN})
        return cur.fetchone() is not None


def __update_hitobito(data) -> None:
    """Update Hitobito people by email address based on the exported data.

    - ``people.wsj_registration_number`` is only filled if it is not set yet
    - ``people.jamboree_data.registration_data`` is updated for every person
      with a matching email address: it contains ``initial_upload`` (set once),
      ``last_updated`` (updated on every run) and all fields from the export.
    """
    records = [rec for rec in data if str(rec.get("Email") or "").strip()]
    if not records:
        _LOGGER.warning("No records with email address - skipping Hitobito update")
        return

    ctx = wsjrdp2027.WsjRdpContext(CONFIG_FILE, out_dir=DATA_DIR)
    today = ctx.today.isoformat()

    with ctx.hitobito_psycopg_connection(read_only=False) as conn:
        has_number_column = __has_registration_number_column(conn)
        if not has_number_column:
            _LOGGER.warning(
                "people.%s column does not exist - not updating registration numbers",
                REGISTRATION_NUMBER_COLUMN,
            )

        emails = [str(rec["Email"]).strip().lower() for rec in records]
        with conn.cursor() as cur:
            cur.execute(
                "SELECT lower(email) FROM people WHERE lower(email) = ANY(%(emails)s::text[])",
                {"emails": emails},
            )
            found = {row[0] for row in cur.fetchall()}

        missing = sorted(set(emails) - found)
        if missing:
            _LOGGER.warning(
                "%d of %d email addresses not found in Hitobito: %s",
                len(missing),
                len(emails),
                ", ".join(missing),
            )

        set_clauses = []
        if has_number_column:
            set_clauses.append(
                f"{REGISTRATION_NUMBER_COLUMN} = COALESCE("
                f"NULLIF(btrim({REGISTRATION_NUMBER_COLUMN}::text), '')::int, "
                f"%(registration_number)s::int)"
            )
        set_clauses.append(
            """
  jamboree_data = COALESCE(jamboree_data, '{}'::jsonb) || jsonb_build_object(
    'registration_data',
    %(payload)s::jsonb || jsonb_build_object(
      'initial_upload',
      COALESCE(
        COALESCE(jamboree_data, '{}'::jsonb) #> '{registration_data,initial_upload}',
        to_jsonb(%(today)s::text)
      )
    )
  )"""
        )
        query = (
            "UPDATE people\nSET "
            + ",\n".join(set_clauses)
            + "\nWHERE lower(email) = lower(%(email)s)"
        )

        values = [
            {
                "email": str(rec["Email"]).strip(),
                "today": today,
                "payload": json.dumps(
                    {**rec, "last_updated": today}, ensure_ascii=False
                ),
                "registration_number": rec.get("RegistrationNumber"),
            }
            for rec in records
        ]

        if ctx.dry_run:
            _LOGGER.info(
                "Dry run: would update %d people in Hitobito - skipping write",
                len(values),
            )
            return

        _LOGGER.info("query: %s", query)
        _LOGGER.info("%d rows to be updated", len(values))

        ctx.require_approval_to_run_in_prod(
            "Update people (wsj_registration_number, jamboree_data.registration_data)"
        )

        with conn.cursor() as cur:
            cur.executemany(query, values)

        conn.commit()
        _LOGGER.info("Updated %d people in Hitobito", len(values))

def __get_all(api_request_context):
    page_size = 25
    page = 1
    records = []
    seen_ids = set()
    total = None

    while True:
        response = api_request_context.post(
            f"{BASE_URL}/Registration/Team/GetAll",
            headers={
                **HEADERS,
                "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8"
            },
            form={
                "sort": "",
                "page": str(page),
                "pageSize": str(page_size),
                "group": "",
                "filter": "",
                "idNumber": "",
                "roleId": "",
                "maskedRegistrationStatusId": "",
                "familyName": "",
                "organisationName": "",
                "photoStatus": "",
                "passCollectedStatus": "",
                "passStatusId": "",
                "showonlyavailableforCollectType": "False",
                "lastRegistrationRoleIdentifier": "",
            },
        )

        result = response.json()
        data = result.get("Data") or []
        if total is None:
            total = result.get("Total")

        if not data:
            break

        for record in data:
            reg_id = record.get("RegistrationId")
            if reg_id is not None:
                if reg_id in seen_ids:
                    continue
                seen_ids.add(reg_id)
            records.append(record)

        if total is not None and len(records) >= total:
            break

        page += 1

    _LOGGER.info(
        "Fetched %d records across %d page(s) (Total=%s)",
        len(records),
        page,
        total,
    )
    return records


def __login(page):
    page.locator("#registration_login_username_textbox").fill(config["polen_user"])
    page.locator("#registration_login_password_textbox").fill(config["polen_pw"])

    checkbox = page.get_by_role("checkbox", name="Privacy Terms")
    checkbox.wait_for(state="visible", timeout=5000)
    box = checkbox.bounding_box()

    time.sleep(2)

    page.mouse.click(box["x"] + box["width"] / 2, box["y"] + box["height"] / 2)
    # page.get_by_role("checkbox", name="Privacy Terms").check()
    page.get_by_role("button", name="Login").click(force=True)


def __run(playwright: Playwright) -> None:
    browser = playwright.chromium.launch(headless=False)

    context_options = {}

    if AUTH_FILE.exists():
        context_options["storage_state"] = str(AUTH_FILE)

    context = browser.new_context(**context_options)
    
    try:
        page = context.new_page()
        page.goto(f"https://{config["polen_url"]}/Registration/Account")

        accept_all = page.get_by_role("link", name="Accept All")
    
        if accept_all.is_visible():
            accept_all.click()

        __login(page)

        time.sleep(5)
        data = __get_all(context.request)
    
        time.sleep(5)
        __export_to_json(data)
        time.sleep(15)
        __update_hitobito(data)

        context.storage_state(path="registration_poland_tools/data_extractor/data/auth.json")
    finally:
        context.close()
        browser.close()

if __name__ == "__main__":
    with sync_playwright() as playwright:
        __run(playwright)