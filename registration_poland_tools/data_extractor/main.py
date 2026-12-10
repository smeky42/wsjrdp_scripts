#!/usr/bin/env -S uv run
# install uv run playwright install chromium to set up the environment
# then run this script with: uv run wsjrdp_scripts/registration_poland_tools/data_extractor/main.py
import json
import os
import time
from pathlib import Path

import yaml
from playwright.sync_api import Playwright, sync_playwright


# Like the wsjrdp2027 context: honor WSJRDP_SCRIPTS_CONFIG when set, else
# default to the production config.
CONFIG_FILE = os.environ.get("WSJRDP_SCRIPTS_CONFIG", "config-prod.yml")

with open(CONFIG_FILE, "r") as yamlfile:
    config = yaml.load(yamlfile, Loader=yaml.FullLoader)

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"

AUTH_FILE = DATA_DIR / "auth.json"
EXPORT_FILE = DATA_DIR / "export.json"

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

    with EXPORT_FILE.open("w", encoding="utf-8") as file:
        json.dump(array, file, indent=4, ensure_ascii=False)

def __get_all(api_request_context):
    response = api_request_context.post(
        f"{BASE_URL}/Registration/Team/GetAll",
        headers={
            **HEADERS,
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8"
        },
        form={
            "sort": "",
            "page": "1",
            "pageSize": "25",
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
    return result.get("Data", [])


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

        context.storage_state(path="registration_poland_tools/data_extractor/data/auth.json")
    finally:
        context.close()
        browser.close()

with sync_playwright() as playwright:
    __run(playwright)