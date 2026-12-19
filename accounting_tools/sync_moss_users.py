#!/usr/bin/env -S uv run
"""Sync Moss exports into Hitobito through the app's Synchronisation.

Uploads one or more Moss CSV exports (e.g. ``users.csv``, German or English
header) to Hitobito. The app reads them, keeps the known ones with the run and
shows the plan; this script logs it, asks for approval and then lets the app
write exactly that plan. The script itself writes nothing to the database.

    ./accounting_tools/sync_moss_users.py users.csv
    ./accounting_tools/sync_moss_users.py --lookup-account wsjrdp_read users.csv
    ./accounting_tools/sync_moss_users.py --dry-run users.csv

* ``--lookup-account`` lets the app look up users it does not know yet in the
  Moss API, read only, so it can create them. Without it they are only named.
* ``--dry-run`` starts a run that can never be applied. It stays in Hitobito
  (Finanzen > Synchronisation > Moss CSV) for a look at the preview.
* A run that is not approved is deleted again.

The API key is the one of purpose ``finance_import`` (scope ``finance:write``,
an acting person on the finance write tier).
"""

from __future__ import annotations

import logging
import pathlib
import sys
import typing as _typing

import wsjrdp2027
from wsjrdp2027._internal.hitobito_client import HitobitoApiError


if _typing.TYPE_CHECKING:
    from wsjrdp2027._internal.hitobito_client import HitobitoClient

_SELF_NAME = pathlib.Path(__file__).stem
_LOGGER = logging.getLogger(__name__)
_API_PURPOSE = "finance_import"


def create_argument_parser():
    import argparse

    p = argparse.ArgumentParser(description="Sync Moss CSV exports into Hitobito.")
    p.add_argument("csv_files", nargs="+", help="Moss CSV export(s).")
    p.add_argument(
        "--lookup-account",
        default=None,
        help="Moss API account the app may read new users with.",
    )
    return p


def log_run(run: dict, run_url: str) -> None:
    _LOGGER.info(
        "Run %s: %s, %s  %s", run["id"], run["status"], run["lifecycle"], run_url
    )
    for file in run.get("discarded_files") or []:
        _LOGGER.warning(
            "Discarded %s (%s bytes): %s",
            file["filename"],
            file["size"],
            file["reason"],
        )
    for part in run["parts"]:
        counts = ", ".join(
            f"{n} {action}" for action, n in sorted(part["counts"].items())
        )
        _LOGGER.info(
            "  %s: %s, %s", part["key"], part["status"], counts or "no changes"
        )
        if part.get("error"):
            _LOGGER.error("    %s", part["error"])
        for notice in part["notices"]:
            log = _LOGGER.warning if notice["level"] == "warning" else _LOGGER.info
            log("    [%s] %s", notice["level"], notice["message"])
    if run.get("error"):
        _LOGGER.error("  %s", run["error"])


def approval_prompt(run: dict) -> str:
    changes = sum(sum(part["counts"].values()) for part in run["parts"])
    prompt = f"Write {changes} change(s) of run {run['id']} to Hitobito"
    if run["warnings_to_confirm"]:
        prompt += ", with the warnings above read"
    return prompt + "?"


def sync(
    ctx: wsjrdp2027.WsjRdpContext,
    client: HitobitoClient,
    paths: list[pathlib.Path],
    *,
    lookup_account: str | None,
) -> int:
    files = [(path.name, path.read_bytes()) for path in paths]
    run = client.start_moss_csv_sync(
        files, sync_dry_run=ctx.dry_run, account_key=lookup_account
    )
    assert run is not None  # a sync dry run is sent in a dry run too
    run_url = f"{ctx.config.hitobito_url.rstrip('/')}/fin/sync/runs/{run['id']}"
    log_run(run, run_url)

    if ctx.dry_run:
        _LOGGER.warning("DRY RUN - run %s stays as a preview.", run["id"])
        return 0
    if run["status"] == "unchanged":
        _LOGGER.info("Nothing to write.")
        return 0
    if not run["can_be_applied"]:
        _LOGGER.error("Run %s cannot be applied; it stays for a look.", run["id"])
        return 1
    applied = None
    try:
        prompt = approval_prompt(run)
        if ctx.is_production:
            ctx.require_approval_to_run_in_prod(prompt=prompt)
        elif not ctx.console_confirm(prompt):
            _LOGGER.info("Not approved.")
            return 1
        applied = client.apply_sync_run(
            run["id"],
            plan_digest=run["plan_digest"],
            warnings_confirmed=run["warnings_to_confirm"],
        )
    finally:
        if applied is None:
            delete_run(client, run["id"])
    assert applied is not None
    log_run(applied, run_url)
    return 0 if applied["status"] == "applied" else 1


def delete_run(client: HitobitoClient, run_id: int) -> None:
    """A run that was not applied goes; it stays if the app still works on it."""
    try:
        client.delete_sync_run(run_id)
        _LOGGER.info("Run %s deleted.", run_id)
    except HitobitoApiError as e:
        _LOGGER.warning("Run %s not deleted: %s", run_id, e)


def main(argv=None) -> int:
    ctx = wsjrdp2027.WsjRdpContext(
        argument_parser=create_argument_parser(),
        argv=argv,
        __file__=__file__,
    )
    out_base = ctx.make_out_path(_SELF_NAME + "__{{ filename_suffix }}")
    ctx.configure_log_file(out_base.with_suffix(".log"))

    paths = [pathlib.Path(name) for name in ctx.parsed_args.csv_files]
    with ctx:
        client = ctx.get_hitobito_client(_API_PURPOSE)
        return sync(ctx, client, paths, lookup_account=ctx.parsed_args.lookup_account)


if __name__ == "__main__":
    sys.exit(main())
