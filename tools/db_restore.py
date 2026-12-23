#!/usr/bin/env -S uv run
"""Restore the database.

The dump goes into a temporary database first. It replaces the current
database only after a successful restore.

..important:: Restoring into production is by default not allowed.
"""

from __future__ import annotations

import sys

import wsjrdp2027


def create_argument_parser():
    import argparse

    p = argparse.ArgumentParser()
    p.add_argument(
        "--terminate-other-clients",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="After the restore, close the connections of other clients to the"
        " current database (default). With --no-terminate-other-clients, the"
        " script stops at the start if there are other clients.",
    )
    p.add_argument("dump_path", nargs="?")
    return p


def main(argv=None):
    ctx = wsjrdp2027.WsjRdpContext(argument_parser=create_argument_parser(), argv=argv)
    terminate_other_clients = ctx.parsed_args.terminate_other_clients
    dump_path = ctx.parsed_args.dump_path

    if ctx.is_production or ctx.config.db_name in ["hitobito_production"]:
        ctx.require_approval_to_run_in_prod()
    ctx.pg_restore(
        dump_path=dump_path,
        restore_into_production=False,
        terminate_other_clients=terminate_other_clients,
    )


if __name__ == "__main__":
    sys.exit(main())
