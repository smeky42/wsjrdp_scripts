#!/usr/bin/env -S uv run
"""Dumps the database and restores it into dev (config-dev.yml).

If the databases are on different computers, the restore starts while the dump
still runs. The dump is also kept as a file, unless you use --no-dump-file.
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
        " current dev database (default). With --no-terminate-other-clients,"
        " the script stops at the start if there are other clients.",
    )
    p.add_argument(
        "--stream",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Start the restore while the dump still runs. With --no-stream, it"
        " starts after the complete dump. (Default: --stream if the databases"
        " are on different computers)",
    )
    p.add_argument(
        "--no-dump-file",
        action="store_true",
        help="Do not keep the dump as a file. With --no-stream, the dump goes into"
        " a temporary file.",
    )
    p.add_argument("dump_path", nargs="?")
    return p


def main(argv=None):
    argument_parser = create_argument_parser()
    ctx = wsjrdp2027.WsjRdpContext(
        out_dir="data", argument_parser=argument_parser, argv=argv
    )
    args = ctx.parsed_args

    if args.no_dump_file:
        if args.dump_path:
            argument_parser.error("--no-dump-file does not fit together with dump_path")
        dump_path = None
    elif args.dump_path:
        dump_path = args.dump_path
    else:
        dump_path = ctx.make_out_path(
            f"{ctx.config.db_name}_{ctx.start_time_for_filename}.dump", relative=False
        )

    dev_ctx = wsjrdp2027.WsjRdpContext(
        config="config-dev.yml", start_time=ctx.start_time, parse_arguments=False
    )
    ctx.pg_dump_and_restore(
        dev_ctx,
        dump_path=dump_path,
        stream=args.stream,
        restore_into_production=False,
        terminate_other_clients=args.terminate_other_clients,
    )


if __name__ == "__main__":
    sys.exit(main())
