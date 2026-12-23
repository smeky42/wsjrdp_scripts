#!/usr/bin/env -S uv run
r"""Replaces the target database with a copy of the source database.

Example:

  db_dump_and_restore.py --source-config=config-prod.yml \
    --target-config=config-dev.yml --target-config-dir=../other/wsjrdp_scripts

The script does not use WSJRDP_SCRIPTS_CONFIG and does not accept --config.
Production cannot be the target.
"""

from __future__ import annotations

import argparse
import logging
import os
import pathlib
import sys

import wsjrdp2027


_LOGGER = logging.getLogger(__name__)


def create_argument_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    for side, use in (("source", "copy"), ("target", "replace")):
        p.add_argument(
            f"--{side}-config",
            required=True,
            metavar="<file>",
            help=f"Config file of the database to {use}",
        )
        p.add_argument(
            f"--{side}-config-dir",
            type=pathlib.Path,
            metavar="<dir>",
            help=f"Where to search the file of --{side}-config. (Default:"
            " WSJRDP_SCRIPTS_CONFIG_DIR, else the current directory)",
        )
    p.add_argument(
        "--terminate-other-clients",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="After the restore, close the connections of other clients to the"
        " current target database (default). With --no-terminate-other-clients,"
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


def check_arguments(p: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    if args.config_files:
        p.error("use --source-config and --target-config instead of --config")
    if args.no_dump_file and args.dump_path:
        p.error("--no-dump-file does not fit together with dump_path")
    for side in ("source", "target"):
        config_dir = getattr(args, f"{side}_config_dir")
        if config_dir is None:
            continue
        if not config_dir.is_dir():
            p.error(f"--{side}-config-dir={config_dir} is not a directory")
        if os.path.dirname(getattr(args, f"{side}_config")):
            p.error(f"with --{side}-config-dir, --{side}-config must be a file name")


def database(ctx: wsjrdp2027.WsjRdpContext) -> tuple[str, str, int, str]:
    config = ctx.config
    ssh_host = config.ssh_host if config.needs_db_ssh_tunnel else ""
    return ssh_host, config.db_host, config.db_port, config.db_name


def describe(ctx: wsjrdp2027.WsjRdpContext) -> str:
    ssh_host, db_host, db_port, db_name = database(ctx)
    via = f" via {ssh_host}" if ssh_host else ""
    production = " (PRODUCTION)" if ctx.is_production else ""
    return f"{db_name} on {db_host}:{db_port}{via}{production}"


def main(argv: list[str] | None = None) -> int:
    parser = create_argument_parser()

    def load_source(args: argparse.Namespace) -> wsjrdp2027.WsjRdpContextConfig:
        check_arguments(parser, args)
        if "WSJRDP_SCRIPTS_CONFIG" in os.environ:
            _LOGGER.warning(
                "Ignore WSJRDP_SCRIPTS_CONFIG=%s, this script uses --source-config"
                " and --target-config",
                os.environ["WSJRDP_SCRIPTS_CONFIG"],
            )
        return wsjrdp2027.WsjRdpContextConfig.from_file(
            args.source_config, config_dir=args.source_config_dir
        )

    source = wsjrdp2027.WsjRdpContext(
        load_source, out_dir="data", argument_parser=parser, argv=argv
    )
    args = source.parsed_args
    target = wsjrdp2027.WsjRdpContext(
        wsjrdp2027.WsjRdpContextConfig.from_file(
            args.target_config, config_dir=args.target_config_dir
        ),
        start_time=source.start_time,
        parse_arguments=False,
    )
    if target.is_production or target.config.db_name == "hitobito_production":
        parser.error(f"--target-config={args.target_config} is production")
    if database(source) == database(target):
        parser.error("source and target are the same database")

    if args.no_dump_file:
        dump_path = None
    else:
        dump_path = args.dump_path or source.make_out_path(
            f"{source.config.db_name}_{source.start_time_for_filename}.dump",
            relative=False,
        )
    _LOGGER.info("Source: %s", describe(source))
    _LOGGER.info("Target, will be replaced: %s", describe(target))
    if source.dry_run:
        _LOGGER.info("Dry run: nothing was changed")
        return 0
    source.pg_dump_and_restore(
        target,
        dump_path=dump_path,
        stream=args.stream,
        restore_into_production=False,
        terminate_other_clients=args.terminate_other_clients,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
