from __future__ import annotations

import collections as _collections
import contextlib as _contextlib
import contextvars as _contextvars
import dataclasses as _dataclasses
import enum as _enum
import logging as _logging
import logging.handlers as _logging_handlers
import os as _os
import pathlib as _pathlib
import re as _re
import sys as _sys
import typing as _typing
import weakref as _weakref
import zoneinfo as _zoneinfo

from . import _types


if _typing.TYPE_CHECKING:
    import argparse as _argparse
    import collections.abc as _collections_abc
    import datetime as _datetime
    import email.message as _email_message

    import pandas as _pandas
    import psycopg as _psycopg
    import sshtunnel as _sshtunnel

    from . import (
        _batch,
        _helpdesk,
        _keycloak_wsjrdp_adapter,
        _mail_client,
        _mail_config,
        _mailcow_client,
        _people_query,
        _pg,
        _psycopg_client,
        _ssh_tunnel,
    )
    from ._internal import hitobito_client as _hitobito_client
    from ._models import person as _person


__all__ = [
    "WsjRdpContext",
    "WsjRdpContextConfig",
]


_LOGGER = _logging.getLogger(__name__)

_CONFIG_ENV_NAME = "WSJRDP_SCRIPTS_CONFIG"
_CONFIG_DIR_ENV_NAME = "WSJRDP_SCRIPTS_CONFIG_DIR"

# A later override wins.
_CONFIG_OVERRIDE_SUFFIXES = (".worktree", ".local")

# The config keys of the per-purpose Hitobito API tokens:
# ``hitobito_api_token_<purpose>`` (see WsjRdpContext.get_hitobito_api_token).
_HITOBITO_API_TOKEN_PREFIX = "hitobito_api_token_"
_HITOBITO_API_TOKEN_PURPOSE_RE = _re.compile(r"^[a-z][a-z0-9_]*$")


@_dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class WsjRdpContextConfig:
    is_production: bool = True
    is_staging: bool = False

    use_ssh_tunnel: bool = True
    ssh_host: str = ""
    ssh_port: int = 0
    ssh_username: str = ""
    ssh_private_key: str = ""

    db_host: str = ""
    db_port: int = 0
    db_username: str = ""
    db_password: str = ""
    db_name: str = ""

    smtp_server: str = ""
    smtp_port: int = 0
    smtp_username: str = ""
    smtp_password: str = ""

    imap_server: str = ""
    imap_port: int = 0

    mail_accounts: dict[str, _mail_config.WsjRdpMailConfig] = _dataclasses.field(
        default_factory=dict
    )

    geo_api_key: str = ""
    hitobito_url: str = ""
    # The Hitobito API tokens, one per purpose (config keys
    # ``hitobito_api_token_<purpose>``), and the general fallback
    # ``hitobito_api_token``. Read them through
    # WsjRdpContext.get_hitobito_api_token(purpose).
    hitobito_api_tokens: dict[str, str] = _dataclasses.field(default_factory=dict)
    hitobito_api_token: str = ""

    mail_api_url: str = ""
    mail_api_key: str = ""

    keycloak_url: str = "https://login.worldscoutjamboree.de"
    keycloak_admin: str = ""
    keycloak_admin_password: str = ""
    keycloak_realm: str = ""
    keycloak_user_realm: str | None = None

    helpdesk_url: str = "https://helpdesk.worldscoutjamboree.de"
    helpdesk_username: str = "admin"
    helpdesk_password: str = ""
    helpdesk_fin_service_desk_id: str | int = 3
    helpdesk_fin_request_type_id: str | int = 33

    # Login for the registration system of the Polish organizers.
    polen_url: str = ""
    polen_user: str = ""
    polen_pw: str = ""

    datev_beraternummer: str | None = None
    datev_mandantennummer: str | None = None

    # The Hitobito app's Rails Time.zone ('Bern' in config/application.rb).
    # Used wherever we must match the app's rendering of times, e.g. the
    # ISO 8601 serialization of datetimes inside JSONB values.
    hitobito_time_zone: str = "Europe/Zurich"

    @classmethod
    def from_file(
        cls,
        path: str
        | _pathlib.Path
        | _collections_abc.Iterable[str | _pathlib.Path]
        | None = None,
        *,
        env: _collections_abc.Mapping[str, str] | None = None,
        local_overrides: bool = True,
    ) -> _typing.Self:
        """Load the config from one or more config files.

        *path* is one entry or a list of entries.  Without *path*, the
        entries come from ``env['WSJRDP_SCRIPTS_CONFIG']`` (separated by
        ``:``, *env* defaults to :data:`os.environ`), else the only entry is
        ``config-dev.yml``.  Each entry is loaded with its override files,
        then a later entry overrides the earlier ones.  The value ``null``
        deletes an earlier value.  No file can undo ``is_production: true``.

        Bare file names are searched in ``env['WSJRDP_SCRIPTS_CONFIG_DIR']``
        instead of the current directory, if it is set.

        ``local_overrides=False`` ignores the ``.worktree`` and ``.local``
        files.
        """
        from . import _mail_config

        if env is None:
            env = _os.environ
        config_dir = _pathlib.Path(env.get(_CONFIG_DIR_ENV_NAME, ".")).expanduser()
        config: dict[str, _typing.Any] = {}
        for entry in _config_entries(path, env=env):
            for source, content in _load_config_entry(
                entry, config_dir=config_dir, local_overrides=local_overrides
            ):
                _merge_config(config, content, source=source)

        kwargs: dict[str, _typing.Any] = {}

        is_production = bool(config.get("is_production"))
        _LOGGER.info("[config] use is_production=%s", is_production)

        use_ssh_tunnel = _to_bool(
            "use_ssh_tunnel", config.get("use_ssh_tunnel", "true")
        )
        if use_ssh_tunnel:
            # SSH-Tunnel-Einstellungen
            ssh_host = config["ssh_host"]
            ssh_port = int(config["ssh_port"])
            ssh_username = config["ssh_username"]
            ssh_private_key = config["ssh_private_key"]
            kwargs.update(
                ssh_host=ssh_host,
                ssh_port=ssh_port,
                ssh_username=ssh_username,
                ssh_private_key=ssh_private_key,
            )
        mail_servers: dict[str, _typing.Any] = {
            "smtp_server": config["smtp_server"],
            "smtp_port": config["smtp_port"],
            "imap_server": config.get("imap_server", ""),
            "imap_port": config.get("imap_port", 0),
        }
        mail_accounts: dict[str, _mail_config.WsjRdpMailConfig] = {
            "": _mail_config.WsjRdpMailConfig(
                **mail_servers,
                smtp_username=str(config.get("smtp_username", "")),
                smtp_password=str(config.get("smtp_password", "")),
                email_from="anmeldung@worldscoutjamboree.de",
            )
        }
        if (mail_accounts_config := config.get("mail_accounts")) is not None:
            mail_accounts.update(
                {
                    k: _mail_config.WsjRdpMailConfig(
                        **{"email_from": k, **mail_servers, **v}
                    )
                    for k, v in mail_accounts_config.items()
                }
            )
        self = cls(
            is_production=is_production,
            use_ssh_tunnel=use_ssh_tunnel,
            # PostgreSQL-Database-Configuration
            db_host=config["db_host"],
            db_port=config["db_port"],
            db_username=config["db_username"],
            db_password=config["db_password"],
            db_name=config["db_name"],
            # SMTP- and IMAP-Configuration
            **mail_servers,
            smtp_username=str(config.get("smtp_username", "")),
            smtp_password=str(config.get("smtp_password", "")),
            geo_api_key=str(config.get("geo_api_key", "")),
            hitobito_url=str(
                config.get("hitobito_url", "https://anmeldung.worldscoutjamboree.de")
            ),
            hitobito_api_tokens=_hitobito_api_tokens_from_config(config),
            hitobito_api_token=str(config.get("hitobito_api_token", "") or ""),
            mail_accounts=mail_accounts,
            mail_api_url=config.get("mail_api_url", ""),
            mail_api_key=config.get("mail_api_key", ""),
            keycloak_url=config.get("keycloak_url", ""),
            keycloak_admin=config.get("keycloak_admin", ""),
            keycloak_admin_password=config.get("keycloak_admin_password", ""),
            keycloak_realm=config.get("keycloak_realm", ""),
            keycloak_user_realm=config.get("keycloak_user_realm", ""),
            helpdesk_url=config.get(
                "helpdesk_url", "https://helpdesk.worldscoutjamboree.de"
            ),
            helpdesk_username=config.get("helpdesk_username", "admin"),
            helpdesk_password=config.get("helpdesk_password", ""),
            helpdesk_fin_service_desk_id=config.get("helpdesk_fin_service_desk_id", 3),
            helpdesk_fin_request_type_id=config.get("helpdesk_fin_request_type_id", 33),
            polen_url=str(config.get("polen_url", "") or ""),
            polen_user=str(config.get("polen_user", "") or ""),
            polen_pw=str(config.get("polen_pw", "") or ""),
            datev_beraternummer=config.get("datev_beraternummer"),
            datev_mandantennummer=config.get("datev_mandantennummer"),
            hitobito_time_zone=config.get("hitobito_time_zone", "Europe/Zurich"),
            **kwargs,
        )
        return self

    def asdict(self) -> dict[str, _typing.Any]:
        d = _dataclasses.asdict(self)
        if mail_accounts := self.mail_accounts:
            d["mail_accounts"] = {k: ma.asdict() for k, ma in mail_accounts.items()}
        return d

    def as_ssh_tunnel_config(
        self, *, remote_bind_address: tuple[str, int] | _typing.Literal["db"] | None
    ) -> _ssh_tunnel.SSHTunnelConfig:
        from . import _ssh_tunnel

        if isinstance(remote_bind_address, str):
            match remote_bind_address:
                case "db":
                    remote_bind_address = (self.db_host, self.db_port)
                case _:
                    raise RuntimeError(
                        f"Invalid remote_bind_address: {remote_bind_address!r}"
                    )

        return _ssh_tunnel.SSHTunnelConfig(
            host=self.ssh_host,
            port=self.ssh_port,
            username=self.ssh_username,
            private_key_path=self.ssh_private_key,
            remote_bind_address=remote_bind_address,
        )

    def as_psycopg_config(
        self,
        *,
        ssh_tunnel: _ssh_tunnel.SSHTunnel | None = None,
        autocommit: bool = False,
        read_only: bool = True,
    ) -> _psycopg_client.PsycopgConfig:
        from . import _psycopg_client

        if ssh_tunnel is not None:
            db_host = ssh_tunnel.local_bind_host
            db_port = ssh_tunnel.local_bind_port
        else:
            db_host = self.db_host
            db_port = self.db_port
        return _psycopg_client.PsycopgConfig(
            host=db_host,
            port=db_port,
            user=self.db_username,
            password=self.db_password,
            dbname=self.db_name,
            autocommit=autocommit,
            read_only=read_only,
        )


class WsjRdpContextKind(_enum.StrEnum):
    """
    >>> str(WsjRdpContextKind.PRODUCTION)
    'prod'

    >>> repr(WsjRdpContextKind.PRODUCTION)
    'WsjRdpContextKind.PRODUCTION'
    """

    PRODUCTION = "prod"
    DEVELOPMENT = "dev"
    STAGING = "staging"

    def __repr__(self) -> str:
        return f"{self.__class__.__qualname__}.{self.name}"


@_dataclasses.dataclass
class _ResourceEntry:
    """A cached context resource plus the exit stack owning its cleanup.

    The per-resource exit stack makes closing idempotent
    (``ExitStack.close()`` is a no-op the second time), so a resource can be
    closed early (e.g. when a ``force_new`` replacement drops it) without
    conflicting with the close registered on the context level's exit
    stack."""

    resource: _typing.Any
    exit_stack: _contextlib.ExitStack = _dataclasses.field(
        default_factory=_contextlib.ExitStack
    )


class WsjRdpContext:
    """Context (prod or dev?, hosts, ports, ...) of a script execution."""

    __exit_stacks: list[_contextlib.ExitStack]

    _config: WsjRdpContextConfig
    _logger: _logging.Logger | _logging.LoggerAdapter
    _buffering_handler: _UnlimitedBufferingHandler | None = None
    _kind: WsjRdpContextKind
    _start_time: _datetime.datetime
    _out_dir: _pathlib.Path = _typing.cast("_pathlib.Path", None)
    _dry_run: bool | None = None
    _keycloak_dry_run: bool | None = None
    _hitobito_api_token_logged: set[str]
    _mailcow_dry_run: bool | None = None
    _skip_email: bool | None = None
    _skip_db_updates: bool | None = None
    _parsed_args: _argparse.Namespace | None = None
    _approved_categories: set[str] = _typing.cast(set, frozenset([]))
    # Layered resource cache: one dict per entered context level, innermost
    # FIRST. Reads fall through all layers; writes go to the innermost layer
    # (maps[0] of the ChainMap). Leaving a level drops its whole dict. The
    # values are _ResourceEntry objects (resource + its own exit stack).
    __resource_dicts: list[dict[str, _ResourceEntry]]
    _resources: _collections.ChainMap[str, _ResourceEntry]
    _console_confirm_cache: dict
    _output_files: list[tuple[str, str | _pathlib.Path]]
    _output_files_reported: bool = False
    _dunder_file: str | None = None

    def __init__(
        self,
        config: WsjRdpContextConfig | _pathlib.Path | str | None = None,
        *,
        setup_logging: bool = True,
        log_level: int | str | None = None,
        start_time: _datetime.datetime | str | None = None,
        out_dir: _pathlib.Path | str | None = None,
        dry_run: bool | None = None,
        keycloak_dry_run: bool | None = None,
        mailcow_dry_run: bool | None = None,
        skip_email: bool | None = None,
        skip_db_updates: bool | None = None,
        parse_arguments: bool = True,
        argument_parser: _argparse.ArgumentParser | None = None,
        argv: list[str] | None = None,
        logger: _logging.Logger | _logging.LoggerAdapter | None = None,
        __file__: str | None = None,
    ) -> None:
        """Initialize this context.

        Args:
          config: The config as a config object or filename
          setup_logging: Do some initial console logging config if
            `True` (default `True`)
          log_level: Console logging level (default INFO)
          start_time: Start time of script execution (default now)
          out_dir: Output directory (default ``"data"``)
          dry_run: Run in dry-run mode if `True`.
          parse_argument: Parse command line argument if `True`.
          argument_parser: Custom argument parser to use as a starting
            point before adding wsjrdp2027 default arguments.
          argv: The argument vector to parse if *parse_arguments* is
            `True`.

        ..
           >>> import datetime, zoneinfo, pathlib
           >>> from pathlib import Path
           >>> from zoneinfo import ZoneInfo
           >>> monkeypatch = getfixture("monkeypatch")
           >>> tmp_path = getfixture("tmp_path")
           >>> monkeypatch.chdir(tmp_path)

        When giving *out_dir* as a :obj:`str`, (Jinja2) templating is
        applied, see also :obj:`render_template`:

        >>> prod_conf = WsjRdpContextConfig(is_production=True)
        >>> now = datetime.datetime(2025, 8, 15, 10, 30, 27, 1234, tzinfo=zoneinfo.ZoneInfo("Europe/Berlin"))
        >>> prod_ctx = WsjRdpContext(prod_conf, setup_logging=False,
        ...                          out_dir="data/foo_{{ filename_suffix }}", start_time=now,
        ...                          parse_arguments=False)
        >>> str(prod_ctx.out_dir.relative_to(Path.cwd()))
        'data/foo_20250815-103027_PROD'
        """
        from . import _util

        self.__exit_stacks = [_contextlib.ExitStack()]
        self.__resource_dicts = [{}]
        self._resources = _collections.ChainMap(*self.__resource_dicts)
        self._console_confirm_cache = {}
        self._approved_categories = set()

        # Default basic logging config
        if setup_logging:
            log_level = _util.to_log_level(log_level, default=_logging.INFO)
            self._buffering_handler = _UnlimitedBufferingHandler()
            self._buffering_handler.setLevel(_logging.DEBUG)
            stream_handler = _logging.StreamHandler()
            stream_handler.setLevel(log_level)
            _logging.basicConfig(
                level=_logging.DEBUG,
                format="%(asctime)s %(levelname)-1s %(message)s",
                handlers=[stream_handler, self._buffering_handler],
            )
        if logger is None:
            from ._logging_util import PrefixLoggerAdapter

            self._logger = PrefixLoggerAdapter(_LOGGER, prefix="[ctx]")
        else:
            self._logger = logger

        if parse_arguments:
            self.parse_arguments(argument_parser=argument_parser, argv=argv)

        # wsjrdp_scripts config
        config_args = self._parsed_args.config_files if self._parsed_args else None
        if config_args and config is not None:
            raise ValueError("This script sets its config itself, do not use --config")
        if config is None:
            config = WsjRdpContextConfig.from_file(config_args)
        elif not isinstance(config, WsjRdpContextConfig):
            config = WsjRdpContextConfig.from_file(config)
        self._config = config
        self._hitobito_api_token_logged = set()
        self._kind = (
            WsjRdpContextKind.PRODUCTION
            if self._config.is_production
            else WsjRdpContextKind.DEVELOPMENT
        )

        # start_time, output_directory, ...
        self._dunder_file = __file__ or None
        self._start_time = self._determine_start_time(start_time=start_time)
        self._out_dir = self._determine_out_dir(out_dir, dunder_file=__file__)
        self._output_files = []
        self._output_files_reported = False
        if dry_run is not None:
            self._dry_run = dry_run
        if keycloak_dry_run is not None:
            self._keycloak_dry_run = keycloak_dry_run
        if mailcow_dry_run is not None:
            self._mailcow_dry_run = mailcow_dry_run
        if skip_email is not None:
            self._skip_email = skip_email
        if skip_db_updates is not None:
            self._skip_db_updates = skip_db_updates

    def __del__(self):
        """Clear this context.

        Does nothing when called during interpreter shutdown.
        """
        if _sys.is_finalizing():
            return
        while len(self.__exit_stacks) > 0:
            self.__exit(None, None, None, raise_on_cleanup_failure=False)

    def __get_env(
        self, env_name: str, /, *, env=None, ignore_in_prod: bool = True
    ) -> str | None:
        if env is None:
            env = _os.environ
        env_val = env.get(env_name)
        self._logger.debug(
            "found %s%s",
            env_name,
            (" not set" if env_val is None else f"={env_val}"),
        )
        if ignore_in_prod and (self._config.is_production and env_val is not None):
            self._logger.warning("Production run: Ignore %s", env_name)
            env_val = None
        return env_val

    def _determine_start_time(
        self, start_time: _datetime.datetime | str | None = None, *, env=None
    ) -> _datetime.datetime:
        import datetime as _datetime

        from . import _util

        env_name = "WSJRDP_SCRIPTS_START_TIME"
        env_val = self.__get_env(env_name, env=env, ignore_in_prod=True)

        if start_time is not None:
            result = _util.to_datetime_or_none(start_time)
            self._logger.info("start_time=%s (explicitly given)", result.isoformat())
        elif self._parsed_args and self._parsed_args.start_time:
            result = _util.to_datetime_or_none(self._parsed_args.start_time)
            self._logger.info("start_time=%s (from command line)", result.isoformat())
        elif env_val:
            result = _util.to_datetime_or_none(env_val)
            self._logger.info("start_time=%s (from %s)", result.isoformat(), env_name)
        else:
            result = _datetime.datetime.now().astimezone()
            self._logger.info("start_time=%s (current time)", result.isoformat())
        return result

    def _determine_out_dir(
        self,
        p: _pathlib.Path | str | None = None,
        *,
        env=None,
        dunder_file: str | None = None,
    ) -> _pathlib.Path:
        import os as _os
        import pathlib as _pathlib

        if env is None:
            env = _os.environ

        # pytest_current_test = self.__get_env(
        #     "PYTEST_CURRENT_TEST", env=env, ignore_in_prod=False
        # )

        override_env_name = "WSJRDP_SCRIPTS_OUTPUT_DIR__OVERRIDE"
        if override_env_name in env:
            try:
                raw_out_dir = self.__get_env(
                    override_env_name, env=env, ignore_in_prod=False
                )
                if raw_out_dir:
                    out_dir = _pathlib.Path(raw_out_dir).resolve()
                    self._logger.info(
                        "output_directory=%s (from env %s)",
                        _os.path.relpath(out_dir, "."),
                        override_env_name,
                    )
                    return out_dir
            except Exception as exc:
                self._logger.exception(
                    "Failed to fetch env %s: %s", override_env_name, str(exc)
                )

        env_name = "WSJRDP_SCRIPTS_OUTPUT_DIR"
        env_val = self.__get_env(env_name, env=env, ignore_in_prod=True)

        out_dir: _pathlib.Path
        if p is None:
            if dunder_file:
                script_name = _pathlib.Path(dunder_file).stem
                p = (
                    "data/"
                    + script_name
                    + "{{ kind | omit_unless_prod | upper | to_ext }}"
                )
                out_dir = _pathlib.Path(
                    self.render_template(
                        p, extra_context={"filename_suffix": self.filename_suffix}
                    )
                ).resolve()
                self._logger.info(
                    "output_directory=%s (from given __file__)",
                    _os.path.relpath(out_dir, "."),
                )
                return out_dir
            elif env_val:
                out_dir = _pathlib.Path(env_val).resolve()
                self._logger.info(
                    "output_directory=%s (from env %s)",
                    _os.path.relpath(out_dir, "."),
                    env_name,
                )
                return out_dir
            else:
                out_dir = _pathlib.Path("./data/").resolve()
                self._logger.info(
                    "output_directory=%s (default)", _os.path.relpath(out_dir, ".")
                )
                return out_dir
        elif isinstance(p, str):
            out_dir = _pathlib.Path(
                self.render_template(
                    p, extra_context={"filename_suffix": self.filename_suffix}
                )
            )
        else:
            out_dir = p
        out_dir = out_dir.resolve()
        self._logger.info(
            "output_directory=%s (explicitly given)", _os.path.relpath(out_dir, ".")
        )
        return out_dir

    @property
    def logger(self) -> _logging.Logger | _logging.LoggerAdapter:
        return self._logger

    def add_common_argument_parser_arguments(
        self, p: _argparse.ArgumentParser, /
    ) -> None:
        p.add_argument(
            "--config",
            metavar="<file>",
            dest="config_files",
            action="append",
            help="""Config file, replaces WSJRDP_SCRIPTS_CONFIG. Can be given several
            times, a later file overrides the earlier ones. (Default: config-dev.yml)""",
        )
        p.add_argument(
            "--dry-run",
            "-n",
            action="store_true",
            default=None,
            help="""Run in dry-run mode.""",
        )
        p.add_argument(
            "--start-time",
            metavar="<datetime>",
            help="Simulate that the script was started at <datetime>",
        )
        p.add_argument(
            "--today",
            metavar="<today>",
            dest="start_time",
            help="Simulate that the script was started at date TODAY (alias for --start-time)",
        )

    def parse_arguments(
        self,
        *,
        argument_parser: _argparse.ArgumentParser | None = None,
        argv: list[str] | None = None,
    ) -> _argparse.Namespace:
        import argparse as _argparse
        import copy as _copy
        import sys as _sys

        from . import _util

        if argv is None:
            argv = _sys.argv
        if argument_parser:
            p = _copy.deepcopy(argument_parser)
        else:
            p = _argparse.ArgumentParser()

        self.add_common_argument_parser_arguments(p)

        args = p.parse_args(argv[1:])
        for key in (
            "dry_run",
            "keycloak_dry_run",
            "mailcow_dry_run",
            "skip_email",
            "skip_db_updates",
        ):
            val = getattr(args, key, None)
            if val is not None:
                setattr(self, f"_{key}", val)
        args.start_time = _util.to_datetime_or_none(args.start_time or None)

        self._parsed_args = args
        return self._parsed_args

    @property
    def parsed_args(self) -> _argparse.Namespace:
        if self._parsed_args is None:
            err_msg = "Command line have not been parsed"
            self._logger.error(err_msg)
            raise RuntimeError(err_msg)
        else:
            return self._parsed_args

    @property
    def config(self) -> WsjRdpContextConfig:
        return self._config

    @property
    def is_production(self) -> bool:
        """`True` in production config, `False` otherwise."""
        return self._config.is_production

    def get_hitobito_api_token(self, purpose: str) -> str:
        """The Hitobito API token for *purpose* -- empty when none is configured.

        Every script purpose has its own API key in Hitobito (own scopes, own
        acting person, rotated on its own), configured as
        ``hitobito_api_token_<purpose>``; *purpose* is at the same time the
        name of the API key in Hitobito (``[a-z][a-z0-9_]*``, e.g.
        ``finance_import``). Without such a key the general
        ``hitobito_api_token`` is the fallback. The token goes into the
        ``X-Token`` header only.

        Which config key answered is logged once per purpose at DEBUG level --
        the key's name, never its value.

        >>> config = WsjRdpContextConfig(
        ...     is_production=False,
        ...     keycloak_url="",
        ...     helpdesk_url="",
        ...     hitobito_api_tokens={"finance_import": "test-token"},
        ...     hitobito_api_token="test-fallback",
        ... )
        >>> ctx = WsjRdpContext(config, parse_arguments=False, setup_logging=False)
        >>> ctx.get_hitobito_api_token("finance_import")
        'test-token'
        >>> ctx.get_hitobito_api_token("mailing")
        'test-fallback'
        >>> ctx.get_hitobito_api_token("Finance-Import")
        Traceback (most recent call last):
        ValueError: invalid Hitobito API token purpose 'Finance-Import' (expected ^[a-z][a-z0-9_]*$)
        """
        if not isinstance(purpose, str) or not _HITOBITO_API_TOKEN_PURPOSE_RE.fullmatch(
            purpose
        ):
            raise ValueError(
                f"invalid Hitobito API token purpose {purpose!r} "
                f"(expected {_HITOBITO_API_TOKEN_PURPOSE_RE.pattern})"
            )
        config = self._config
        if token := config.hitobito_api_tokens.get(purpose, ""):
            source = f"{_HITOBITO_API_TOKEN_PREFIX}{purpose}"
        elif token := config.hitobito_api_token:
            source = "hitobito_api_token (fallback)"
        else:
            token, source = "", "none"
        if purpose not in self._hitobito_api_token_logged:
            self._hitobito_api_token_logged.add(purpose)
            _LOGGER.debug("[config] Hitobito API token for %s: %s", purpose, source)
        return token

    @property
    def hitobito_time_zone(self) -> _zoneinfo.ZoneInfo:
        """The Hitobito app's time zone (config ``hitobito_time_zone``,
        default Europe/Zurich = Rails ``Time.zone = 'Bern'``) as a ZoneInfo."""
        return _zoneinfo.ZoneInfo(self._config.hitobito_time_zone)

    @property
    def dry_run_or_none(self) -> bool | None:
        """`True` if in dry run mode, `False` or `None` otherwise."""
        return self._dry_run

    @property
    def dry_run(self) -> bool:
        """`True` if in dry run mode, `False` otherwise."""
        return bool(self._dry_run)

    @dry_run.setter
    def dry_run(self, value: bool | None) -> None:
        self._dry_run = value

    @property
    def keycloak_dry_run_or_none(self) -> bool | None:
        """`True` if in dry run mode, `False` or `None` otherwise."""
        return self._keycloak_dry_run

    @property
    def keycloak_dry_run(self) -> bool:
        """`True` if in dry run mode, `False` otherwise."""
        return bool(self._keycloak_dry_run)

    @keycloak_dry_run.setter
    def keycloak_dry_run(self, value: bool | None) -> None:
        self._keycloak_dry_run = value

    @property
    def mailcow_dry_run_or_none(self) -> bool | None:
        """`True` if in dry run mode, `False` or `None` otherwise."""
        return self._mailcow_dry_run

    @property
    def mailcow_dry_run(self) -> bool:
        """`True` if in dry run mode, `False` otherwise."""
        return bool(self._mailcow_dry_run)

    @mailcow_dry_run.setter
    def mailcow_dry_run(self, value: bool | None) -> None:
        self._mailcow_dry_run = value

    @property
    def skip_email_or_none(self) -> bool | None:
        return self._skip_email

    @property
    def skip_email(self) -> bool:
        return bool(self._skip_email)

    @property
    def skip_db_updates_or_none(self) -> bool | None:
        return self._skip_db_updates

    @property
    def skip_db_updates(self) -> bool:
        return bool(self._skip_db_updates)

    @property
    def start_time(self) -> _datetime.datetime:
        return self._start_time

    @property
    def today(self) -> _datetime.date:
        return self._start_time.date()

    @property
    def out_dir(self) -> _pathlib.Path:
        return self._out_dir

    @out_dir.setter
    def out_dir(self, value: str | _pathlib.Path | None) -> None:
        self._out_dir = self._determine_out_dir(value)

    @property
    def relative_out_dir(self) -> _pathlib.Path:
        import pathlib as _pathlib

        return self._out_dir.relative_to(_pathlib.Path.cwd(), walk_up=True)

    @property
    def kind(self) -> WsjRdpContextKind:
        return self._kind

    @property
    def start_time_for_filename(self) -> str:
        return self.start_time.strftime("%Y%m%d-%H%M%S")

    @property
    def filename_suffix(self) -> str:
        suffix = self.start_time_for_filename
        if self.is_production:
            suffix += f"_{str(self.kind).upper()}"
        return suffix

    def make_out_path(
        self, template: str, *, relative: bool = True, mkdir: bool = True
    ) -> _pathlib.Path:
        import pathlib as _pathlib

        rendered_template = self.render_template(template)
        path = self.out_dir / rendered_template
        if not path.is_relative_to(self.out_dir):
            raise RuntimeError(
                f"Invalid out_path, not under out_dir={self.relative_out_dir}"
            )
        if mkdir:
            path.parent.mkdir(parents=True, exist_ok=True)
        return path.relative_to(_pathlib.Path.cwd(), walk_up=True) if relative else path

    def configure_log_file(
        self, filename: str | _pathlib.Path, level: int | str | None = None
    ) -> _logging.Handler:
        from . import _util

        self._logger.info("Writing log file %s", filename)
        self._output_files.append(("Log file", filename))
        file_handler = _util.configure_file_logging(filename, level=level)
        if self._buffering_handler is not None:
            buffering_handler, self._buffering_handler = self._buffering_handler, None
            buffering_handler.setTarget(file_handler)
            buffering_handler.flush()
            _logging.getLogger().removeHandler(buffering_handler)
        return file_handler

    def register_output_file(
        self, description: str, path: str | _pathlib.Path
    ) -> _pathlib.Path:
        path = _pathlib.Path(path)
        self._logger.debug(f"Add output file ({description}): {path}")
        self._output_files.append((description, path))
        return path

    @_contextlib.contextmanager
    def as_thread_local_ctx(self) -> _typing.Generator[_typing.Self]:
        with set_thread_local_ctx(self):
            yield self

    @property
    def _exit_stack(self) -> _contextlib.ExitStack:
        return self.__exit_stacks[-1]

    def __enter__(self):
        exit_stack = _contextlib.ExitStack()
        exit_stack.__enter__()
        self.__exit_stacks.append(exit_stack)
        reset_token = set_thread_local_ctx(self)
        exit_stack.enter_context(reset_token)

        # New resource layer for this context level
        resources: dict[str, _ResourceEntry] = {}
        self.__resource_dicts.insert(0, resources)
        self._resources = _collections.ChainMap(*self.__resource_dicts)

        def restore_resources():
            # Drop `resources` by identity, which is idempotent and
            # independent of the insertion order.
            self.__resource_dicts[:] = [
                d for d in self.__resource_dicts if d is not resources
            ]
            self._resources = _collections.ChainMap(*self.__resource_dicts)
            self.__cleanup_resources(resources)

        # Note: We register `restore_resources()` FIRST on `exit_stack`, so it runs LAST, i.e., all
        # registered cleanup for resources has already run.
        exit_stack.callback(restore_resources)
        return self

    def __cleanup_resources(self, resources: dict[str, _ResourceEntry]) -> None:
        """Cleanup hook for the resources created in one context level.

        Called when the level is left, AFTER its exit stack has closed the
        context-manager resources themselves. For now it only logs -- this is
        the place where explicit resource cleanup will live.
        """
        self._logger.debug(
            "Cleanup %d resource(s) of this context level: %s",
            len(resources),
            ", ".join(resources) or "-",
        )

    def __report_output(self):
        log_level = _logging.INFO
        self._logger.log(log_level, "")
        self._logger.log(log_level, f"Output directory: {self.out_dir}")
        for key, path in self._output_files:
            self._logger.log(log_level, f"  {key}: {path}")
        self._output_files_reported = True

    def __exit(
        self,
        exc_type,
        exc_val,
        exc_tb,
        *,
        raise_on_cleanup_failure: bool = True,
        report_output: bool = False,
    ):
        if exc_val is not None or exc_tb is not None:
            self._logger.debug(
                "Context exited with exception: %s",
                exc_val,
                exc_info=(exc_type, exc_val, exc_tb),
            )
        exit_stack = self.__exit_stacks.pop()
        level = len(self.__exit_stacks)
        result = None
        try:
            self._logger.debug(f"Start context cleanup ({level=})")
            result = exit_stack.__exit__(exc_type, exc_val, exc_tb)
            self._logger.debug(f"Finished context cleanup ({level=}): {result=}")
            if report_output:
                self.__report_output()
        except Exception as exc:
            if raise_on_cleanup_failure:
                raise
            else:
                self._logger.exception(
                    f"Error during context cleanup ({level=}): {exc}\nWill continue anyway"
                )
        return result

    def __exit__(self, exc_type, exc_val, exc_tb):
        level = len(self.__exit_stacks) - 1
        if level <= 0:
            raise RuntimeError("Cannot exit non-entered context")
        return self.__exit(
            exc_type,
            exc_val,
            exc_tb,
            raise_on_cleanup_failure=True,
            report_output=(level == 1),
        )

    def is_action_approved_for_prod(self, category: str, action: str | None) -> bool:
        return category in self._approved_categories

    def approve_action_for_prod(self, category: str, action: str | None) -> None:
        self._approved_categories.add(category)

    def console_confirm(
        self,
        prompt: str,
        default=False,
        *,
        cache_key: object | None = None,
        cache_hint: str | None = None,
    ) -> bool:
        from . import _util

        return _util.console_confirm(
            prompt,
            default=default,
            cache=self._console_confirm_cache,
            cache_key=cache_key,
            cache_hint=cache_hint,
        )

    def require_approval_to_run_in_prod(
        self,
        prompt: str | None = None,
        *,
        category: str | None = None,
        action: str | None = None,
        description: str | None = None,
        read_only: bool | None = None,
        cache_key: object | None = None,
        cache_hint: str | None = None,
    ) -> None:
        """Ask for approval to continue in a production environment.

        With *cache_key* and *cache_hint* the question offers the
        choices of :func:`console_confirm`, so the user can answer it
        once for every later question using the same *cache_key*.
        """
        if not self._config.is_production:
            _LOGGER.debug(
                "[ctx] Not running in production - no special approval required"
            )
            return
        elif read_only:
            _LOGGER.debug("[ctx] Read-only operation - no special approval required")
            return

        if category is not None and self.is_action_approved_for_prod(category, action):
            _LOGGER.debug(f"[ctx] action {category}.{action or ''} already approved")
            if description:
                _LOGGER.debug(f"        continue to {description}")
            return

        _LOGGER.warning(
            "[ctx] Running in production - asking for user consent in console"
        )
        if not prompt:
            if category:
                prompt = (
                    f"Do you want to update {category} in a PRODUCTION environment?"
                )
            else:
                prompt = "Do you want to continue running this script in a PRODUCTION environment?"
        print()
        print(flush=True)
        if not self.console_confirm(
            prompt, default=False, cache_key=cache_key, cache_hint=cache_hint
        ):
            _LOGGER.info("[ctx] Ending script: No user approval given")
            raise SystemExit(0)
        else:
            if category is not None:
                self.approve_action_for_prod(category, action=action)
            _LOGGER.debug("[ctx] User approved to continue")
            return

    def create_audithook(self, category: str) -> _collections_abc.Callable:
        def audithook(action, read_only=None, **kwargs):
            self.require_approval_to_run_in_prod(
                category=category, action=action, read_only=read_only
            )

        audithook.__name__ = f"{category}_audithook"
        return audithook

    def require_approval_to_send_email_in_prod(self) -> None:
        prompt = (
            f"Do you want to send email messages in a PRODUCTION environment "
            f"via SMTP server {self.config.smtp_server}:{self.config.smtp_port}?"
        )
        self.require_approval_to_run_in_prod(
            prompt=prompt,
            cache_key="send_email_in_prod",
            cache_hint="send email messages",
        )

    def _get_resource_for_keys(self, keys: _typing.Iterable[str]):
        for key in keys:
            entry = self._resources.get(key)
            if entry is not None:
                return entry.resource

    def _get_or_create_resource(
        self,
        key: str,
        *,
        create,
        force_new: bool = False,
        dry_run: bool | None = None,
        audithook: _collections_abc.Callable | bool | None = None,
        create_kwargs: dict | None = None,
    ):
        old_entry_this_layer = self._resources.maps[0].get(key)
        old_entry = (
            self._resources.get(key)
            if old_entry_this_layer is None
            else old_entry_this_layer
        )
        if force_new or old_entry is None:
            # The level's exit stack closes the entry. As
            # ExitStack.close() is idempotent, we can close a resource
            # exit stack early, e.g., when force_new enforces a
            # replacement)
            if old_entry_this_layer is not None:
                self._logger.debug(
                    f"Close resource exit stack for {old_entry_this_layer.resource} "
                    f"(creating new resource due to force_new={force_new}"
                )
                old_entry_this_layer.exit_stack.close()
            if dry_run is None:
                dry_run = self.dry_run
            if audithook is None or audithook is True:
                audithook = self.create_audithook(key)
            elif audithook is False:
                audithook = None
            new_resource = create(
                dry_run=dry_run, audithook=audithook, **(create_kwargs or {})
            )
            self.logger.info(
                f"Create new {key} instance (dry_run={dry_run}): {new_resource}"
            )

            new_entry = _ResourceEntry(resource=new_resource)
            if isinstance(new_resource, _contextlib.AbstractContextManager):
                self._logger.debug(f"Enter {new_resource} into its resource exit stack")
                new_entry.exit_stack.enter_context(new_resource)
            elif callable(close_resource := getattr(new_resource, "close", None)):
                self._logger.debug(
                    f"Add closing callback for {new_resource}.close() to its resource exit stack"
                )
                new_entry.exit_stack.callback(close_resource)
            else:
                self._logger.debug(
                    f"Resource {new_resource} is neither a context manager nor has a .close method, no cleanup registered"
                )
            self._exit_stack.callback(new_entry.exit_stack.close)
            self._resources[key] = new_entry
            return new_resource
        else:
            return old_entry.resource

    def keycloak(
        self, *, force_new: bool = False, dry_run: bool | None = None
    ) -> _keycloak_wsjrdp_adapter.WsjRdpKeycloakAdapter:
        dry_run = self._keycloak_dry_run or self._dry_run or dry_run or False
        return self._get_or_create_resource(
            "keycloak",
            create=self._create_keycloak_adapter,
            force_new=force_new,
            dry_run=dry_run,
        )

    def _create_keycloak_adapter(
        self, *, dry_run: bool | None, audithook: _collections_abc.Callable
    ) -> _keycloak_wsjrdp_adapter.WsjRdpKeycloakAdapter:
        from . import _keycloak_wsjrdp_adapter

        return _keycloak_wsjrdp_adapter.WsjRdpKeycloakAdapter(self, dry_run=dry_run)

    def mailcow(
        self,
        *,
        force_new: bool = False,
        dry_run: bool | None = None,
        audithook: _mailcow_client.MailcowAudithook | bool | None = None,
    ) -> _mailcow_client.MailcowClient:
        dry_run = self._mailcow_dry_run or self._dry_run or dry_run or False
        return self._get_or_create_resource(
            "mailcow",
            create=self._create_mailcow_client,
            force_new=force_new,
            dry_run=dry_run,
            audithook=audithook,
        )

    def _create_mailcow_client(
        self, *, dry_run: bool, audithook: _collections_abc.Callable | None = None
    ) -> _mailcow_client.MailcowClient:
        from . import _mailcow_client

        config = _mailcow_client.MailcowConfig(
            server=self._config.mail_api_url, api_key=self._config.mail_api_key
        )
        return _mailcow_client.MailcowClient(
            config, dry_run=dry_run, audithook=audithook
        )

    def get_hitobito_client(
        self,
        purpose: str,
        *,
        force_new: bool = False,
        dry_run: bool | None = None,
        audithook: _hitobito_client.HitobitoAudithook | bool | None = None,
    ) -> _hitobito_client.HitobitoClient:
        """The Hitobito API client of *purpose*, with that purpose's token
        (:meth:`get_hitobito_api_token`); one per purpose and context level.
        Raises ``ValueError`` when no token is configured for *purpose*."""
        dry_run = self._dry_run or dry_run or False
        return self._get_or_create_resource(
            f"hitobito_api_{purpose}",
            create=self._create_hitobito_client,
            force_new=force_new,
            dry_run=dry_run,
            audithook=audithook,
            create_kwargs={"purpose": purpose},
        )

    def _create_hitobito_client(
        self,
        *,
        purpose: str,
        dry_run: bool,
        audithook: _collections_abc.Callable | None = None,
    ) -> _hitobito_client.HitobitoClient:
        from ._internal import hitobito_client as _hitobito_client

        token = self.get_hitobito_api_token(purpose)
        if not token:
            raise ValueError(
                f"no Hitobito API token for {purpose!r}: set "
                f"{_HITOBITO_API_TOKEN_PREFIX}{purpose} (or hitobito_api_token)"
            )
        config = _hitobito_client.HitobitoConfig(
            hitobito_url=self._config.hitobito_url, purpose=purpose, token=token
        )
        return _hitobito_client.HitobitoClient(
            config, dry_run=dry_run, audithook=audithook
        )

    def _hitobito_db_ssh_tunnel(
        self, force_new: bool = False
    ) -> _ssh_tunnel.SSHTunnel | None:
        if not self._config.use_ssh_tunnel:
            return None
        return self._get_or_create_resource(
            "hitobito_ssh_tunnel",
            create=self.__create_hitobito_db_ssh_tunnel,
            force_new=force_new,
        )

    def __create_hitobito_db_ssh_tunnel(
        self, *, dry_run: bool, audithook: _collections_abc.Callable | None = None
    ) -> _ssh_tunnel.SSHTunnel:
        from . import _ssh_tunnel

        ssh_tunnel_config = self._config.as_ssh_tunnel_config(remote_bind_address="db")
        self._logger.debug(f"Create SSH tunnel: {ssh_tunnel_config}")
        return _ssh_tunnel.SSHTunnel(config=ssh_tunnel_config)

    def hitobito_psycopg_connection(
        self,
        *,
        force_new: bool = False,
        autocommit: bool | None = None,
        read_only: bool | None = None,
        audithook: _psycopg_client.PsycopgAudithook | bool | None = None,
    ) -> _psycopg.Connection:
        return self.hitobito_psycopg_client(
            force_new=force_new,
            autocommit=autocommit,
            read_only=read_only,
            audithook=audithook,
        ).get_connection()

    def hitobito_psycopg_client(
        self,
        *,
        force_new: bool = False,
        autocommit: bool | None = None,
        read_only: bool | None = None,
        audithook: _psycopg_client.PsycopgAudithook | bool | None = None,
    ) -> _psycopg_client.PsycopgClient:
        if self.dry_run and not read_only:
            read_only = True
            self._logger.info(f"Set {read_only=} due to dry_run={self.dry_run}")
        if not force_new:
            keys = [
                self.__hitobito_psycopg_resource_key(ro_ac)
                for ro_ac in self.__hitobito_psycopg_resource_ro_ac_pairs(
                    read_only=read_only, autocommit=autocommit
                )
            ]
            if (client := self._get_resource_for_keys(keys)) is not None:
                return client
        if read_only is None:
            read_only = True
            self._logger.debug(f"Argument read_only not given, set {read_only=}")
        autocommit = bool(autocommit)
        ro_ac = (read_only, autocommit)
        key = self.__hitobito_psycopg_resource_key(ro_ac)
        if audithook is None or audithook is True:
            if read_only:
                audithook = False
            else:
                audithook = self.create_audithook("Hitobito DB")

        ssh_tunnel = self._hitobito_db_ssh_tunnel()
        return self._get_or_create_resource(
            key,
            create=self._create_hitobito_psycopg_client,
            force_new=force_new,
            dry_run=self.dry_run,
            audithook=audithook,
            create_kwargs={
                "autocommit": autocommit,
                "read_only": read_only,
                "ssh_tunnel": ssh_tunnel,
            },
        )

    def __hitobito_psycopg_resource_ro_ac_pairs(
        self, read_only=None, autocommit=None
    ) -> list[tuple[bool, bool]]:
        def to_vals(val):
            if val is None:
                return [True, False]
            else:
                return [True] if val else [False]

        return [(ro, ac) for ro in to_vals(read_only) for ac in to_vals(autocommit)]

    _PSYCOPG_RO_AC_TO_NAME = {
        (True, True): "ro_autocommit",
        (True, False): "ro",
        (False, True): "rw_autocommit",
        (False, False): "rw",
    }

    @classmethod
    def __hitobito_psycopg_resource_key(cls, ro_ac) -> str:
        return f"hitobito_{cls._PSYCOPG_RO_AC_TO_NAME[ro_ac]}_psycopg_client"

    def _create_hitobito_psycopg_client(
        self,
        *,
        dry_run: bool,
        audithook: _collections_abc.Callable | None = None,
        autocommit: bool = False,
        read_only: bool | None = None,
        ssh_tunnel: _ssh_tunnel.SSHTunnel | None = None,
    ) -> _psycopg_client.PsycopgClient:
        from . import _psycopg_client

        if read_only is None:
            read_only = True
        psycopg_config = self._config.as_psycopg_config(
            ssh_tunnel=ssh_tunnel, autocommit=autocommit, read_only=read_only
        )
        return _psycopg_client.PsycopgClient(config=psycopg_config, audithook=audithook)

    def sync_hitobito_keycloak_mailcow(
        self,
        people: _pandas.DataFrame
        | _person.Person
        | _collections_abc.Iterable[_person.Person],
        *,
        keycloak_groupname: str,
        create_missing_keycloak_user: bool = False,
        self_name: str | None = None,
        batch_name_suffix: str = "",
        is_role_change: bool = False,
    ) -> bool:
        from ._internal.sync_hitobito_keycloak import sync

        if not self_name and self._dunder_file:
            self_name = _os.path.basename(self._dunder_file) or None

        return sync(
            ctx=self,
            people=people,
            keycloak_groupname=keycloak_groupname,
            create_missing_keycloak_user=create_missing_keycloak_user,
            self_name=self_name,
            batch_name_suffix=batch_name_suffix,
            is_role_change=is_role_change,
        )

    def __create_ssh_forwarder(
        self, *, remote_bind_address: tuple[str, int]
    ) -> _sshtunnel.SSHTunnelForwarder:
        import sshtunnel

        return sshtunnel.SSHTunnelForwarder(
            (self._config.ssh_host, self._config.ssh_port),
            ssh_username=self._config.ssh_username,
            ssh_pkey=self._config.ssh_private_key,
            remote_bind_address=remote_bind_address,
        )

    def __ssh_forwarder_to_str(self, forwarder: _sshtunnel.SSHTunnelForwarder) -> str:
        return f"""
\thost: {forwarder.ssh_host}
\tport: {forwarder.ssh_port}
\tusername: {forwarder.ssh_username}
\tlocal_binds: {forwarder._local_binds}
\tremote_binds: {forwarder._remote_binds}
""".strip("\n ")

    @_contextlib.contextmanager
    def psycopg_connect(self) -> _typing.Generator[_psycopg.Connection]:
        from . import _psycopg_client

        ssh_tunnel = self._hitobito_db_ssh_tunnel()
        if ssh_tunnel:
            self._logger.info(f"psycopg_connect: SSH tunnel:\n{ssh_tunnel}")

        psycopg_config = self._config.as_psycopg_config(
            ssh_tunnel=ssh_tunnel, read_only=False, autocommit=False
        )
        with _psycopg_client.PsycopgClient(config=psycopg_config) as client:
            yield client.get_connection()

    def pg_dump(
        self,
        *,
        dump_path: str | _pathlib.Path,
        format: _typing.Literal[
            "p", "plain", "c", "custom", "d", "directory", "t", "tar"
        ] = "plain",
        column_inserts: bool = False,
    ) -> None:
        import contextlib
        import os as _os
        import pathlib as _pathlib
        import shlex
        import subprocess

        import humanfriendly as _humanfriendly

        env = _os.environ.copy()
        env["PGPASSWORD"] = self._config.db_password

        dump_path = _pathlib.Path(dump_path).resolve()
        rel_dump_path = dump_path.relative_to(_pathlib.Path.cwd(), walk_up=True)

        with contextlib.ExitStack() as exit_stack:
            if self._config.use_ssh_tunnel:
                forwarder = self.__create_ssh_forwarder(
                    remote_bind_address=(self._config.db_host, self._config.db_port)
                )
                _LOGGER.info(
                    "[pg_dump] Start SSH tunnel:\n%s",
                    self.__ssh_forwarder_to_str(forwarder),
                )
                exit_stack.enter_context(forwarder)

                db_host = forwarder.local_bind_host
                db_port = forwarder.local_bind_port
            else:
                db_host = self._config.db_host
                db_port = self._config.db_port

            pg_dump_cmd = [
                "pg_dump",
                f"--host={db_host}",
                f"--username={self._config.db_username}",
                f"--port={db_port}",
                f"--dbname={self._config.db_name}",
                f"--format={format}",
                f"--file={rel_dump_path}",
            ]
            if column_inserts:
                pg_dump_cmd.append("--column-inserts")
            pg_dump_cmd_str = " ".join(shlex.quote(a) for a in pg_dump_cmd)

            _LOGGER.info(
                "[pg_dump] Run %s (passing db_password in env PGPASSWORD)",
                pg_dump_cmd_str,
            )
            subprocess.run(pg_dump_cmd, env=env, check=True)
        size = _os.path.getsize(dump_path)
        _LOGGER.info(
            "[pg_dump] Wrote %s (%s / %s bytes)",
            rel_dump_path,
            _humanfriendly.format_size(size, binary=True),
            size,
        )

    def pg_restore(
        self,
        *,
        dump_path: str | _pathlib.Path,
        restore_into_production: bool = False,
        terminate_other_clients: bool = False,
        restore_privileges: bool | None = None,
    ) -> None:
        import contextlib
        import os as _os
        import pathlib as _pathlib
        import shlex
        import subprocess

        db_name = self._config.db_name

        # By default we do not restore into a production database
        is_production = self._config.is_production or db_name in ["hitobito_production"]
        if is_production and not restore_into_production:
            raise RuntimeError(
                "No restore into a production config unless 'restore_into_production' is True"
            )

        # Roles referenced by GRANTs (e.g. 'logistic') usually only exist in production
        if restore_privileges is None:
            restore_privileges = is_production

        env = _os.environ.copy()
        env["PGPASSWORD"] = self._config.db_password

        dump_path = _pathlib.Path(dump_path).resolve()
        rel_dump_path = dump_path.relative_to(_pathlib.Path.cwd(), walk_up=True)

        with contextlib.ExitStack() as exit_stack:
            if self._config.use_ssh_tunnel:
                forwarder = self.__create_ssh_forwarder(
                    remote_bind_address=(self._config.db_host, self._config.db_port)
                )
                _LOGGER.info(
                    "[pg_restore] Start SSH tunnel:\n%s",
                    self.__ssh_forwarder_to_str(forwarder),
                )
                exit_stack.enter_context(forwarder)

                db_host = forwarder.local_bind_host
                db_port = forwarder.local_bind_port
            else:
                db_host = self._config.db_host
                db_port = self._config.db_port

            def run_psql(command, dbname: str | None = "postgres"):
                cmd = [
                    "psql",
                    f"--host={db_host}",
                    f"--username={self._config.db_username}",
                    f"--port={db_port}",
                ]
                if dbname:
                    cmd.append(f"--dbname={dbname}")
                cmd += [
                    "-c",
                    str(command),
                ]
                cmd_str = " ".join(shlex.quote(a) for a in cmd)
                _LOGGER.info(
                    "[pg_restore] Run %s (passing db_password in env PGPASSWORD)",
                    cmd_str,
                )
                subprocess.run(cmd, env=env, check=True)

            def run_pg_restore(*args):
                cmd = [
                    "pg_restore",
                    f"--host={db_host}",
                    f"--username={self._config.db_username}",
                    f"--port={db_port}",
                    f"--dbname={self._config.db_name}",
                    *args,
                ]
                cmd_str = " ".join(shlex.quote(str(a)) for a in cmd)
                _LOGGER.info("[pg_restore] Run %s", cmd_str)
                subprocess.run(cmd, env=env, check=True)

            quoted_db_name = f'"{db_name}"'
            if terminate_other_clients:
                run_psql(
                    f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{db_name}';"
                )
            run_psql(f"DROP DATABASE IF EXISTS {quoted_db_name};")
            run_psql(f"CREATE DATABASE {quoted_db_name};")
            restore_args = ["--format=custom", "--clean", "--if-exists", "--no-owner"]
            if not restore_privileges:
                restore_args.append("--no-privileges")
            run_pg_restore(*restore_args, rel_dump_path)
            _LOGGER.info("[pg_restore] Finished restore")

    @staticmethod
    def __normalize_email_addr(addr: str | None) -> str:
        import email.utils

        if addr:
            old_addr = addr
            new_addr = email.utils.parseaddr(old_addr)[1]
            if new_addr != old_addr:
                _LOGGER.info("Parse '%s' as '%s'", old_addr, new_addr)
            return new_addr
        else:
            return ""

    def get_mail_config(self, from_addr: str | None) -> _mail_config.WsjRdpMailConfig:
        from_addr = self.__normalize_email_addr(from_addr)
        return self._config.mail_accounts[from_addr]

    def __get_mail_config(
        self,
        mail_config: _mail_config.WsjRdpMailConfig | None = None,
        from_addr: str | None = None,
    ) -> _mail_config.WsjRdpMailConfig:
        if mail_config is not None:
            if from_addr:
                raise ValueError("Only one of mail_config and email_from must be given")
            return mail_config
        else:
            from_addr = self.__normalize_email_addr(from_addr)
            return self._config.mail_accounts[from_addr]

    @_contextlib.contextmanager
    def mail_login(
        self,
        *,
        mail_config: _mail_config.WsjRdpMailConfig | None = None,
        from_addr: str | None = None,
        dry_run: bool | None = None,
    ) -> _typing.Iterator[_mail_client.MailClient]:
        from . import _mail_client

        def confirm_send_callback(
            config: _mail_config.WsjRdpMailConfig, message: _email_message.EmailMessage
        ) -> bool:
            prompt = (
                f"Do you want to send email messages in a PRODUCTION environment "
                f"via SMTP server {config.smtp_server}:{config.smtp_port}?"
            )
            self.require_approval_to_run_in_prod(
                prompt=prompt,
                cache_key="send_email_in_prod",
                cache_hint="send email messages",
            )
            return True

        _LOGGER.info("[ctx] mail_login with args")
        _LOGGER.info("[ctx]   mail_config: %s", mail_config)
        _LOGGER.info("[ctx]   from_addr: %s", from_addr)
        _LOGGER.info("[ctx]   dry_run: %s", dry_run)
        mail_config = self.__get_mail_config(
            mail_config=mail_config, from_addr=from_addr
        )
        dry_run_reasons = []
        if dry_run:
            dry_run_reasons.append("mail_login argument")
        dry_run = dry_run or self.dry_run_or_none or self.skip_email_or_none
        if self.dry_run:
            dry_run_reasons.append("ctx.dry_run")
        if self.skip_email:
            dry_run_reasons.append("ctx.skip_email")
        dry_run_suffix = f" ({', '.join(dry_run_reasons)})" if dry_run_reasons else ""
        _LOGGER.info(f"[ctx] =>")
        _LOGGER.info(f"[ctx]   mail_config: {mail_config}")
        _LOGGER.info(f"[ctx]   dry_run: {dry_run}{dry_run_suffix}")
        client = _mail_client.MailClient(
            config=mail_config,
            dry_run=dry_run,
            confirm_send_callback=confirm_send_callback,
        )
        with client:
            yield client

    @_contextlib.contextmanager
    def login_helpdesk(self) -> _typing.Iterator[_helpdesk.Helpdesk]:
        from . import _helpdesk

        helpdesk = _helpdesk.Helpdesk(
            url=self.config.helpdesk_url,
            username=self.config.helpdesk_username,
            password=self.config.helpdesk_password,
            fin_service_desk_id=self.config.helpdesk_fin_service_desk_id,
            fin_request_type_id=self.config.helpdesk_fin_request_type_id,
        )
        with helpdesk:
            yield helpdesk

    def load_batch_config_from_yaml(
        self,
        path: str | _pathlib.Path,
        /,
        *,
        name: str | None = None,
        query: _people_query.PeopleQuery | dict | None = None,
        where: _people_query.PeopleWhere | dict | str | None = None,
        jinja_extra_globals: dict | None = None,
    ) -> _batch.BatchConfig:
        from . import _batch

        batch_config = _batch.BatchConfig.from_yaml(
            path,
            name=name,
            query=query,
            where=where,
            jinja_extra_globals=jinja_extra_globals,
            dry_run=self.dry_run_or_none,
            skip_email=self.skip_email_or_none,
            skip_db_updates=self.skip_db_updates,
        )
        return batch_config

    def new_batch_config(
        self,
        /,
        *,
        name: str | None = None,
        config: dict | None = None,
        query: _people_query.PeopleQuery | dict | None = None,
        where: _people_query.PeopleWhere | dict | str | None = None,
        jinja_extra_globals: dict | None = None,
        updates: _collections_abc.Mapping | None = None,
    ) -> _batch.BatchConfig:
        from . import _batch

        batch_config = _batch.BatchConfig.from_dict(
            config or {},
            name=name,
            query=query,
            where=where,
            updates=updates,
            jinja_extra_globals=jinja_extra_globals,
            dry_run=self.dry_run_or_none,
            skip_email=self.skip_email_or_none,
            skip_db_updates=self.skip_db_updates,
        )
        return batch_config

    def __compute_batch_out_dir(
        self,
        prepared_batch: _batch.PreparedBatch,
        out_dir: _pathlib.Path | str | None = None,
        *,
        relative: bool = True,
        mkdir: bool = True,
    ) -> _pathlib.Path:
        if prepared_batch.out_dir:
            return prepared_batch.out_dir
        else:
            out_dir = _pathlib.Path(out_dir) if out_dir else self.out_dir
            out_dir_tpl = str(
                out_dir / (prepared_batch.name + "__{{ filename_suffix }}")
            ).replace("\\", "/")
            return self.make_out_path(out_dir_tpl, relative=relative, mkdir=mkdir)

    def send_mailing(
        self,
        prepared_batch: _batch.PreparedBatch,
        *,
        zip_eml: bool | None = None,
        dry_run: bool | None = None,
        silent_skip_email: bool | None = None,
    ) -> None:
        from . import _batch

        if dry_run is None:
            dry_run = self._dry_run
        _batch.write_data_and_send_mailing(
            self,
            prepared_batch,
            dry_run=dry_run,
            out_dir=self.out_dir,
            zip_eml=zip_eml,
            silent_skip_email=silent_skip_email,
        )

    def update_people_additional_info(
        self,
        updates: _collections_abc.Iterable[_collections_abc.Mapping],
        *,
        console_confirm: bool = False,
        dry_run: bool | None = None,
    ) -> None:
        from ._internal import update_additional_info

        update_additional_info.update_people_additional_info(
            self, updates, console_confirm=console_confirm, dry_run=dry_run
        )

    def load_people_dataframe(
        self,
        query: _people_query.PeopleQuery | None = None,
        where: str | _people_query.PeopleWhere | None = "",
    ) -> _pandas.DataFrame:
        from . import _people

        return _people.load_people_dataframe(
            conn=self.hitobito_psycopg_client(), query=query, where=where
        )

    def load_person_for_batch(
        self,
        batch_config: _batch.BatchConfig,
        /,
        *,
        extra_static_df_cols: dict[str, _typing.Any] | None = None,
        extra_mailing_bcc: str | _collections_abc.Iterable[str] | None = None,
        collection_date: _datetime.date | str | None = None,
        now: _datetime.datetime | _datetime.date | str | float | None = None,
        conn: _pg.PgConnectionLike | None = None,
    ) -> _person.Person:
        from ._models import person as _person

        df = self.load_person_dataframe_for_batch(
            batch_config,
            extra_static_df_cols=extra_static_df_cols,
            extra_mailing_bcc=extra_mailing_bcc,
            collection_date=collection_date,
            now=now,
            conn=conn,
        )
        return next(iter(_person.iter_people_dataframe(df)))

    def load_person_for_id(
        self,
        id: str | int,
        /,
        *,
        exclude_deregistered: bool = False,
        extra_static_df_cols: dict[str, _typing.Any] | None = None,
        extra_mailing_bcc: str | _collections_abc.Iterable[str] | None = None,
        collection_date: _datetime.date | str | None = None,
        now: _datetime.datetime | _datetime.date | str | float | None = None,
        conn: _pg.PgConnectionLike | None = None,
    ) -> _person.Person:
        from . import _batch, _people_query

        batch_config = _batch.BatchConfig(
            where=_people_query.PeopleWhere(
                id=id, exclude_deregistered=exclude_deregistered
            )
        )
        return self.load_person_for_batch(
            batch_config,
            extra_static_df_cols=extra_static_df_cols,
            extra_mailing_bcc=extra_mailing_bcc,
            collection_date=collection_date,
            now=now,
            conn=conn,
        )

    def load_person_dataframe_for_batch(
        self,
        batch_config: _batch.BatchConfig,
        /,
        *,
        extra_static_df_cols: dict[str, _typing.Any] | None = None,
        extra_mailing_bcc: str | _collections_abc.Iterable[str] | None = None,
        collection_date: _datetime.date | str | None = None,
        now: _datetime.datetime | _datetime.date | str | float | None = None,
        conn: _pg.PgConnectionLike | None = None,
    ) -> _pandas.DataFrame:
        import textwrap

        conn = self._to_connection(conn, read_only=True)

        if now is None:
            now = self.start_time
        df = batch_config.load_people_dataframe(
            ctx=self,
            conn=conn,
            extra_static_df_cols=extra_static_df_cols,
            extra_mailing_bcc=extra_mailing_bcc,
            collection_date=collection_date,
            log_resulting_data_frame=False,
            now=now,
        )
        if len(df) == 0:
            err_msg = "Query returned empty dataframe"
            self._logger.error(err_msg)
            raise RuntimeError(err_msg)
        elif len(df) != 1:
            err_msg = f"Query returned dataframe with {len(df)} rows, expected one row"
            self._logger.error(err_msg)
            self._logger.info(
                "Resulting pandas DataFrame:\n%s", textwrap.indent(str(df), "  ")
            )
            raise RuntimeError(err_msg)
        return df

    def load_people_and_prepare_batch(
        self,
        batch_config: _batch.BatchConfig,
        /,
        *,
        collection_date: _datetime.date | str | None = None,
        limit: int | None | _types.MissingType = _types.MISSING,
        out_dir: _pathlib.Path | str | None = None,
        extra_static_df_cols: dict[str, _typing.Any] | None = None,
        extra_mailing_bcc: str | _collections_abc.Iterable[str] | None = None,
        now: _datetime.datetime | _datetime.date | str | float | None = None,
        df_cb: _collections_abc.Callable[[_pandas.DataFrame], _pandas.DataFrame]
        | None = None,
        log_resulting_data_frame: bool | None = None,
        report_all_updates: bool | None = None,
    ) -> _batch.PreparedBatch:
        from . import _util

        now = _util.coalesce(now, batch_config.query.now, self.start_time)
        collection_date = _util.coalesce(
            collection_date, batch_config.query.collection_date
        )
        prepared_batch = batch_config.query_people_and_prepare_batch(
            ctx=self,
            limit=limit,
            collection_date=collection_date,
            out_dir=(_pathlib.Path(out_dir) if out_dir else self.out_dir),
            extra_static_df_cols=extra_static_df_cols,
            extra_mailing_bcc=extra_mailing_bcc,
            now=now,
            df_cb=df_cb,
            log_resulting_data_frame=log_resulting_data_frame,
            report_all_updates=report_all_updates,
        )
        if not out_dir:
            prepared_batch.out_dir = self.__compute_batch_out_dir(prepared_batch)
        return prepared_batch

    def _to_connection(
        self,
        conn: _pg.PgConnectionLike | None,
        /,
        *,
        read_only: bool | None = None,
        autocommit: bool | None = None,
    ) -> _psycopg.Connection:
        if conn is None:
            return self.hitobito_psycopg_connection(
                read_only=read_only, autocommit=autocommit
            )
        else:
            from . import _pg

            return _pg.to_connection(conn, read_only=read_only)

    def update_db_for_dataframe(
        self,
        df: _pandas.DataFrame,
        /,
        *,
        conn: _pg.PgConnectionLike | None = None,
        write_versions: bool | None = None,
        dry_run: bool | None = None,
        skip_db_updates: bool | None = None,
        now: _datetime.datetime | _datetime.date | str | float | None = None,
        report_all_updates: bool | None = None,
        person_updates_logged: bool = False,
    ) -> None:
        from . import _people

        if dry_run is None:
            dry_run = self.dry_run

        read_only = bool(False or dry_run or skip_db_updates)
        conn = self._to_connection(conn, read_only=read_only)

        with conn.cursor() as cursor:
            _people.update_postgres_db_for_dataframe(
                cursor,
                df,
                write_versions=write_versions,
                dry_run=dry_run,
                skip_db_updates=skip_db_updates,
                logger=self._logger,
                ctx=self,
                now=now,
                report_all_updates=report_all_updates,
                person_updates_logged=person_updates_logged,
            )

    def update_db_and_send_mailing(
        self,
        prepared_batch: _batch.PreparedBatch,
        *,
        conn: _pg.PgConnectionLike | None = None,
        zip_eml: bool | None = None,
        dry_run: bool | None = None,
        silent_skip_email: bool = False,
        report_all_updates: bool | None = None,
    ) -> None:
        if not prepared_batch.out_dir:
            prepared_batch.out_dir = self.__compute_batch_out_dir(prepared_batch)
        if dry_run is None:
            dry_run = self.dry_run
        prepared_batch.write_data(zip_eml=zip_eml, silent_skip_email=silent_skip_email)
        self.update_db_for_dataframe(
            prepared_batch.df,
            conn=conn,
            now=prepared_batch.now,
            dry_run=dry_run,
            skip_db_updates=prepared_batch.skip_db_updates,
            report_all_updates=report_all_updates,
            person_updates_logged=prepared_batch.person_updates_logged,
        )

        if skip_email_reasons := prepared_batch.get_skip_email_reasons(dry_run=dry_run):
            if not silent_skip_email:
                _LOGGER.info(f"No email ({', '.join(skip_email_reasons)})")
        else:
            with self.mail_login(
                from_addr=prepared_batch.from_addr, dry_run=dry_run
            ) as mail_client:
                prepared_batch.send(mail_client)
        prepared_batch.write_results()

    def render_template(
        self,
        template: str,
        *,
        extra_context: dict | None = None,
        extra_filters: dict[str, _collections_abc.Callable] | None = None,
    ) -> str:
        """Render *template*.

        Available variables:

        * ``filename_suffix`` - a string encoding :obj:`start_time`
          and :obj:`kind` (if in production), suitable as a filename
          suffix.
        * ``kind`` - context kind (:obj:`WsjRdpContextKind`)
        * ``is_production`` - `True` if production config, `False`
          otherwise
        * ``out_dir`` - :obj:`output_directory` (if already defined)
        * ``start_time`` - :obj:`start_time`

        Available extra filters:

        * ``strftime`` - calls :obj:`datetime.datetime.strftime`
        * ``isoformat`` - calls :obj:`datetime.datetime.isoformat`
        * ``to_ext`` - adds leading dot (``.``) if non-empty
        * ``omit_if_prod`` - replace with empty string (``""``) if in
          production
        * ``omit_unless_prod`` - replace with empty string (``""``)
          unless in production

        >>> prod = WsjRdpContextConfig(is_production=True)
        >>> dev = WsjRdpContextConfig(is_production=False)
        >>> import datetime as dt, zoneinfo as zi
        >>> now = dt.datetime(2025, 8, 15, 10, 30, 27, 1234, tzinfo=zi.ZoneInfo("Europe/Berlin"))
        >>> now.strftime("%Y%m%d-%H%M%S")
        '20250815-103027'

        >>> template = "data/my_out.{{ start_time | strftime('%Y%m%d-%H%M%S') }}{{ kind | omit_unless_prod | upper | to_ext }}"

        >>> prod_ctx = WsjRdpContext(prod, setup_logging=False, out_dir=".", start_time=now, parse_arguments=False)
        >>> prod_ctx.render_template(template)
        'data/my_out.20250815-103027.PROD'

        >>> dev_ctx = WsjRdpContext(dev, setup_logging=False, out_dir=".", start_time=now, parse_arguments=False)
        >>> dev_ctx.render_template(template)
        'data/my_out.20250815-103027'
        """
        from . import _util

        is_prod = self.is_production
        context = {
            "filename_suffix": self.filename_suffix,
            "is_production": is_prod,
            "kind": self.kind,
            "start_time": self._start_time,
            "start_time_for_filename": self.start_time_for_filename,
        }
        if out_dir := getattr(self, "out_dir", None):
            context["out_dir"] = out_dir
        filters = {
            "omit_unless_prod": lambda obj: obj if self.is_production else "",
            "omit_if_prod": lambda obj: "" if self.is_production else obj,
        }
        filters.update(extra_filters or {})
        return _util.render_template(
            template, context, extra_context=extra_context, extra_filters=filters
        )

    def print_progress_message(self, count, size, message, *, logger=_LOGGER) -> None:
        from . import _util

        _util.print_progress_message(count, size, message, logger=logger)


class _UnlimitedBufferingHandler(_logging_handlers.MemoryHandler):
    def __init__(self, target=None, flushOnClose: bool = True) -> None:
        super().__init__(
            10_000_000_000_000,
            flushLevel=_logging.CRITICAL + 10,
            target=target,
            flushOnClose=flushOnClose,
        )

    def shouldFlush(self, record) -> bool:
        return False


def _hitobito_api_tokens_from_config(
    config: _collections_abc.Mapping[str, _typing.Any],
) -> dict[str, str]:
    """The per-purpose Hitobito API tokens of a loaded config: every key
    ``hitobito_api_token_<purpose>`` with a valid purpose and a non-empty value.

    >>> _hitobito_api_tokens_from_config({
    ...     "hitobito_api_token_finance_import": "test-token",
    ...     "hitobito_api_token_empty": "",
    ...     "hitobito_api_token_Bad-Name": "test-token",
    ...     "hitobito_api_token": "test-fallback",
    ...     "hitobito_url": "https://hitobito.example",
    ... })
    {'finance_import': 'test-token'}
    """
    tokens: dict[str, str] = {}
    for key, value in config.items():
        if not isinstance(key, str) or not key.startswith(_HITOBITO_API_TOKEN_PREFIX):
            continue
        purpose = key.removeprefix(_HITOBITO_API_TOKEN_PREFIX)
        if not _HITOBITO_API_TOKEN_PURPOSE_RE.fullmatch(purpose):
            _LOGGER.warning("[config] Ignore %s: not a valid token purpose", key)
            continue
        if token := str(value or ""):
            tokens[purpose] = token
    return tokens


def _to_bool(name: str, value: bool | str) -> bool:
    if isinstance(value, bool):
        return value
    s_low = value.lower()
    if s_low in {"true", "t", "1", "yes"}:
        return True
    elif s_low in {"false", "f", "0", "no"}:
        return False
    else:
        raise ValueError(f"Invalid config {name}! Expected bool, got {value!r}")


def _config_entries(
    path: str | _pathlib.Path | _collections_abc.Iterable[str | _pathlib.Path] | None,
    *,
    env: _collections_abc.Mapping[str, str],
) -> list[str | _pathlib.Path]:
    """
    >>> _config_entries(None, env={"WSJRDP_SCRIPTS_CONFIG": "config-dev.yml:dir/x.yml"})
    ['config-dev.yml', 'dir/x.yml']
    >>> _config_entries(None, env={})
    ['config-dev.yml']
    >>> _config_entries("a.yml", env={"WSJRDP_SCRIPTS_CONFIG": "b.yml"})
    ['a.yml']
    """
    if path is None:
        if (env_val := env.get(_CONFIG_ENV_NAME)) is None:
            return ["config-dev.yml"]
        _LOGGER.info("[config] Use env %s=%s", _CONFIG_ENV_NAME, env_val)
        entries: list[str | _pathlib.Path] = [*env_val.split(":")]
    elif isinstance(path, (str, _pathlib.Path)):
        entries = [path]
    else:
        entries = list(path)
    if not entries or "" in entries:
        raise ValueError(f"Empty config file name in {entries!r}")
    return entries


def _config_file_candidates(
    entry: str | _pathlib.Path,
    *,
    config_dir: _pathlib.Path = _pathlib.Path("."),
    local_overrides: bool = True,
) -> list[_pathlib.Path]:
    """The files that can belong to one config entry; a later file wins.

    A bare file name is searched in all config directories.  A path with a
    directory part names exactly one file and ignores *config_dir*.  The
    string ``./config.yml`` has a directory part, but ``Path("./config.yml")``
    does not: :mod:`pathlib` drops the ``./``.

    ``<stem>.worktree<suffix>`` and then ``<stem>.local<suffix>`` are searched
    the same way, unless *entry* itself is such a file.
    """
    main_path = _pathlib.Path(entry)
    config_dirs = (
        [main_path.parent]
        if _os.path.dirname(entry)
        else [
            _pathlib.Path("~/.config/wsjrdp_scripts").expanduser(),
            config_dir / ".wsjrdp_scripts_local_config",
            config_dir,
        ]
    )
    names = [main_path.name]
    if local_overrides and not main_path.stem.endswith(_CONFIG_OVERRIDE_SUFFIXES):
        names += [
            f"{main_path.stem}{suffix}{main_path.suffix}"
            for suffix in _CONFIG_OVERRIDE_SUFFIXES
        ]
    return [directory / name for name in names for directory in config_dirs]


def _find_config_file_paths(
    entry: str | _pathlib.Path,
    *,
    config_dir: _pathlib.Path = _pathlib.Path("."),
    local_overrides: bool = True,
) -> list[_pathlib.Path]:
    """The existing files of one config entry, in the order to merge them.

    The override files are optional, the main file is not.
    """
    candidates = _config_file_candidates(
        entry, config_dir=config_dir, local_overrides=local_overrides
    )
    found = [path for path in candidates if path.is_file()]
    _LOGGER.info(
        "[config] Files for %s, a later file overrides the earlier ones:%s",
        entry,
        "".join(
            f"\n  {'read     ' if path in found else 'not found'}  {path}"
            for path in candidates
        ),
    )
    main_name = _pathlib.Path(entry).name
    if not any(path.name == main_name for path in found):
        raise FileNotFoundError(f"Config file {entry} not found")
    return found


def _load_config_entry(
    entry: str | _pathlib.Path,
    *,
    config_dir: _pathlib.Path = _pathlib.Path("."),
    local_overrides: bool = True,
) -> _collections_abc.Iterator[tuple[str, dict[str, _typing.Any]]]:
    """Load the files of one config entry as pairs of source and content.

    If no file of the entry sets ``is_production``, a production file name
    does.  So a production entry counts as production at any position of a
    list.
    """
    import yaml as _yaml

    is_production = None
    for path in _find_config_file_paths(
        entry, config_dir=config_dir, local_overrides=local_overrides
    ):
        with open(path, "r", encoding="utf-8") as f:
            content = _yaml.load(f, Loader=_yaml.FullLoader) or {}
        is_production = content.get("is_production", is_production)
        yield str(path), content
    name = _pathlib.Path(entry).name
    if is_production is None and name in ("config.yml", "config-prod.yml"):
        yield f"file name {name}", {"is_production": True}


def _merge_config(
    config: dict[str, _typing.Any], override: dict[str, _typing.Any], *, source: str
) -> None:
    """Merge *override* into *config* in place, but keep ``is_production: true``."""
    was_production = bool(config.get("is_production"))
    _merge_dicts(config, override)
    if was_production and not config.get("is_production"):
        _LOGGER.warning(
            "[config] Ignore is_production=%s from %s: is already true",
            override["is_production"],
            source,
        )
        config["is_production"] = True


def _merge_dicts(
    base: dict[str, _typing.Any], override: dict[str, _typing.Any]
) -> dict[str, _typing.Any]:
    """Recursively merge *override* into *base* in place; *override* wins.

    Nested dicts are merged, ``None`` deletes the key, any other value (lists
    included) replaces. Returns *base*.
    """
    for key, value in override.items():
        if value is None:
            base.pop(key, None)
        elif isinstance(value, dict):
            existing = base.get(key)
            base[key] = _merge_dicts(
                existing if isinstance(existing, dict) else {}, value
            )
        else:
            base[key] = value
    return base


_thread_local_ctx: _contextvars.ContextVar[
    _weakref.ReferenceType[WsjRdpContext] | None
] = _contextvars.ContextVar("_thread_local_ctx", default=None)


def get_thread_local_ctx() -> WsjRdpContext | None:
    if (ref := _thread_local_ctx.get()) is not None:
        return ref()
    else:
        return None


def set_thread_local_ctx(ctx: WsjRdpContext | None) -> _contextvars.Token:
    _LOGGER.debug(f"Set thread-local ctx to {ctx!r}")
    ref = _weakref.ref(ctx) if ctx is not None else None
    return _thread_local_ctx.set(ref)


def set_thread_local_ctx_if_not_set(ctx: WsjRdpContext | None) -> None:
    old = get_thread_local_ctx()
    if old is None:
        _LOGGER.debug(f"Set thread-local ctx to {ctx!r} (was not set)")
        ref = _weakref.ref(ctx) if ctx is not None else None
        _thread_local_ctx.set(ref)
    else:
        _LOGGER.debug(f"Keep thread-local ctx {old!r}")


def get_thread_local_ctx_or_raise() -> WsjRdpContext:
    if (ctx := get_thread_local_ctx()) is None:
        raise RuntimeError("No WsjRdpContext set in this thread-local context")
    return ctx
