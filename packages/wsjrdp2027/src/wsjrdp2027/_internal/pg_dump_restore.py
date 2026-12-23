"""Dump and restore the Hitobito database with the PostgreSQL programs."""

from __future__ import annotations

import collections.abc as _collections_abc
import contextlib as _contextlib
import datetime as _datetime
import logging as _logging
import os as _os
import pathlib as _pathlib
import queue as _queue
import re as _re
import shlex as _shlex
import subprocess as _subprocess
import tempfile as _tempfile
import threading as _threading
import typing as _typing


if _typing.TYPE_CHECKING:
    from .._context import WsjRdpContextConfig


__all__ = [
    "DEFAULT_COMPRESS",
    "DatabaseInUseError",
    "PgDumpFormat",
    "container_command",
    "pg_dump",
    "pg_dump_and_restore",
    "pg_restore",
]


_LOGGER = _logging.getLogger(__name__)

PgDumpFormat = _typing.Literal[
    "p", "plain", "c", "custom", "d", "directory", "t", "tar"
]

DEFAULT_COMPRESS = "zstd:6"

_MAX_NAME_LENGTH = 63
_SWAP_ATTEMPTS = 3
_CHUNK_SIZE = 64 * 1024


def pg_dump(
    config: WsjRdpContextConfig,
    *,
    dump_path: str | _pathlib.Path,
    format: PgDumpFormat = "plain",
    column_inserts: bool = False,
    compress: str | None = None,
) -> None:
    """Dump the database of *config* to *dump_path*.

    With ``config.db_container``, pg_dump runs in that container. Then only
    the compressed dump goes through SSH. The directory format cannot be
    streamed, so it always uses the database connection.

    *compress* is a value for ``pg_dump --compress``, for example ``zstd:9``.
    The default is ``zstd:6`` for the formats custom and directory, and no
    compression for the others.

    *dump_path* changes only after a successful dump. Only the user can read
    the dump.
    """
    dump_path = _pathlib.Path(dump_path).resolve()
    is_directory = format in ("d", "directory")
    if is_directory and dump_path.exists():
        raise FileExistsError(f"The directory exists already: {dump_path}")

    args = _pg_dump_args(
        config, format=format, column_inserts=column_inserts, compress=compress
    )
    if is_directory:
        with _temporary_path(dump_path) as tmp_path, _db_address(config) as address:
            command = _connection_command(config, args, address)
            command.append(f"--file={tmp_path}")
            _subprocess.run(command, env=_password_env(config), check=True)
            _finish_dump(tmp_path, dump_path)
    else:
        _dump_to_file(config, args, dump_path)


def pg_dump_and_restore(
    source: WsjRdpContextConfig,
    target: WsjRdpContextConfig,
    *,
    dump_path: str | _pathlib.Path | None = None,
    stream: bool | None = None,
    compress: str | None = None,
    restore_into_production: bool = False,
    terminate_other_clients: bool = True,
    restore_privileges: bool | None = None,
) -> None:
    """Replace the database of *target* with a dump of the one of *source*.

    With *stream*, the restore starts while pg_dump still runs. A slow restore
    does not slow down pg_dump: the dump waits in memory. Without *stream*, the
    restore starts after the complete dump. The default is to stream only
    between different computers: on one computer, both slow down each other.

    With *dump_path*, the dump is kept in this file. The file is complete even
    if the restore fails. Without it, a dump that is not streamed goes into a
    temporary file, which is always deleted.

    The other arguments are those of :func:`pg_dump` and :func:`pg_restore`.
    """
    if dump_path is not None:
        dump_path = _pathlib.Path(dump_path).resolve()
    args = _pg_dump_args(
        source, format="custom", column_inserts=False, compress=compress
    )
    privileges = _restore_privileges(target, restore_privileges)
    if stream is None:
        stream = not _same_computer(source, target)
        _LOGGER.info(
            "[pg_restore] Source and target are on %s: %s",
            "different computers" if stream else "the same computer",
            "restore during the dump" if stream else "restore after the dump",
        )
    with _replaced_database(
        target,
        restore_into_production=restore_into_production,
        terminate_other_clients=terminate_other_clients,
    ) as (server, new):
        if stream:
            with server.pg_restore_process(new, privileges=privileges) as restore:
                _stream_dump(source, args, restore, dump_path)
        else:
            with _tempfile.TemporaryDirectory(prefix="wsjrdp-dump-") as tmp_dir:
                path = dump_path or _pathlib.Path(tmp_dir) / "database.dump"
                _dump_to_file(source, args, path)
                server.pg_restore(new, path, privileges=privileges)


def _same_computer(source: WsjRdpContextConfig, target: WsjRdpContextConfig) -> bool:
    """Whether both databases run on one computer, as far as the configs show."""
    # pg_dump can run in the container, pg_restore always uses a connection
    if source.db_container:
        source_computer = _computer(source, "localhost", uses_ssh=source.use_ssh_tunnel)
    else:
        source_computer = _computer(
            source, source.db_host, uses_ssh=source.needs_db_ssh_tunnel
        )
    return source_computer == _computer(
        target, target.db_host, uses_ssh=target.needs_db_ssh_tunnel
    )


def _computer(
    config: WsjRdpContextConfig, db_host: str, *, uses_ssh: bool
) -> tuple[str, str]:
    is_local = db_host in ("localhost", "127.0.0.1", "::1")
    return (config.ssh_host if uses_ssh else "", "localhost" if is_local else db_host)


def _dump_to_file(
    config: WsjRdpContextConfig, args: list[str], path: _pathlib.Path
) -> None:
    with _dump_file(path) as f, _pg_dump_process(config, args) as process:
        _copy_output(process, f.write)


def _stream_dump(
    config: WsjRdpContextConfig,
    args: list[str],
    restore: _subprocess.Popen[bytes],
    dump_path: _pathlib.Path | None,
) -> None:
    """Pass the dump to the process *restore*, and to *dump_path* if given."""
    with _Feeder(restore) as feeder:
        if dump_path is None:
            with _pg_dump_process(config, args) as dump:
                _copy_output(dump, feeder.put)
        else:
            with _dump_file(dump_path) as f, _pg_dump_process(config, args) as dump:
                _copy_output(dump, f.write, feeder.put)
        feeder.finish()
        _check_exit_code(restore)


class _Feeder:
    """Writes chunks to the stdin of a process, in a thread of its own."""

    def __init__(self, process: _subprocess.Popen[bytes]) -> None:
        self._process = process
        self._chunks: _queue.SimpleQueue[bytes | None] = _queue.SimpleQueue()
        self._thread = _threading.Thread(target=self._run, daemon=True)

    def __enter__(self) -> _typing.Self:
        self._thread.start()
        return self

    def __exit__(self, exc_type: type[BaseException] | None, *_: object) -> None:
        if exc_type is not None:
            # Before the end of the input: the process must not see it as success
            self._process.kill()
        self.finish()

    def put(self, chunk: bytes) -> None:
        self._chunks.put(chunk)

    def finish(self) -> None:
        """Close stdin after all chunks."""
        self._chunks.put(None)
        self._thread.join()

    def _run(self) -> None:
        assert self._process.stdin is not None
        # The process can end early. Its exit code shows if this is an error
        with _contextlib.suppress(BrokenPipeError), self._process.stdin as stdin:
            while (chunk := self._chunks.get()) is not None:
                stdin.write(chunk)


@_contextlib.contextmanager
def _running(
    command: list[str],
    *,
    env: dict[str, str] | None = None,
    stdin: int | None = None,
    stdout: int | None = None,
) -> _typing.Generator[_subprocess.Popen[bytes]]:
    """Start a process. It is killed after an error in the ``with`` block."""
    with _subprocess.Popen(command, env=env, stdin=stdin, stdout=stdout) as process:
        try:
            yield process
        except BaseException:
            process.kill()
            raise


@_contextlib.contextmanager
def _pg_dump_process(
    config: WsjRdpContextConfig, args: list[str]
) -> _typing.Generator[_subprocess.Popen[bytes]]:
    """Run pg_dump, in the container if there is one. The dump is its stdout."""
    if config.db_container:
        _LOGGER.info(
            "[pg_dump] Run in container %s%s: %s",
            config.db_container,
            " on the SSH server" if config.use_ssh_tunnel else "",
            _shlex.join(args),
        )
        with _running(
            container_command(config, args),
            stdin=_subprocess.PIPE,
            stdout=_subprocess.PIPE,
        ) as process:
            assert process.stdin is not None
            # A command that fails at once does not read the password
            with _contextlib.suppress(BrokenPipeError), process.stdin as stdin:
                stdin.write(f"{config.db_password}\n".encode())
            yield process
    else:
        with (
            _db_address(config) as address,
            _running(
                _connection_command(config, args, address),
                env=_password_env(config),
                stdout=_subprocess.PIPE,
            ) as process,
        ):
            yield process


def _connection_command(
    config: WsjRdpContextConfig, args: list[str], address: tuple[str, int]
) -> list[str]:
    host, port = address
    command = [*args, f"--host={host}", f"--port={port}"]
    _LOGGER.info(
        "[pg_dump] Run %s (passing db_password in env PGPASSWORD)",
        _shlex.join(command),
    )
    return command


def _password_env(config: WsjRdpContextConfig) -> dict[str, str]:
    return {**_os.environ, "PGPASSWORD": config.db_password}


def _copy_output(
    process: _subprocess.Popen[bytes],
    *writers: _collections_abc.Callable[[bytes], object],
) -> None:
    """Pass the complete stdout to all *writers*. Raises if the process fails."""
    assert process.stdout is not None
    while chunk := process.stdout.read(_CHUNK_SIZE):
        for write in writers:
            write(chunk)
    _check_exit_code(process)


def _check_exit_code(process: _subprocess.Popen[bytes]) -> None:
    if returncode := process.wait():
        raise _subprocess.CalledProcessError(returncode, process.args)


@_contextlib.contextmanager
def _dump_file(path: _pathlib.Path) -> _typing.Generator[_typing.BinaryIO]:
    """A new file that gets the name *path* only without an error."""
    with _temporary_path(path) as tmp_path:
        with open(tmp_path, "wb") as f:
            yield f
        _finish_dump(tmp_path, path)


def _finish_dump(tmp_path: _pathlib.Path, dump_path: _pathlib.Path) -> None:
    """Protect the complete dump and give it its name."""
    import humanfriendly as _humanfriendly

    tmp_path.chmod(0o700 if tmp_path.is_dir() else 0o600)
    tmp_path.replace(dump_path)
    size = _size(dump_path)
    _LOGGER.info(
        "[pg_dump] Wrote %s (%s / %s bytes)",
        dump_path.relative_to(_pathlib.Path.cwd(), walk_up=True),
        _humanfriendly.format_size(size, binary=True),
        size,
    )


def container_command(
    config: WsjRdpContextConfig, args: _typing.Sequence[str]
) -> list[str]:
    """The command that runs *args* in the container ``config.db_container``.

    It reads the database password as the first line from stdin, so the
    password is in no process list.
    """
    read_password = "IFS= read -r PGPASSWORD; export PGPASSWORD; exec "
    command = ["sudo", "-n"] if config.db_container_use_sudo else []
    command += ["docker", "exec", "-i", config.db_container]
    command += ["sh", "-c", read_password + _shlex.join(args)]
    if not config.use_ssh_tunnel:
        return command
    return [
        "ssh",
        "-T",
        "-p",
        str(config.ssh_port),
        "-i",
        _os.path.expanduser(config.ssh_private_key),
        "-o",
        "IdentitiesOnly=yes",
        f"{config.ssh_username}@{config.ssh_host}",
        _shlex.join(command),
    ]


def _pg_dump_args(
    config: WsjRdpContextConfig,
    *,
    format: PgDumpFormat,
    column_inserts: bool,
    compress: str | None,
) -> list[str]:
    if compress is None and format in ("c", "custom", "d", "directory"):
        compress = DEFAULT_COMPRESS
    args = [
        "pg_dump",
        "--no-password",
        f"--username={config.db_username}",
        f"--dbname={config.db_name}",
        f"--format={format}",
    ]
    if compress is not None:
        args.append(f"--compress={compress}")
    if column_inserts:
        args.append("--column-inserts")
    return args


@_contextlib.contextmanager
def _temporary_path(path: _pathlib.Path) -> _typing.Generator[_pathlib.Path]:
    """A path on the same file system, in a directory only for the user.

    The directory is deleted at the end, also after an error.
    """
    with _tempfile.TemporaryDirectory(
        dir=path.parent, prefix=f".{path.name}.", suffix=".tmp"
    ) as tmp_dir:
        yield _pathlib.Path(tmp_dir) / path.name


def _size(path: _pathlib.Path) -> int:
    files = path.rglob("*") if path.is_dir() else [path]
    return sum(f.stat().st_size for f in files)


class DatabaseInUseError(RuntimeError):
    """Other clients are connected to the database that is to be replaced."""


def pg_restore(
    config: WsjRdpContextConfig,
    *,
    dump_path: str | _pathlib.Path,
    restore_into_production: bool = False,
    terminate_other_clients: bool = True,
    restore_privileges: bool | None = None,
) -> None:
    """Replace the database of *config* with the content of *dump_path*.

    The dump goes into a temporary database first. Only after a successful
    restore, this database takes the name of the current one, and the current
    one is deleted. After an error, the temporary database is deleted and the
    current one stays as it was.

    Other clients can use the current database during the restore. They must
    be gone when the databases change their names. By default, their connections
    are closed at that time. Without *terminate_other_clients*, a connected
    client is an error before the restore starts.
    """
    with _replaced_database(
        config,
        restore_into_production=restore_into_production,
        terminate_other_clients=terminate_other_clients,
    ) as (server, new):
        server.pg_restore(
            new,
            _pathlib.Path(dump_path).resolve(),
            privileges=_restore_privileges(config, restore_privileges),
        )


def _is_production(config: WsjRdpContextConfig) -> bool:
    return config.is_production or config.db_name in ["hitobito_production"]


def _restore_privileges(config: WsjRdpContextConfig, wanted: bool | None) -> bool:
    # Roles referenced by GRANTs (e.g. 'logistic') usually only exist in production
    return _is_production(config) if wanted is None else wanted


@_contextlib.contextmanager
def _replaced_database(
    config: WsjRdpContextConfig,
    *,
    restore_into_production: bool,
    terminate_other_clients: bool,
) -> _typing.Generator[tuple[_Server, str]]:
    """The server and an empty database that is to be filled.

    After the ``with`` block, it replaces the database of *config*. After an
    error in the block, it is deleted.
    """
    name = config.db_name
    # By default we do not restore into a production database
    if _is_production(config) and not restore_into_production:
        raise RuntimeError(
            "No restore into a production config unless 'restore_into_production' is True"
        )

    now = _datetime.datetime.now()
    new = _temporary_name(name, now, "n")
    old = _temporary_name(name, now, "o")
    with _db_address(config) as (host, port):
        server = _Server(config, host, port)
        if not terminate_other_clients:
            _require_no_clients(server, name)
        _warn_about_temporary_databases(server, name)
        server.psql(f"CREATE DATABASE {_quote(new)}")
        try:
            yield server, new
            _swap(
                server,
                name,
                new=new,
                old=old,
                terminate_other_clients=terminate_other_clients,
            )
        except BaseException:
            _LOGGER.error("[pg_restore] Failed, %s is unchanged", name)
            _drop(server, new)
            raise
        _drop(server, old)
    _LOGGER.info("[pg_restore] Finished restore into %s", name)


class _Server:
    """Runs the PostgreSQL client programs against one server."""

    def __init__(self, config: WsjRdpContextConfig, host: str, port: int) -> None:
        self._connection = [
            f"--host={host}",
            f"--port={port}",
            f"--username={config.db_username}",
            "--no-password",
        ]
        self._env = _password_env(config)

    def psql(self, *statements: str) -> str:
        """Run SQL in the database ``postgres`` and return the output."""
        options = ["-X", "--quiet", "--no-align", "--tuples-only"]
        options += ["--set=ON_ERROR_STOP=1", "--dbname=postgres"]
        statements = ("SET client_min_messages = warning", *statements)
        commands = [f"--command={statement}" for statement in statements]
        return self._run("psql", *options, *commands, stdout=_subprocess.PIPE)

    def pg_restore(
        self, db_name: str, dump_path: _pathlib.Path, *, privileges: bool
    ) -> None:
        self._run("pg_restore", *_pg_restore_args(db_name, privileges), str(dump_path))

    def pg_restore_process(
        self, db_name: str, *, privileges: bool
    ) -> _contextlib.AbstractContextManager[_subprocess.Popen[bytes]]:
        """Run pg_restore with a dump from its stdin."""
        command = self._command("pg_restore", *_pg_restore_args(db_name, privileges))
        return _running(command, env=self._env, stdin=_subprocess.PIPE)

    def _run(self, program: str, *args: str, stdout: int | None = None) -> str:
        process = _subprocess.run(
            self._command(program, *args),
            env=self._env,
            stdout=stdout,
            text=True,
            check=True,
        )
        return process.stdout or ""

    def _command(self, program: str, *args: str) -> list[str]:
        command = [program, *self._connection, *args]
        _LOGGER.info(
            "[pg_restore] Run %s (passing db_password in env PGPASSWORD)",
            _shlex.join(command),
        )
        return command


def _pg_restore_args(db_name: str, privileges: bool) -> list[str]:
    args = [f"--dbname={db_name}", "--format=custom"]
    args += ["--clean", "--if-exists", "--no-owner"]
    if not privileges:
        args.append("--no-privileges")
    return args


def _temporary_name(name: str, now: _datetime.datetime, suffix: str) -> str:
    """
    >>> _temporary_name("my_db", _datetime.datetime(2027, 7, 30, 9, 5, 1), "n")
    'my_db_270730T090501n'
    >>> len(_temporary_name("x" * 60, _datetime.datetime(2027, 7, 30), "n"))
    63
    """
    ending = f"_{now:%y%m%dT%H%M%S}{suffix}"
    return name[: _MAX_NAME_LENGTH - len(ending)] + ending


def _warn_about_temporary_databases(server: _Server, name: str) -> None:
    """They belong to a restore that is running or was killed."""
    prefix = name[: _MAX_NAME_LENGTH - len("_yymmddTHHMMSSn")]
    pattern = _re.compile(_re.escape(prefix) + r"_\d{6}T\d{6}[no]")
    for other in server.psql("SELECT datname FROM pg_database").splitlines():
        if pattern.fullmatch(other):
            _LOGGER.warning(
                "[pg_restore] Found the temporary database %s."
                " Delete it if no other restore is running.",
                other,
            )


def _require_no_clients(server: _Server, name: str) -> None:
    count = int(
        server.psql(
            "SELECT count(*) FROM pg_stat_activity"
            f" WHERE datname = {_literal(name)} AND backend_type = 'client backend'"
        )
    )
    if count:
        raise DatabaseInUseError(
            f"Other clients are connected to {name}: {count}."
            " Stop them or let the restore terminate their connections."
        )


def _swap(
    server: _Server, name: str, *, new: str, old: str, terminate_other_clients: bool
) -> None:
    """Give *new* the name *name*. A current database gets the name *old*."""
    exists = server.psql(
        f"SELECT 1 FROM pg_database WHERE datname = {_literal(name)}"
    ).strip()
    statements: list[str] = []
    if exists and terminate_other_clients:
        statements.append(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            f" WHERE datname = {_literal(name)}"
        )
    renames = [(name, old)] if exists else []
    renames.append((new, name))
    statements.append(f"BEGIN; {_rename_statements(renames)} COMMIT;")

    # A client can connect again between the termination and the rename
    attempts = _SWAP_ATTEMPTS if terminate_other_clients else 1
    for attempt in range(1, attempts + 1):
        try:
            server.psql(*statements)
            return
        except _subprocess.CalledProcessError:
            if attempt == attempts:
                raise
            _LOGGER.warning("[pg_restore] Could not rename the databases, try again")


def _rename_statements(renames: _collections_abc.Iterable[tuple[str, str]]) -> str:
    return " ".join(
        f"ALTER DATABASE {_quote(a)} RENAME TO {_quote(b)};" for a, b in renames
    )


def _drop(server: _Server, name: str) -> None:
    """Delete a temporary database. A failure is only a warning."""
    try:
        server.psql(f"DROP DATABASE IF EXISTS {_quote(name)} WITH (FORCE)")
    except _subprocess.CalledProcessError:
        _LOGGER.warning("[pg_restore] Could not delete the database %s", name)


def _quote(identifier: str) -> str:
    """
    >>> print(_quote('my"db'))
    "my""db"
    """
    return '"' + identifier.replace('"', '""') + '"'


def _literal(value: str) -> str:
    """
    >>> print(_literal("it's"))
    'it''s'
    """
    return "'" + value.replace("'", "''") + "'"


@_contextlib.contextmanager
def _db_address(config: WsjRdpContextConfig) -> _typing.Generator[tuple[str, int]]:
    """Host and port of the database, through an SSH tunnel if configured."""
    from .. import _ssh_tunnel

    if not config.needs_db_ssh_tunnel:
        yield config.db_host, config.db_port
        return
    tunnel_config = config.as_ssh_tunnel_config(remote_bind_address="db")
    with _ssh_tunnel.SSHTunnel(tunnel_config) as tunnel:
        _LOGGER.info("[db] Use SSH tunnel:\n%s", tunnel)
        yield tunnel.local_bind_host, tunnel.local_bind_port
