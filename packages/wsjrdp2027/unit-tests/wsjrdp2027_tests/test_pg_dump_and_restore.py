from __future__ import annotations

import dataclasses
import gc
import os
import pathlib
import subprocess
import tempfile

import pytest
from wsjrdp2027._context import WsjRdpContext, WsjRdpContextConfig
from wsjrdp2027._internal.pg_dump_restore import DatabaseInUseError, _same_computer


# More than the buffer of a pipe
DUMP = b"0123456789abcdef" * 20_000

FAKE_PROGRAMS = {
    # docker exec -i <container> <command...>
    "docker": 'shift 3; echo docker >>calls; exec "$@"',
    "pg_dump": 'echo "pg_dump $PGPASSWORD $*" >>calls; cat source.dump; exit "${DUMP_EXIT:-0}"',
    "pg_restore": (
        'echo "pg_restore $PGPASSWORD $*" >>calls;'
        ' [ -z "$RESTORE_EXIT" ] || exit "$RESTORE_EXIT"; for last in "$@"; do :; done; [ -f "$last" ] || last=/dev/stdin;'
        ' echo "input $last" >>inputs; cat "$last" >restored'
    ),
    "psql": (
        'echo "psql $PGPASSWORD $*" >>calls; case "$*" in'
        ' *"count(*)"*) echo "${CLIENTS:-0}" ;; *"FROM pg_database"*) echo 1 ;; esac'
    ),
}


@pytest.fixture(autouse=True)
def fake_programs(tmp_path, monkeypatch):
    bin_path = tmp_path / "bin"
    bin_path.mkdir()
    for name, script in FAKE_PROGRAMS.items():
        path = bin_path / name
        path.write_text(f"#!/bin/sh\n{script}\n", encoding="utf-8")
        path.chmod(0o755)
    monkeypatch.setenv("PATH", str(bin_path), prepend=os.pathsep)
    monkeypatch.chdir(tmp_path)
    temp_path = tmp_path / "temp"
    temp_path.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temp_path))
    pathlib.Path("source.dump").write_bytes(DUMP)


@pytest.fixture(autouse=True)
def _delete_contexts():
    """A context logs when it is deleted, which must not be during other tests."""
    yield
    gc.collect()


def _context(name: str, **kwargs) -> WsjRdpContext:
    config = WsjRdpContextConfig(
        use_ssh_tunnel=False,
        db_host=f"{name}-host",
        db_port=5432,
        db_username=f"{name}-user",
        db_password=f"{name}-password",
        db_name=f"{name}-db",
        **kwargs,
    )
    return WsjRdpContext(config, parse_arguments=False, setup_logging=False)


def _dump_and_restore(
    *,
    container: str = "",
    target_is_production: bool = False,
    dump_path: str | None = "test.dump",
    **kwargs,
) -> None:
    source = _context("source", is_production=False, db_container=container)
    target = _context("target", is_production=target_is_production)
    source.pg_dump_and_restore(target, dump_path=dump_path, **kwargs)


def _calls() -> str:
    path = pathlib.Path("calls")
    return path.read_text(encoding="utf-8") if path.exists() else ""


@pytest.mark.parametrize("container", ["", "c"])
def test_dump_goes_to_the_file_and_to_the_restore(container):
    _dump_and_restore(container=container)
    assert pathlib.Path("test.dump").read_bytes() == DUMP
    assert pathlib.Path("restored").read_bytes() == DUMP
    assert pathlib.Path("test.dump").stat().st_mode & 0o777 == 0o600
    assert ("docker" in _calls()) is bool(container)
    assert "RENAME TO" in _calls()


def test_without_a_file():
    before = set(os.listdir())
    _dump_and_restore(dump_path=None)
    assert pathlib.Path("restored").read_bytes() == DUMP
    assert set(os.listdir()) - before == {"calls", "inputs", "restored"}
    assert "RENAME TO" in _calls()


def _restore_input() -> str:
    return pathlib.Path("inputs").read_text(encoding="utf-8").split()[1]


REMOTE = {"use_ssh_tunnel": True, "ssh_host": "ssh.example"}


@pytest.mark.parametrize(
    "source, target, expected",
    [
        ({}, {}, True),
        ({"db_name": "a"}, {"db_name": "b"}, True),
        ({"db_host": "localhost"}, {"db_host": "127.0.0.1"}, True),
        ({"db_host": "a"}, {"db_host": "b"}, False),
        ({"db_port": 5432}, {"db_port": 15432}, True),
        ({"db_container": "c", "db_host": "a"}, {}, True),
        (REMOTE, {}, False),
        (REMOTE | {"db_container": "c"}, {}, False),
        (REMOTE | {"db_container": "c"}, REMOTE, True),
        (REMOTE, REMOTE | {"ssh_host": "other.example"}, False),
        (REMOTE | {"db_use_ssh_tunnel": False}, {}, True),
        (REMOTE | {"db_use_ssh_tunnel": False, "db_container": "c"}, {}, False),
    ],
)
def test_same_computer(source, target, expected):
    config = WsjRdpContextConfig(
        is_production=False, use_ssh_tunnel=False, db_host="localhost", db_port=5432
    )
    source_config = dataclasses.replace(config, **source)
    target_config = dataclasses.replace(config, **target)
    assert _same_computer(source_config, target_config) is expected


@pytest.mark.parametrize(
    "target_host, stream, is_streamed",
    [
        ("other-host", None, True),
        ("source-host", None, False),
        ("other-host", False, False),
        ("source-host", True, True),
    ],
)
def test_stream_depends_on_the_computers(target_host, stream, is_streamed):
    source = _context("source", is_production=False)
    target = _context("target", is_production=False)
    config = dataclasses.replace(target.config, db_host=target_host)
    target = WsjRdpContext(config, parse_arguments=False, setup_logging=False)
    source.pg_dump_and_restore(target, stream=stream)
    assert (_restore_input() == "/dev/stdin") is is_streamed
    assert pathlib.Path("restored").read_bytes() == DUMP


def test_no_stream_restores_the_file():
    _dump_and_restore(stream=False)
    assert _restore_input() == str(pathlib.Path("test.dump").resolve())
    assert pathlib.Path("restored").read_bytes() == DUMP
    assert pathlib.Path("test.dump").read_bytes() == DUMP
    assert "RENAME TO" in _calls()


@pytest.mark.parametrize("restore_exit", ["", "4"])
def test_no_stream_without_a_file_uses_a_temporary_file(monkeypatch, restore_exit):
    monkeypatch.setenv("RESTORE_EXIT", restore_exit)
    if restore_exit:
        with pytest.raises(subprocess.CalledProcessError):
            _dump_and_restore(stream=False, dump_path=None)
    else:
        _dump_and_restore(stream=False, dump_path=None)
        assert _restore_input().startswith(tempfile.gettempdir())
        assert pathlib.Path("restored").read_bytes() == DUMP
    assert os.listdir(tempfile.gettempdir()) == []


@pytest.mark.parametrize("dump_path", ["test.dump", None])
def test_no_stream_failed_dump_starts_no_restore(monkeypatch, dump_path):
    monkeypatch.setenv("DUMP_EXIT", "3")
    with pytest.raises(subprocess.CalledProcessError):
        _dump_and_restore(stream=False, dump_path=dump_path)
    assert "pg_restore" not in _calls()
    assert not pathlib.Path("test.dump").exists()


def test_failed_dump_without_a_file(monkeypatch):
    monkeypatch.setenv("DUMP_EXIT", "3")
    with pytest.raises(subprocess.CalledProcessError):
        _dump_and_restore(dump_path=None)
    assert "RENAME TO" not in _calls()


def test_each_program_uses_its_own_database():
    _dump_and_restore(compress="zstd:1")
    for call in _calls().splitlines():
        name = "source" if call.startswith("pg_dump") else "target"
        assert f" {name}-password " in call
        assert f"--username={name}-user" in call
    assert "--compress=zstd:1" in _calls()


@pytest.mark.parametrize("container", ["", "c"])
def test_failed_dump_does_not_replace_the_database(monkeypatch, container):
    monkeypatch.setenv("DUMP_EXIT", "3")
    with pytest.raises(subprocess.CalledProcessError) as error:
        _dump_and_restore(container=container)
    assert error.value.returncode == 3
    assert "RENAME TO" not in _calls()
    assert "DROP DATABASE" in _calls().splitlines()[-1]
    assert not pathlib.Path("test.dump").exists()


def test_failed_restore_keeps_the_complete_dump(monkeypatch):
    monkeypatch.setenv("RESTORE_EXIT", "4")
    with pytest.raises(subprocess.CalledProcessError) as error:
        _dump_and_restore()
    assert error.value.returncode == 4
    assert "RENAME TO" not in _calls()
    assert "DROP DATABASE" in _calls().splitlines()[-1]
    assert pathlib.Path("test.dump").read_bytes() == DUMP


def test_connected_clients_stop_it_before_the_dump(monkeypatch):
    monkeypatch.setenv("CLIENTS", "1")
    with pytest.raises(DatabaseInUseError):
        _dump_and_restore(terminate_other_clients=False)
    assert "pg_dump" not in _calls()


def test_production_is_refused_as_target():
    with pytest.raises(RuntimeError, match="restore_into_production"):
        _dump_and_restore(target_is_production=True)
    assert _calls() == ""
