from __future__ import annotations

import datetime
import os
import pathlib
import subprocess
import zoneinfo

import pytest
import time_machine
from wsjrdp2027._context import WsjRdpContext, WsjRdpContextConfig
from wsjrdp2027._internal.pg_dump_restore import DatabaseInUseError


# Both programs append one line per call to the file "calls".
FAKE_PSQL = r"""
echo "psql $*" | tr '\n' ' ' >>calls; echo >>calls
case "$*" in
  *"SELECT datname"*) printf '%s\n' test-db $FAKE_DATABASES ;;
  *"count(*)"*) echo "${FAKE_CLIENTS:-0}" ;;
  *"FROM pg_database"*) [ -n "$FAKE_NO_DATABASE" ] || echo 1 ;;
  *"RENAME TO"*)
    echo x >>renames
    [ "$(wc -l <renames)" -gt "${FAKE_RENAME_FAILURES:-0}" ] || exit 1 ;;
esac
"""
FAKE_PG_RESTORE = r"""
echo "pg_restore $*" >>calls
exit "${FAKE_EXIT_CODE:-0}"
"""

NOW = datetime.datetime(2027, 7, 30, 9, 5, 1, tzinfo=zoneinfo.ZoneInfo("Europe/Berlin"))
DROP_NEW = 'DROP DATABASE IF EXISTS "test-db_270730T090501n" WITH (FORCE)'
DROP_OLD = 'DROP DATABASE IF EXISTS "test-db_270730T090501o" WITH (FORCE)'
SWAP = (
    'BEGIN; ALTER DATABASE "test-db" RENAME TO "test-db_270730T090501o";'
    ' ALTER DATABASE "test-db_270730T090501n" RENAME TO "test-db"; COMMIT;'
)


@pytest.fixture(autouse=True)
def fake_programs(tmp_path, monkeypatch):
    bin_path = tmp_path / "bin"
    bin_path.mkdir()
    for name, script in {"psql": FAKE_PSQL, "pg_restore": FAKE_PG_RESTORE}.items():
        path = bin_path / name
        path.write_text(f"#!/bin/sh{script}", encoding="utf-8")
        path.chmod(0o755)
    monkeypatch.setenv("PATH", str(bin_path), prepend=os.pathsep)
    monkeypatch.chdir(tmp_path)
    # time_machine also sets the local time zone to the one of NOW
    with time_machine.travel(NOW, tick=False):
        yield


def _restore(
    *, db_name: str = "test-db", is_production: bool = False, **kwargs
) -> None:
    config = WsjRdpContextConfig(
        is_production=is_production,
        use_ssh_tunnel=False,
        db_host="localhost",
        db_port=5432,
        db_username="test-user",
        db_password="test-password",
        db_name=db_name,
    )
    ctx = WsjRdpContext(config, parse_arguments=False, setup_logging=False)
    ctx.pg_restore(dump_path="test.dump", **kwargs)


def _calls() -> list[str]:
    path = pathlib.Path("calls")
    return path.read_text(encoding="utf-8").splitlines() if path.exists() else []


def _index(text: str) -> int:
    [index] = [i for i, call in enumerate(_calls()) if text in call]
    return index


def test_restore_then_swap_then_delete():
    _restore()
    create = _index('CREATE DATABASE "test-db_270730T090501n"')
    restore = _index("--dbname=test-db_270730T090501n")
    assert create < restore < _index(SWAP) < _index(DROP_OLD)
    assert _calls()[restore].startswith("pg_restore ")
    assert "test-password" not in "".join(_calls())


def test_clients_are_terminated_only_after_the_restore():
    _restore()
    terminate = _index("pg_terminate_backend")
    assert _index("pg_restore ") < terminate == _index(SWAP)


def test_connected_clients_stop_the_restore_at_the_start(monkeypatch):
    monkeypatch.setenv("FAKE_CLIENTS", "2")
    with pytest.raises(DatabaseInUseError, match="connected to test-db: 2"):
        _restore(terminate_other_clients=False)
    assert len(_calls()) == 1


def test_no_connection_is_terminated_if_not_wanted():
    _restore(terminate_other_clients=False)
    assert "pg_terminate_backend" not in "".join(_calls())
    assert _index(SWAP)


def test_failed_restore_keeps_the_database(monkeypatch):
    monkeypatch.setenv("FAKE_EXIT_CODE", "1")
    with pytest.raises(subprocess.CalledProcessError):
        _restore()
    assert "RENAME" not in "".join(_calls())
    assert "pg_terminate_backend" not in "".join(_calls())
    assert DROP_NEW in _calls()[-1]


def test_failed_swap_deletes_only_the_temporary_database(monkeypatch):
    monkeypatch.setenv("FAKE_RENAME_FAILURES", "9")
    with pytest.raises(subprocess.CalledProcessError):
        _restore()
    assert DROP_NEW in _calls()[-1]
    assert DROP_OLD not in "".join(_calls())


def test_swap_is_tried_again_if_a_client_reconnects(monkeypatch):
    monkeypatch.setenv("FAKE_RENAME_FAILURES", "2")
    _restore()
    assert DROP_OLD in _calls()[-1]


def test_database_does_not_exist_yet(monkeypatch):
    monkeypatch.setenv("FAKE_NO_DATABASE", "yes")
    _restore()
    calls = "".join(_calls())
    assert 'ALTER DATABASE "test-db_270730T090501n" RENAME TO "test-db";' in calls
    assert 'ALTER DATABASE "test-db" RENAME' not in calls


@pytest.mark.parametrize(
    "db_name, is_production", [("hitobito_production", False), ("test-db", True)]
)
def test_production_is_refused(db_name, is_production):
    with pytest.raises(RuntimeError, match="restore_into_production"):
        _restore(db_name=db_name, is_production=is_production)
    assert _calls() == []


def test_temporary_databases_of_other_restores_are_reported(monkeypatch, caplog):
    other = "test-db_270729T120000n"
    monkeypatch.setenv("FAKE_DATABASES", f"{other} test-db_n other_270729T120000n")
    _restore()
    [warning] = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert other in warning
    assert other not in "".join(_calls())


@pytest.mark.parametrize(
    "is_production, privileges, expected",
    [(False, None, False), (True, None, True), (False, True, True)],
)
def test_privileges(is_production, privileges, expected):
    _restore(
        is_production=is_production,
        restore_into_production=True,
        restore_privileges=privileges,
    )
    assert ("--no-privileges" not in _calls()[_index("pg_restore ")]) is expected
