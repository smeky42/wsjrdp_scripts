from __future__ import annotations

import gc
import importlib.util
import logging
import pathlib

import pytest
from wsjrdp2027 import WsjRdpContext


SCRIPT_PATH = pathlib.Path(__file__).parents[4] / "tools/db_dump_and_restore.py"

CONFIG = """
is_production: {is_production}
use_ssh_tunnel: false
db_host: localhost
db_port: 5432
db_username: user
db_password: password
db_name: {name}
smtp_server: localhost
smtp_port: 25
"""


@pytest.fixture
def script():
    spec = importlib.util.spec_from_file_location("db_dump_and_restore", SCRIPT_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(autouse=True)
def copies(tmp_path, monkeypatch):
    """The copies that the script starts, as names of the databases."""
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.delenv("WSJRDP_SCRIPTS_CONFIG", raising=False)
    monkeypatch.delenv("WSJRDP_SCRIPTS_CONFIG_DIR", raising=False)
    monkeypatch.chdir(tmp_path)
    for name in ("prod", "dev", "other"):
        text = CONFIG.format(name=name, is_production=str(name == "prod").lower())
        pathlib.Path(f"config-{name}.yml").write_text(text, encoding="utf-8")
    copies = []

    def fake(source, target, **kwargs):
        copies.append((source.config.db_name, target.config.db_name, kwargs))

    monkeypatch.setattr(WsjRdpContext, "pg_dump_and_restore", fake)
    yield copies
    # A context logs when it is deleted, which must not be during other tests
    gc.collect()


DEV_TO_OTHER = ["--source-config=config-dev.yml", "--target-config=config-other.yml"]


def _run(script, *args: str) -> int:
    return script.main(["db_dump_and_restore.py", *args])


@pytest.mark.parametrize("target", ["config-dev.yml", "./config-dev.yml"])
def test_source_and_target(script, copies, target):
    assert (
        _run(script, "--source-config=config-prod.yml", f"--target-config={target}")
        == 0
    )
    [(source_name, target_name, kwargs)] = copies
    assert (source_name, target_name) == ("prod", "dev")
    assert kwargs["dump_path"].name.startswith("prod_")
    assert kwargs["stream"] is None
    assert kwargs["restore_into_production"] is False


@pytest.mark.parametrize("env_dir", [None, "elsewhere"])
def test_config_dirs(script, copies, monkeypatch, env_dir):
    if env_dir:
        monkeypatch.setenv("WSJRDP_SCRIPTS_CONFIG_DIR", env_dir)
    for name in ("foo", "bar"):
        pathlib.Path(name).mkdir()
        text = CONFIG.format(name="same-name", is_production="false")
        pathlib.Path(name, "config-dev.yml").write_text(text, encoding="utf-8")
        override = f"db_name: {name}\n"
        pathlib.Path(name, "config-dev.worktree.yml").write_text(override)
    _run(
        script,
        "--source-config=config-dev.yml",
        "--source-config-dir=foo",
        "--target-config=config-dev.yml",
        "--target-config-dir=bar",
    )
    assert copies[0][:2] == ("foo", "bar")


def test_no_dump_file(script, copies):
    _run(script, *DEV_TO_OTHER, "--no-dump-file")
    assert copies[0][2]["dump_path"] is None


def test_env_variable_is_ignored_with_a_warning(script, copies, monkeypatch, caplog):
    monkeypatch.setenv("WSJRDP_SCRIPTS_CONFIG", "config-prod.yml")
    _run(script, *DEV_TO_OTHER)
    assert copies[0][:2] == ("dev", "other")
    [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert "WSJRDP_SCRIPTS_CONFIG=config-prod.yml" in warning.getMessage()


def test_dry_run_copies_nothing(script, copies):
    assert (
        _run(
            script,
            "--source-config=config-prod.yml",
            "--target-config=config-dev.yml",
            "--dry-run",
        )
        == 0
    )
    assert copies == []


@pytest.mark.parametrize(
    "args, message",
    [
        (["--source-config=config-prod.yml"], "required: --target-config"),
        (["--target-config=config-dev.yml"], "required: --source-config"),
        (
            [
                "--source-config=config-prod.yml",
                "--target-config=config-dev.yml",
                "--config=x.yml",
            ],
            "instead of --config",
        ),
        (
            ["--source-config=config-dev.yml", "--target-config=config-prod.yml"],
            "--target-config=config-prod.yml is production",
        ),
        (
            ["--source-config=config-dev.yml", "--target-config=./config-dev.yml"],
            "the same database",
        ),
        ([*DEV_TO_OTHER, "--target-config-dir=nope"], "nope is not a directory"),
        (
            [
                "--source-config=config-dev.yml",
                "--target-config=./config-other.yml",
                "--target-config-dir=.",
            ],
            "--target-config must be a file name",
        ),
        (
            [
                "--source-config=config-prod.yml",
                "--target-config=config-dev.yml",
                "--no-dump-file",
                "x.dump",
            ],
            "does not fit together",
        ),
    ],
)
def test_refused(script, copies, capsys, args, message):
    with pytest.raises(SystemExit) as exc_info:
        _run(script, *args)
    assert exc_info.value.code == 2
    assert message in capsys.readouterr().err
    assert copies == []
