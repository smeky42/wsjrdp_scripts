from __future__ import annotations

import dataclasses
import os
import pathlib
import shlex
import subprocess

import pytest
from wsjrdp2027._context import WsjRdpContext, WsjRdpContextConfig
from wsjrdp2027._internal.pg_dump_restore import container_command


SSH_YAML = """\
ssh_host: ssh.example
ssh_port: 22
ssh_username: test-login
ssh_private_key: /keys/test
"""

CONFIG_YAML = """\
db_host: localhost
db_port: 5432
db_username: test-user
db_password: test-password
db_name: test-db
smtp_server: localhost
smtp_port: 1025
"""


def _config(**kwargs) -> WsjRdpContextConfig:
    config = WsjRdpContextConfig(
        is_production=False,
        use_ssh_tunnel=False,
        db_host="localhost",
        db_port=5432,
        db_username="test-user",
        db_password="test-password",
        db_name="test-db",
    )
    return dataclasses.replace(config, **kwargs)


class Test_config:
    def _load(self, tmp_path: pathlib.Path, extra: str = "") -> WsjRdpContextConfig:
        path = tmp_path / "config-test.yml"
        path.write_text(CONFIG_YAML + extra, encoding="utf-8")
        return WsjRdpContextConfig.from_file(path)

    def test_no_container_by_default(self, tmp_path):
        config = self._load(tmp_path, "use_ssh_tunnel: false\n")
        assert (config.db_container, config.db_container_use_sudo) == ("", False)

    @pytest.mark.parametrize(
        "general, db, expected",
        [
            ("true", None, True),
            ("false", None, False),
            ("true", "null", True),
            ("true", "false", False),
            ("false", "true", True),
        ],
    )
    def test_db_use_ssh_tunnel(self, tmp_path, general, db, expected):
        extra = SSH_YAML + f"use_ssh_tunnel: {general}\n"
        if db is not None:
            extra += f"db_use_ssh_tunnel: {db}\n"
        config = self._load(tmp_path, extra)
        assert config.needs_db_ssh_tunnel is expected
        assert config.use_ssh_tunnel is (general == "true")
        if expected:
            assert config.ssh_host == "ssh.example"

    def test_container(self, tmp_path):
        config = self._load(
            tmp_path,
            "use_ssh_tunnel: false\n"
            "db_container: test-postgres-1\ndb_container_use_sudo: true\n",
        )
        assert config.db_container == "test-postgres-1"
        assert config.db_container_use_sudo is True


class Test_container_command:
    def test_on_this_computer(self):
        command = container_command(_config(db_container="c"), ["pg_dump"])
        assert command[:4] == ["docker", "exec", "-i", "c"]

    def test_with_sudo(self):
        config = _config(db_container="c", db_container_use_sudo=True)
        assert container_command(config, ["pg_dump"])[:4] == [
            "sudo",
            "-n",
            "docker",
            "exec",
        ]

    def test_through_ssh(self):
        local = _config(db_container="c")
        config = _config(
            db_container="c",
            use_ssh_tunnel=True,
            ssh_host="ssh.example",
            ssh_port=2222,
            ssh_username="test-login",
            ssh_private_key="/keys/test",
        )
        args = ["pg_dump", "--dbname=name with 'quotes'"]
        command = container_command(config, args)
        assert command[0] == "ssh"
        assert command[-2] == "test-login@ssh.example"
        assert shlex.split(command[-1]) == container_command(local, args)

    def test_password_is_not_in_the_command(self):
        command = container_command(_config(db_container="c"), ["pg_dump"])
        assert "test-password" not in " ".join(command)


class Test_pg_dump:
    """With fake programs that write their arguments instead of a dump."""

    @pytest.fixture(autouse=True)
    def fake_programs(self, tmp_path, monkeypatch):
        bin_path = tmp_path / "bin"
        bin_path.mkdir()
        programs = {
            # docker exec -i <container> <command...>
            "docker": 'shift 3; IN_CONTAINER=yes exec "$@"',
            "pg_dump": (
                'out=/dev/stdout; for a in "$@"; do'
                ' case "$a" in --file=*) out=${a#--file=} ;; esac; done;'
                ' echo "container=$IN_CONTAINER password=$PGPASSWORD $*" >"$out";'
                ' exit "${FAKE_EXIT_CODE:-0}"'
            ),
        }
        for name, script in programs.items():
            path = bin_path / name
            path.write_text(f"#!/bin/sh\n{script}\n", encoding="utf-8")
            path.chmod(0o755)
        monkeypatch.setenv("PATH", str(bin_path), prepend=os.pathsep)
        monkeypatch.chdir(tmp_path)

    def _dump(self, *, container: str = "c", **kwargs) -> str:
        ctx = WsjRdpContext(
            _config(db_container=container), parse_arguments=False, setup_logging=False
        )
        ctx.pg_dump(dump_path="test.dump", **kwargs)
        return pathlib.Path("test.dump").read_text(encoding="utf-8")

    def test_in_container(self):
        out = self._dump(format="custom")
        assert out.startswith("container=yes password=test-password ")
        assert "--host" not in out
        assert "--file" not in out

    def test_without_container(self):
        out = self._dump(container="", format="custom")
        assert out.startswith("container= password=test-password ")
        assert "--host=localhost --port=5432" in out

    def test_directory_format_does_not_use_the_container(self):
        assert self._dump(format="directory").startswith("container= ")

    @pytest.mark.parametrize("container", ["", "c"])
    @pytest.mark.parametrize(
        "format, compress, expected",
        [
            ("custom", None, "--compress=zstd:6"),
            ("c", "zstd:9", "--compress=zstd:9"),
            ("custom", "none", "--compress=none"),
            ("plain", "gzip:6", "--compress=gzip:6"),
        ],
    )
    def test_compress(self, container, format, compress, expected):
        out = self._dump(container=container, format=format, compress=compress)
        assert expected in out.split()

    @pytest.mark.parametrize("format", ["plain", "tar"])
    def test_no_compression_by_default(self, format):
        assert "--compress" not in self._dump(format=format)

    @pytest.mark.parametrize("container", ["", "c"])
    def test_only_the_user_can_read_the_dump(self, container):
        self._dump(container=container, format="custom")
        assert pathlib.Path("test.dump").stat().st_mode & 0o777 == 0o600

    @pytest.mark.parametrize("container", ["", "c"])
    def test_failure_keeps_the_existing_file(self, monkeypatch, container):
        pathlib.Path("test.dump").write_text("old", encoding="utf-8")
        before = sorted(os.listdir())
        monkeypatch.setenv("FAKE_EXIT_CODE", "1")
        with pytest.raises(subprocess.CalledProcessError):
            self._dump(container=container, format="custom")
        assert pathlib.Path("test.dump").read_text(encoding="utf-8") == "old"
        assert sorted(os.listdir()) == before

    def test_existing_directory_is_refused(self):
        pathlib.Path("test.dump").mkdir()
        with pytest.raises(FileExistsError):
            self._dump(format="directory")
