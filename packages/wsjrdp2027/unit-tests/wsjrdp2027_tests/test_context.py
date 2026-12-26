from __future__ import annotations

import collections as _collections
import gc
import logging
import pathlib as _pathlib
import weakref

import pytest
from wsjrdp2027._context import (
    WsjRdpContext,
    WsjRdpContextConfig,
    _find_config_file_paths,
    _merge_dicts,
    get_thread_local_ctx,
    set_thread_local_ctx,
)


def _touch(path: _pathlib.Path, content: str = "") -> _pathlib.Path:
    """Create a file at *path* with *content* and return it."""
    path.write_text(content, encoding="utf-8")
    return path


class Test_Context_ContextManager:
    @pytest.fixture
    def ctx(self, wsjrdp_context):
        return wsjrdp_context

    def test___del__(self, wsjrdp_config, caplog: pytest.LogCaptureFixture):
        caplog.set_level(logging.DEBUG)
        ctx = WsjRdpContext(wsjrdp_config, parse_arguments=False, setup_logging=False)
        ctx_ref = weakref.ref(ctx)
        del ctx
        gc.collect()
        assert ctx_ref() is None
        captured_log = caplog.text
        assert "Finished context cleanup (level=0)" in captured_log

    def test__get_current_ctx__nothing_set(self, wsjrdp_config):
        ctx = get_thread_local_ctx()
        assert ctx is None

    def test__get_current_ctx__explicitly_set(self, wsjrdp_config):
        ctx = WsjRdpContext(wsjrdp_config, parse_arguments=False, setup_logging=False)
        assert get_thread_local_ctx() is None

        set_thread_local_ctx(ctx)
        assert get_thread_local_ctx() is ctx

    def test__get_current_ctx__not_modified_by_creating(self, wsjrdp_config):
        ctx = WsjRdpContext(wsjrdp_config, parse_arguments=False, setup_logging=False)
        set_thread_local_ctx(ctx)
        assert get_thread_local_ctx() is ctx

        ctx2 = WsjRdpContext(wsjrdp_config, parse_arguments=False, setup_logging=False)
        assert ctx2 is not ctx
        assert get_thread_local_ctx() is ctx

    def test__get_current_ctx__set_by_ctx_cm(self, wsjrdp_config):
        outer = WsjRdpContext(wsjrdp_config, parse_arguments=False, setup_logging=False)
        ctx = WsjRdpContext(wsjrdp_config, parse_arguments=False, setup_logging=False)
        ctx2 = WsjRdpContext(wsjrdp_config, parse_arguments=False, setup_logging=False)

        set_thread_local_ctx(outer)

        with ctx2:
            assert get_thread_local_ctx() is ctx2

            with ctx:
                assert get_thread_local_ctx() is ctx

            assert get_thread_local_ctx() is ctx2
        assert get_thread_local_ctx() is outer


class FakeResource:
    """Fake resource with just a ``close()`` method; counts every operation."""

    def __init__(self):
        self.calls = _collections.Counter()

    @property
    def closed(self) -> bool:
        return self.calls["close"] > 0

    def close(self):
        self.calls["close"] += 1


class FakeCmResource(FakeResource):
    """Fake resource that is ALSO a context manager. ``__exit__`` delegates to
    ``close()`` so ``closed`` and the call counts read the same for both
    classes."""

    def __enter__(self):
        self.calls["enter"] += 1
        return self

    def __exit__(self, *exc_info):
        self.calls["exit"] += 1
        self.close()


@pytest.mark.parametrize("resource_class", [FakeResource, FakeCmResource])
class Test_Context_Resources:
    @pytest.fixture
    def ctx(self, wsjrdp_config):
        return WsjRdpContext(wsjrdp_config, parse_arguments=False, setup_logging=False)

    @pytest.fixture
    def make(self, ctx, resource_class):
        """Create/fetch a fake resource through the context's resource cache."""

        def make(key="fake", force_new=False):
            return ctx._get_or_create_resource(
                key,
                create=lambda **kwargs: resource_class(),
                force_new=force_new,
                audithook=False,
            )

        return make

    def test_cache_hit_and_close_once(self, ctx, make):
        with ctx:
            res = make()
            assert make() is res  # cache hit: same instance, no second create
            # The CM variant was entered via its resource exit stack.
            assert res.calls["enter"] == (1 if isinstance(res, FakeCmResource) else 0)
            assert not res.closed
        # The close is reachable twice (resource exit stack + level exit
        # stack), but ExitStack.close() is idempotent: closed exactly ONCE.
        assert res.calls["close"] == 1

    def test_inner_level_resource_dies_with_its_level(self, ctx, make):
        with ctx:
            outer = make("outer")
            with ctx:
                assert make("outer") is outer  # lookup falls through the layers
                inner = make("inner")  # new key -> created in the INNER layer
            assert inner.closed  # ...and therefore closed with the inner level
            assert not outer.closed  # the outer resource survives it
            assert make("outer") is outer  # and is still cached
        assert outer.calls["close"] == 1

    def test_force_new_same_level_closes_predecessor_immediately(self, ctx, make):
        with ctx:
            first = make()
            second = make(force_new=True)
            assert second is not first
            assert first.closed  # replaced within its OWN level: closed early
            assert make() is second  # the cache serves the replacement
        # Early close + level exit still close each resource exactly once.
        assert first.calls["close"] == 1
        assert second.calls["close"] == 1

    def test_force_new_across_levels_only_shadows(self, ctx, make):
        with ctx:
            outer = make()
            with ctx:
                inner = make(force_new=True)
                assert not outer.closed  # outer level's resource is untouched
                assert make() is inner  # shadowed for the inner level
            assert inner.closed
            assert make() is outer  # the outer entry is visible and alive again
        assert outer.calls["close"] == 1


@pytest.fixture
def home_config_dir(tmp_path_factory, monkeypatch) -> _pathlib.Path:
    """Keep the real home directory out of the lookup."""
    home = tmp_path_factory.mktemp("home")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    config_dir = home / ".config" / "wsjrdp_scripts"
    config_dir.mkdir(parents=True)
    return config_dir


@pytest.mark.usefixtures("home_config_dir")
class Test_find_config_file_paths:
    """The helper only looks up paths, it never reads the files."""

    @pytest.fixture
    def resolve(self, tmp_path, monkeypatch, home_config_dir):
        """Work in *tmp_path*. ``H/`` is short for the home config directory."""
        monkeypatch.chdir(tmp_path)

        def resolve(name: str) -> _pathlib.Path:
            if name.startswith("H/"):
                return home_config_dir / name[2:]
            return _pathlib.Path(name)

        return resolve

    @pytest.fixture
    def create(self, resolve):
        def create(names):
            for name in names:
                p = resolve(name)
                p.parent.mkdir(parents=True, exist_ok=True)
                _touch(p)

        return create

    @pytest.mark.parametrize(
        "existing, path, expected",
        [
            (["d/c.yml"], "d/c.yml", ["d/c.yml"]),
            (
                ["d/c.yml", "d/c.local.yml", "d/c.worktree.yml"],
                "d/c.yml",
                ["d/c.yml", "d/c.worktree.yml", "d/c.local.yml"],
            ),
            # other suffix
            (
                ["d/c.yaml", "d/c.local.yaml"],
                "d/c.yaml",
                ["d/c.yaml", "d/c.local.yaml"],
            ),
            # an override file has no overrides of its own
            (
                ["d/c.local.yml", "d/c.local.local.yml"],
                "d/c.local.yml",
                ["d/c.local.yml"],
            ),
            (
                ["d/c.worktree.yml", "d/c.worktree.local.yml"],
                "d/c.worktree.yml",
                ["d/c.worktree.yml"],
            ),
            # no other directory is searched
            (
                ["d/c.yml", "c.local.yml", "H/c.yml", "H/c.local.yml"],
                "d/c.yml",
                ["d/c.yml"],
            ),
            # "./" makes it a path
            (["c.yml", "H/c.yml", "H/c.local.yml"], "./c.yml", ["c.yml"]),
            (["c.yml", "c.local.yml"], "./c.yml", ["c.yml", "c.local.yml"]),
        ],
    )
    def test_path_with_directory(self, create, resolve, existing, path, expected):
        create(existing)
        assert _find_config_file_paths(path) == [resolve(n) for n in expected]

    @pytest.mark.parametrize(
        "existing, expected",
        [
            (["c.yml"], ["c.yml"]),
            (["H/c.yml"], ["H/c.yml"]),
            (["c.yml", "H/c.yml"], ["H/c.yml", "c.yml"]),
            # the main file and the overrides can be in different directories
            (["c.yml", "H/c.local.yml"], ["c.yml", "H/c.local.yml"]),
            (["H/c.yml", "c.worktree.yml"], ["H/c.yml", "c.worktree.yml"]),
            # the kind of the file comes before the directory
            (
                [
                    f"{directory}c{suffix}.yml"
                    for directory in ("", "H/")
                    for suffix in (".local", ".worktree", "")
                ],
                [
                    f"{directory}c{suffix}.yml"
                    for suffix in ("", ".worktree", ".local")
                    for directory in ("H/", "")
                ],
            ),
        ],
    )
    def test_bare_name(self, create, resolve, existing, expected):
        create(existing)
        assert _find_config_file_paths("c.yml") == [resolve(n) for n in expected]

    def test_xdg_config_home_replaces_the_home_directory(
        self, create, tmp_path, monkeypatch
    ):
        create(["c.yml", "H/c.yml", "H/c.local.yml", "xdg/wsjrdp_scripts/c.yml"])
        monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
        assert _find_config_file_paths("c.yml") == [
            tmp_path / "xdg" / "wsjrdp_scripts" / "c.yml",
            _pathlib.Path("c.yml"),
        ]

    @pytest.mark.parametrize("value", ["", "xdg", "./xdg"])
    def test_empty_or_relative_xdg_config_home_is_ignored(
        self, create, resolve, monkeypatch, value
    ):
        create(["H/c.yml", "xdg/wsjrdp_scripts/c.yml", "wsjrdp_scripts/c.yml"])
        monkeypatch.setenv("XDG_CONFIG_HOME", value)
        assert _find_config_file_paths("c.yml") == [resolve("H/c.yml")]

    @pytest.mark.parametrize("path", ["c.yml", "./c.yml", "d/c.yml"])
    def test_main_file_is_required(self, create, path):
        create(["c.local.yml", "c.worktree.yml", "H/c.local.yml", "d/c.local.yml"])
        with pytest.raises(FileNotFoundError, match="c.yml not found"):
            _find_config_file_paths(path)

    def test_read_files_are_logged_in_order(self, create, resolve, caplog):
        caplog.set_level(logging.INFO)
        create(["c.yml", "H/c.local.yml"])
        _find_config_file_paths("c.yml")
        [message] = caplog.messages
        assert [line.strip() for line in message.splitlines()[1:]] == [
            str(resolve("c.yml")),
            str(resolve("H/c.local.yml")),
        ]

    def test_missing_files_are_logged_for_debugging(self, create, resolve, caplog):
        caplog.set_level(logging.DEBUG)
        create(["c.yml", "H/c.local.yml"])
        _find_config_file_paths("c.yml")
        debug = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
        assert debug == [
            f"[config] Not found: {resolve(name)}"
            for name in [
                "H/c.yml",
                "H/c.worktree.yml",
                "c.worktree.yml",
                "c.local.yml",
            ]
        ]

    @pytest.mark.parametrize("path", ["c.yml", "./c.yml"])
    def test_local_overrides_false(self, create, resolve, path):
        create(["c.yml", "c.worktree.yml", "c.local.yml", "H/c.local.yml"])
        assert _find_config_file_paths(path, local_overrides=False) == [
            resolve("c.yml")
        ]

    def test_absolute_path_object(self, tmp_path):
        main = _touch(tmp_path / "c.yml")
        local = _touch(tmp_path / "c.local.yml")
        assert _find_config_file_paths(main) == [main, local]

    def test_override_that_is_a_directory_is_ignored(self, tmp_path):
        main = _touch(tmp_path / "c.yml")
        (tmp_path / "c.local.yml").mkdir()
        assert _find_config_file_paths(main) == [main]

    def test_override_that_is_a_dangling_symlink_is_ignored(self, tmp_path):
        main = _touch(tmp_path / "c.yml")
        try:
            (tmp_path / "c.local.yml").symlink_to(tmp_path / "does-not-exist.yml")
        except OSError:
            pytest.skip("symlinks not supported on this platform")
        assert _find_config_file_paths(main) == [main]


_MAIN_CONFIG_YAML = """\
use_ssh_tunnel: false
db_host: main-db.example
db_port: 5432
db_username: u
db_password: p
db_name: maindb
smtp_server: smtp.example
smtp_port: 587
"""


class Test_from_file_local_override:
    """``from_file`` reads ``.local`` override files and merges them over base."""

    def test_override_is_merged_over_base(self, tmp_path, caplog):
        main = _touch(tmp_path / "config-dev.yml", _MAIN_CONFIG_YAML)
        # overrides db_host/db_name, adds geo_api_key
        _touch(
            tmp_path / "config-dev.local.yml",
            "db_host: local-db.example\ndb_name: localdb\ngeo_api_key: LOCAL-KEY\n",
        )
        caplog.set_level(logging.INFO)
        cfg = WsjRdpContextConfig.from_file(main)
        assert cfg.db_host == "local-db.example"  # override wins
        assert cfg.db_name == "localdb"  # override wins
        assert cfg.geo_api_key == "LOCAL-KEY"  # added by override
        assert cfg.db_username == "u"  # base-only key preserved

    def test_no_override_file_leaves_base_untouched(self, tmp_path, caplog):
        main = _touch(tmp_path / "config-dev.yml", _MAIN_CONFIG_YAML)
        caplog.set_level(logging.INFO)
        cfg = WsjRdpContextConfig.from_file(main)
        assert cfg.db_host == "main-db.example"

    def test_local_overrides_false_skips_override(self, tmp_path, caplog):
        main = _touch(tmp_path / "config-dev.yml", _MAIN_CONFIG_YAML)
        _touch(tmp_path / "config-dev.local.yml", "db_host: local-db.example\n")
        caplog.set_level(logging.INFO)
        cfg = WsjRdpContextConfig.from_file(main, local_overrides=False)
        assert cfg.db_host == "main-db.example"  # override ignored

    def test_empty_override_file_is_ignored(self, tmp_path):
        main = _touch(tmp_path / "config-dev.yml", _MAIN_CONFIG_YAML)
        _touch(tmp_path / "config-dev.local.yml", "")  # empty -> yaml.load None
        cfg = WsjRdpContextConfig.from_file(main)
        assert cfg.db_host == "main-db.example"

    def test_polen_keys(self, tmp_path):
        main = _touch(
            tmp_path / "config-dev.yml",
            _MAIN_CONFIG_YAML + "polen_url: polen.example\npolen_user: u1\n",
        )
        _touch(tmp_path / "config-dev.local.yml", "polen_pw: 1234\n")
        cfg = WsjRdpContextConfig.from_file(main)
        assert (cfg.polen_url, cfg.polen_user) == ("polen.example", "u1")
        assert cfg.polen_pw == "1234"

    def test_env_param_selects_main_config_without_touching_os_environ(self, tmp_path):
        main = _touch(tmp_path / "config-int.yml", _MAIN_CONFIG_YAML)
        cfg = WsjRdpContextConfig.from_file(env={"WSJRDP_SCRIPTS_CONFIG": str(main)})
        assert cfg.db_host == "main-db.example"


@pytest.mark.usefixtures("home_config_dir")
class Test_config_list:
    @pytest.fixture(autouse=True)
    def configs(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("WSJRDP_SCRIPTS_CONFIG", raising=False)
        monkeypatch.delenv("WSJRDP_SCRIPTS_CONFIG_DIR", raising=False)
        _touch(tmp_path / "config-dev.yml", _MAIN_CONFIG_YAML)
        _touch(tmp_path / "config-dev.local.yml", "db_host: dev-local\ndb_port: 1\n")
        (tmp_path / "d").mkdir()
        _touch(tmp_path / "d" / "x.yml", "db_host: x\ndb_name: x\n")
        _touch(tmp_path / "d" / "x.local.yml", "db_name: x-local\n")

    @staticmethod
    def _db(config: WsjRdpContextConfig):
        return (config.db_host, config.db_port, config.db_name)

    @staticmethod
    def _ctx(*args, config=None) -> WsjRdpContext:
        return WsjRdpContext(config, setup_logging=False, argv=["app", *args])

    def test_later_entry_wins_after_the_overrides_of_each_entry(self):
        env = {"WSJRDP_SCRIPTS_CONFIG": "config-dev.yml:d/x.yml"}
        config = WsjRdpContextConfig.from_file(env=env)
        assert self._db(config) == ("x", 1, "x-local")

    def test_order_of_the_entries_matters(self):
        config = WsjRdpContextConfig.from_file(["d/x.yml", "config-dev.yml"])
        assert self._db(config) == ("dev-local", 1, "maindb")

    def test_missing_entry_fails(self):
        with pytest.raises(FileNotFoundError):
            WsjRdpContextConfig.from_file(["config-dev.yml", "config-missing.yml"])

    @pytest.mark.parametrize("value", ["", ":", "config-dev.yml:", ":config-dev.yml"])
    def test_empty_entry_fails(self, value):
        with pytest.raises(ValueError, match="Empty config file name"):
            WsjRdpContextConfig.from_file(env={"WSJRDP_SCRIPTS_CONFIG": value})

    @pytest.mark.parametrize(
        "prod_yaml, entries, expected",
        [
            ("", ["config-dev.yml"], False),
            ("", ["config-dev.yml", "config-prod.yml"], True),
            ("", ["config-prod.yml", "config-dev.yml"], True),
            ("is_production: false", ["config-prod.yml"], False),
            ("is_production: null", ["config-prod.yml"], True),
        ],
    )
    def test_production_file_name_counts_at_any_position(
        self, tmp_path, prod_yaml, entries, expected
    ):
        _touch(tmp_path / "config-prod.yml", _MAIN_CONFIG_YAML + prod_yaml)
        assert WsjRdpContextConfig.from_file(entries).is_production is expected

    @pytest.mark.parametrize("value", ["false", "null"])
    @pytest.mark.parametrize("override", ["a.local.yml", "b.yml"])
    def test_is_production_cannot_be_undone(self, tmp_path, caplog, value, override):
        _touch(tmp_path / "a.yml", _MAIN_CONFIG_YAML + "is_production: true\n")
        _touch(tmp_path / "b.yml", "db_name: b\n")
        _touch(tmp_path / override, f"is_production: {value}\n")
        config = WsjRdpContextConfig.from_file(["a.yml", "b.yml"])
        assert config.is_production is True
        assert "Ignore is_production" in caplog.text

    @pytest.mark.parametrize("prod_yaml", ["", "is_production: true\n"])
    def test_consistent_production_configs_give_no_warning(
        self, tmp_path, caplog, prod_yaml
    ):
        _touch(tmp_path / "a.yml", _MAIN_CONFIG_YAML + "is_production: true\n")
        _touch(tmp_path / "a.local.yml", "is_production: true\n")
        _touch(tmp_path / "config-prod.yml", "db_name: p\n" + prod_yaml)
        _touch(tmp_path / "b.yml", "db_name: b\n")
        caplog.set_level(logging.WARNING)
        for entries in (
            ["a.yml", "config-prod.yml", "b.yml"],
            ["b.yml", "config-prod.yml", "a.yml"],
        ):
            assert WsjRdpContextConfig.from_file(entries).is_production is True
        assert caplog.messages == []

    def test_config_dir_replaces_the_current_directory(self, tmp_path, monkeypatch):
        other = tmp_path / "other"
        other.mkdir()
        _touch(other / "config-dev.yml", _MAIN_CONFIG_YAML + "db_name: other\n")
        _touch(other / "config-dev.local.yml", "db_port: 2\n")
        monkeypatch.setenv("WSJRDP_SCRIPTS_CONFIG_DIR", str(other))
        assert self._db(self._ctx().config) == ("main-db.example", 2, "other")

    @pytest.mark.parametrize("entry", ["./config-dev.yml", "d/../config-dev.yml"])
    def test_config_dir_does_not_apply_to_a_path(self, tmp_path, entry):
        env = {"WSJRDP_SCRIPTS_CONFIG_DIR": str(tmp_path / "d")}
        config = WsjRdpContextConfig.from_file(entry, env=env)
        assert self._db(config) == ("dev-local", 1, "maindb")

    def test_empty_config_dir_is_the_current_directory(self):
        config = WsjRdpContextConfig.from_file(env={"WSJRDP_SCRIPTS_CONFIG_DIR": ""})
        assert self._db(config) == ("dev-local", 1, "maindb")

    def test_xdg_config_home_comes_from_env(self, tmp_path):
        user_dir = tmp_path / "xdg" / "wsjrdp_scripts"
        user_dir.mkdir(parents=True)
        _touch(user_dir / "config-dev.local.yml", "db_name: xdg\n")
        env = {"XDG_CONFIG_HOME": str(tmp_path / "xdg")}
        config = WsjRdpContextConfig.from_file(env=env)
        assert self._db(config) == ("dev-local", 1, "xdg")

    def test_production_file_name_cannot_be_undone(self, tmp_path):
        _touch(tmp_path / "config-prod.yml", "db_name: p\n")
        _touch(tmp_path / "b.yml", "is_production: false\n")
        entries = ["config-dev.yml", "config-prod.yml", "b.yml"]
        assert WsjRdpContextConfig.from_file(entries).is_production is True

    def test_null_deletes_a_value_of_an_earlier_entry(self, tmp_path):
        _touch(tmp_path / "a.yml", _MAIN_CONFIG_YAML + "geo_api_key: k\n")
        _touch(tmp_path / "b.yml", "geo_api_key: null\n")
        assert WsjRdpContextConfig.from_file(["a.yml"]).geo_api_key == "k"
        assert WsjRdpContextConfig.from_file(["a.yml", "b.yml"]).geo_api_key == ""

    def test_mail_accounts_inherit_the_smtp_server_and_port(self, tmp_path):
        _touch(
            tmp_path / "a.yml",
            _MAIN_CONFIG_YAML + "smtp_username: global\n"
            "mail_accounts:\n"
            "  none@example.org: {}\n"
            "  server@example.org: {smtp_server: own}\n"
            "  port@example.org: {smtp_port: 1}\n"
            "  both@example.org: {smtp_server: own, smtp_port: 1}\n"
            "  reset@example.org: {smtp_server: own, smtp_port: 1}\n",
        )
        _touch(
            tmp_path / "a.worktree.yml",
            "smtp_port: 2\n"
            "mail_accounts: {reset@example.org: {smtp_server: null, smtp_port: null}}\n",
        )
        accounts = WsjRdpContextConfig.from_file("a.yml").mail_accounts
        assert {
            name.partition("@")[0]: (a.smtp_server, a.smtp_port, a.smtp_username)
            for name, a in accounts.items()
            if name
        } == {
            "none": ("smtp.example", 2, ""),
            "server": ("own", 2, ""),
            "port": ("smtp.example", 1, ""),
            "both": ("own", 1, ""),
            "reset": ("smtp.example", 2, ""),
        }

    def test_mail_accounts_inherit_the_imap_server_and_port(self, tmp_path):
        _touch(
            tmp_path / "a.yml",
            _MAIN_CONFIG_YAML + "imap_server: imap.example\n"
            "imap_port: 143\n"
            "mail_accounts:\n"
            "  none@example.org: {}\n"
            "  login@example.org: {imap_username: u, imap_password: p}\n"
            "  server@example.org: {imap_server: own}\n"
            "  port@example.org: {imap_port: 993}\n",
        )
        config = WsjRdpContextConfig.from_file("a.yml")
        assert (config.imap_server, config.imap_port) == ("imap.example", 143)
        assert {
            name.partition("@")[0]: (a.imap_server, a.imap_port, a.has_imap)
            for name, a in config.mail_accounts.items()
        } == {
            "": ("imap.example", 143, False),
            "none": ("imap.example", 143, False),
            "login": ("imap.example", 143, True),
            "server": ("own", 143, False),
            "port": ("imap.example", 993, False),
        }

    def test_mail_accounts_have_no_imap_without_a_server(self, tmp_path):
        _touch(
            tmp_path / "a.yml",
            _MAIN_CONFIG_YAML + "mail_accounts:\n"
            "  login@example.org: {imap_username: u, imap_password: p}\n",
        )
        config = WsjRdpContextConfig.from_file("a.yml")
        assert (config.imap_server, config.imap_port) == ("", 0)
        assert not config.mail_accounts["login@example.org"].has_imap

    def test_command_line_option_can_be_repeated(self):
        ctx = self._ctx("--config=config-dev.yml", "--config=d/x.yml")
        assert self._db(ctx.config) == ("x", 1, "x-local")

    def test_command_line_option_replaces_the_env_variable(self, monkeypatch):
        monkeypatch.setenv("WSJRDP_SCRIPTS_CONFIG", "config-dev.yml:d/x.yml")
        assert self._db(self._ctx().config) == ("x", 1, "x-local")
        ctx = self._ctx("--config=config-dev.yml")
        assert self._db(ctx.config) == ("dev-local", 1, "maindb")

    def test_command_line_option_is_refused_if_the_script_sets_the_config(self):
        with pytest.raises(ValueError, match="do not use --config"):
            self._ctx("--config=d/x.yml", config="config-dev.yml")


class Test_merge_dicts:
    @pytest.mark.parametrize(
        "base, override, expected",
        [
            # override wins on scalars
            ({"a": 1}, {"a": 2}, {"a": 2}),
            # new keys are added
            ({"a": 1}, {"b": 2}, {"a": 1, "b": 2}),
            # nested dicts merge recursively
            (
                {"a": {"x": 1, "y": 2}},
                {"a": {"y": 3, "z": 4}},
                {"a": {"x": 1, "y": 3, "z": 4}},
            ),
            # a non-dict override replaces a dict
            ({"a": {"x": 1}}, {"a": 5}, {"a": 5}),
            # a dict override replaces a non-dict
            ({"a": 5}, {"a": {"x": 1}}, {"a": {"x": 1}}),
            # lists replace, not concatenate
            ({"a": [1, 2]}, {"a": [3]}, {"a": [3]}),
            # None deletes, also in nested dicts and if there is nothing to delete
            ({"a": 1, "b": 2}, {"a": None, "c": None}, {"b": 2}),
            ({"a": {"x": 1, "y": 2}}, {"a": {"x": None}}, {"a": {"y": 2}}),
            ({}, {"a": {"x": None, "y": 1}}, {"a": {"y": 1}}),
            # empty override leaves base unchanged
            ({"a": 1}, {}, {"a": 1}),
        ],
    )
    def test_merge_dicts(self, base, override, expected):
        assert _merge_dicts(base, override) == expected
        assert base == expected  # merged in place

    def test_merge_dicts_is_in_place(self):
        base = {"a": {"x": 1}}
        nested = base["a"]
        result = _merge_dicts(base, {"a": {"y": 2}})
        assert result is base  # returns the same object
        assert base["a"] is nested  # nested dict mutated in place
        assert base == {"a": {"x": 1, "y": 2}}


class Test_HitobitoApiTokens:
    """The per-purpose Hitobito API tokens: loading and get_hitobito_api_token."""

    def _write_config(self, path: _pathlib.Path, extra: str) -> _pathlib.Path:
        # Made-up values only: this is a test config, not a real one.
        return _touch(
            path,
            "is_production: false\n"
            "use_ssh_tunnel: false\n"
            "db_host: localhost\n"
            "db_port: 5432\n"
            "db_username: test\n"
            "db_password: test\n"
            "db_name: test\n"
            "smtp_server: localhost\n"
            "smtp_port: 1025\n" + extra,
        )

    def test_loader_collects_the_purpose_keys(self, tmp_path):
        path = self._write_config(
            tmp_path / "config-unit-test.yml",
            "hitobito_api_token_finance_import: test-token\n"
            "hitobito_api_token_mailing: ''\n"
            "hitobito_api_token_Bad-Purpose: test-token\n"
            "hitobito_api_token: test-fallback\n"
            "hitobito_url: https://hitobito.example\n",
        )
        config = WsjRdpContextConfig.from_file(path, local_overrides=False)

        assert config.hitobito_api_tokens == {"finance_import": "test-token"}
        assert config.hitobito_api_token == "test-fallback"

    def test_loader_without_any_token(self, tmp_path):
        path = self._write_config(tmp_path / "config-unit-test.yml", "")
        config = WsjRdpContextConfig.from_file(path, local_overrides=False)

        assert config.hitobito_api_tokens == {}
        assert config.hitobito_api_token == ""

    @staticmethod
    def _ctx(**config_kwargs) -> WsjRdpContext:
        config = WsjRdpContextConfig(
            is_production=False, keycloak_url="", helpdesk_url="", **config_kwargs
        )
        return WsjRdpContext(config, parse_arguments=False, setup_logging=False)

    def test_purpose_key_wins_over_the_fallback(self, caplog):
        ctx = self._ctx(
            hitobito_api_tokens={"finance_import": "test-token"},
            hitobito_api_token="test-fallback",
        )
        with caplog.at_level(logging.DEBUG, logger="wsjrdp2027._context"):
            assert ctx.get_hitobito_api_token("finance_import") == "test-token"
            assert ctx.get_hitobito_api_token("finance_import") == "test-token"

        messages = [
            r.getMessage() for r in caplog.records if "API token" in r.getMessage()
        ]
        expected = (
            "[config] Hitobito API token for finance_import: "
            "hitobito_api_token_finance_import"
        )
        assert messages == [expected]
        assert "test-token" not in caplog.text

    def test_fallback(self, caplog):
        ctx = self._ctx(hitobito_api_token="test-fallback")
        with caplog.at_level(logging.DEBUG, logger="wsjrdp2027._context"):
            assert ctx.get_hitobito_api_token("finance_import") == "test-fallback"

        assert "hitobito_api_token (fallback)" in caplog.text
        assert "test-fallback" not in caplog.text

    def test_none_configured(self, caplog):
        ctx = self._ctx()
        with caplog.at_level(logging.DEBUG, logger="wsjrdp2027._context"):
            assert ctx.get_hitobito_api_token("finance_import") == ""

        assert "Hitobito API token for finance_import: none" in caplog.text

    @pytest.mark.parametrize(
        "purpose", ["", "Finance", "finance-import", "1st", "_x", "finance_import\n"]
    )
    def test_invalid_purpose(self, purpose):
        with pytest.raises(ValueError, match="invalid Hitobito API token purpose"):
            self._ctx().get_hitobito_api_token(purpose)
