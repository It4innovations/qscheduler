import json
import time

import pytest
import requests
from utils import TEST_MACHINE_NAME
from utils import TestTask as TT
from utils_iqm import ABOUT


def test_machine_about_test_backend(qscheduler_test):
    qscheduler_test.start()
    assert qscheduler_test.get_machine_about() == {"type": "test", "version": "1.0"}


def test_machine_about_iqm(qscheduler_iqm):
    qscheduler_iqm.start()
    assert qscheduler_iqm.get_machine_about() == {
        "type": "iqm",
        "version": {
            "qccsw_version": ABOUT["qccsw_version"],
            "server_version": ABOUT["server_version"],
            "station_control_version": ABOUT["station_control_version"],
        },
    }


def test_machine_about_unknown_machine(qscheduler):
    qscheduler.start()
    qscheduler.get_machine_about("no-such-machine", expect_error=404)


def test_machine_about_iqm_backend_error(qscheduler_iqm, threaded_httpserver):
    qscheduler_iqm.start()
    # Handlers are matched in registration order, so drop the fake's /about handler
    # and replace it with a failing one.
    threaded_httpserver.clear_all_handlers()
    threaded_httpserver.expect_request("/about").respond_with_data("boom", status=503)
    qscheduler_iqm.get_machine_about(expect_error=500)


def _count(cur, table):
    cur.execute(f"SELECT COUNT(*) FROM {table}")
    return cur.fetchone()[0]


def test_machine_remove_empty(qscheduler_test, db_connect):
    qscheduler_test.start()
    qscheduler_test.stop()
    r = qscheduler_test.remove_machine()
    assert r.returncode == 0, r.stderr
    assert "removed" in r.stdout
    with db_connect.cursor() as cur:
        assert _count(cur, "machines") == 0


def test_machine_remove_unknown(qscheduler_test):
    qscheduler_test.start()
    qscheduler_test.stop()
    r = qscheduler_test.remove_machine("no-such-machine")
    assert r.returncode == 1
    assert "not found" in r.stderr


def test_machine_remove_with_dependents(qscheduler_test, db_connect):
    qscheduler_test.start()
    task_id = qscheduler_test.submit(TT().compute_time(0.3))
    qscheduler_test.wait_for_finished(task_id)
    session_id = qscheduler_test.new_session(10)
    qscheduler_test.wait_for_session_state(session_id, "open")
    qscheduler_test.submit(TT(), session_id=session_id)
    time.sleep(0.3)
    qscheduler_test.cancel_session(session_id)
    qscheduler_test.wait_for_session_state(session_id, "closed")
    qscheduler_test.stop(kill=False)

    with db_connect.cursor() as cur:
        cur.execute("SELECT consumed_ms FROM projects")
        consumed_before = cur.fetchone()[0]
    # Both the task and the session charged the project
    assert consumed_before >= 600

    r = qscheduler_test.remove_machine()
    assert r.returncode == 1
    assert "2 task(s) and 1 session(s)" in r.stderr
    assert "--force" in r.stderr
    assert "not be returned to their projects" in r.stderr
    with db_connect.cursor() as cur:
        assert _count(cur, "machines") == 1
        assert _count(cur, "tasks") == 2
        assert _count(cur, "sessions") == 1

    r = qscheduler_test.remove_machine(force=True)
    assert r.returncode == 0, r.stderr
    assert "2 task(s) and 1 session(s)" in r.stdout
    assert "not returned to their projects" in r.stdout
    with db_connect.cursor() as cur:
        assert _count(cur, "machines") == 0
        assert _count(cur, "tasks") == 0
        assert _count(cur, "sessions") == 0
        # Consumed time is not returned to the project
        cur.execute("SELECT consumed_ms FROM projects")
        assert cur.fetchone()[0] == consumed_before


def _machine_row(cur, name=TEST_MACHINE_NAME):
    cur.execute("SELECT type::text, config::text FROM machines WHERE name = %s", [name])
    machine_type, config = cur.fetchone()
    return machine_type, json.loads(config)


def test_machine_update(qscheduler_test, db_connect):
    qscheduler_test.config(max_session_time=60)
    qscheduler_test.start()
    qscheduler_test.new_session(time_limit=30)
    qscheduler_test.stop(kill=False)

    r = qscheduler_test.update_machine(
        "--queue-size=7",
        "--max-session-time=10s",
        "--min-session-time=0s",
        "--exclusive-sessions",
    )
    assert r.returncode == 0, r.stderr
    assert "updated" in r.stdout

    with db_connect.cursor() as cur:
        machine_type, config = _machine_row(cur)
    assert machine_type == "test"
    assert config["name"] == TEST_MACHINE_NAME
    assert config["queue_size"] == 7
    assert config["max_session_time_ms"] == 10_000
    # Settings not given are not stored.
    assert "max_task_time_limit_ms" not in config

    # The service loads the updated configuration on restart
    qscheduler_test.restart()
    qscheduler_test.new_session(time_limit=10)
    qscheduler_test.new_session(time_limit=30, expect_error=422)


def test_machine_update_backend_type(qscheduler_test, db_connect):
    qscheduler_test.start()
    qscheduler_test.stop(kill=False)

    r = qscheduler_test.update_machine(
        backend_args=[
            "iqm",
            "--url=http://127.0.0.1:1",
            "--token=tok",
            "--machine-name=garnet",
            "--poll-interval=1s",
        ]
    )
    assert r.returncode == 0, r.stderr

    with db_connect.cursor() as cur:
        machine_type, config = _machine_row(cur)
    assert machine_type == "iqm"
    assert config["backend"]["type"] == "iqm"
    assert config["backend"]["machine_name"] == "garnet"


def test_machine_update_unknown(qscheduler_test, db_connect):
    qscheduler_test.start()
    qscheduler_test.stop(kill=False)
    with db_connect.cursor() as cur:
        before = _machine_row(cur)

    r = qscheduler_test.update_machine("--queue-size=7", name="no-such-machine")
    assert r.returncode == 1
    assert "not found" in r.stderr
    with db_connect.cursor() as cur:
        assert _machine_row(cur) == before


DEFAULT_SHARED = {"min_share": 0, "max_share": 1000, "share_step": 100, "alpha": 0.3}


def test_api_add_machine(qscheduler_test, db_connect):
    qs = qscheduler_test
    qs.start()
    info = qs.api_add_machine("second", queue_size=3, max_session_time_ms=5_000).json()
    assert info == {
        "name": "second",
        "queue_size": 3,
        "limit_check_interval_ms": 2_000,
        "min_session_time_ms": 0,
        "max_session_time_ms": 5_000,
        "default_task_time_limit_ms": 180_000,
        "max_task_time_limit_ms": 180_000,
        "max_clock_skew_ms": 4_000,
        "decay_half_time_ms": 5_400_000,
        "pulse_access": False,
        "allow_exclusive_sessions": True,
        "exclusive_session_alpha": 1.0,
        "allow_shared_sessions": False,
        "shared_sessions": DEFAULT_SHARED,
        "backend": {"type": "test"},
        "suspension": None,
    }
    assert qs.api_get_machine("second") == info
    assert [m["name"] for m in qs.api_list_machines()] == ["TestMachine", "second"]
    with db_connect.cursor() as cur:
        machine_type, config = _machine_row(cur, "second")
    assert machine_type == "test"
    assert config["queue_size"] == 3

    # Usable without a restart
    task_id = qs.submit(TT(), machine="second")
    qs.wait_for_finished(task_id)
    qs.new_session(time_limit=10, machine="second", expect_error=422)

    qs.api_add_machine("second", expect_status=409)
    qs.api_add_machine("third", queue_size=0, expect_status=422)
    qs.api_add_machine("", expect_status=422)

    qs.restart()
    assert qs.api_get_machine("second") == info
    task_id = qs.submit(TT(), machine="second")
    qs.wait_for_finished(task_id)


def test_cli_task_time_limit_defaults(qscheduler_test):
    qscheduler_test.start()
    info = qscheduler_test.api_get_machine(TEST_MACHINE_NAME)
    assert info["default_task_time_limit_ms"] == 180_000
    assert info["max_task_time_limit_ms"] == 180_000


def test_default_task_time_limit_above_max_rejected(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    qs.api_add_machine("m", default_task_time_limit_ms=180_001, expect_status=422)
    qs.api_add_machine(
        "m",
        default_task_time_limit_ms=1_000,
        max_task_time_limit_ms=999,
        expect_status=422,
    )
    info = qs.api_add_machine(
        "m", default_task_time_limit_ms=7_200_000, max_task_time_limit_ms=7_200_000
    ).json()
    assert info["max_task_time_limit_ms"] == 7_200_000
    qs.api_update_machine(
        name="m", default_task_time_limit_ms=7_200_000, expect_status=422
    )
    qs.stop(kill=False)

    r = qs.update_machine("--default-task-time-limit=2h")
    assert r.returncode == 1
    assert "max_task_time_limit" in r.stderr
    r = qs.update_machine("--default-task-time-limit=2h", "--max-task-time-limit=2h")
    assert r.returncode == 0, r.stderr


def _set_stored_config(db_connect, config):
    with db_connect.cursor() as cur:
        cur.execute(
            "UPDATE machines SET config = %s::json WHERE name = %s",
            [json.dumps(config), TEST_MACHINE_NAME],
        )


def _make_config_old(db_connect, version):
    """Rewrites the stored configuration into a format from before version 2, which stored the
    values of all settings."""
    config = {
        "name": TEST_MACHINE_NAME,
        "queue_size": 3,
        "limit_check_interval_ms": 1_000,
        "max_session_time_ms": 60_000,
        "default_task_time_limit_ms": 900_000,
        "max_task_time_limit_ms": 900_000,
        "max_clock_skew_ms": 1_000,
        "decay_half_time_ms": 60_000,
        "pulse_access": True,
        "backend": {"type": "test"},
    }
    if version is not None:
        config["version"] = version
    _set_stored_config(db_connect, config)


@pytest.mark.parametrize("version", [None, 1])
def test_old_config_reset_to_defaults_on_load(qscheduler_test, db_connect, version):
    qs = qscheduler_test
    qs.start()
    defaults = qs.api_add_machine("defaults", test_settings=False).json()
    qs.stop(kill=False)
    _make_config_old(db_connect, version)

    qs.restart()
    assert qs.api_get_machine() == {**defaults, "name": TEST_MACHINE_NAME}
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur)
    assert config == {
        "version": 2,
        "name": TEST_MACHINE_NAME,
        "backend": {"type": "test"},
    }
    t = qs.submit(TT())
    qs.wait_for_finished(t)
    assert qs.get_task(t)["time_limit_ms"] == 180_000

    # Settings given after the upgrade are kept.
    qs.api_update_machine(max_task_time_limit_ms=7_200_000)
    qs.restart()
    assert qs.api_get_machine()["max_task_time_limit_ms"] == 7_200_000


def test_old_iqm_config_keeps_backend(qscheduler_iqm, db_connect):
    qs = qscheduler_iqm
    qs.start()
    qs.stop(kill=False)
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur)
    backend = config["backend"]
    assert backend["token"]
    _set_stored_config(db_connect, {**config, "version": 1, "queue_size": 3})

    qs.restart()
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur)
    assert config == {"version": 2, "name": TEST_MACHINE_NAME, "backend": backend}


def test_old_config_upgrade_keeps_accepted_work(qscheduler_test, db_connect):
    """The new limits apply only to new tasks and sessions."""
    qs = qscheduler_test
    qs.config(queue_size=1)
    qs.start()
    running = qs.submit(TT().compute_time(2))
    qs.wait_for_running(running)
    waiting = qs.submit(TT(), time_limit_ms=5_000)
    session = qs.new_session(time_limit=5)
    qs.stop(kill=False)
    _make_config_old(db_connect, 1)

    qs.restart()
    assert qs.get_task(waiting)["time_limit_ms"] == 5_000
    # Neither exclusive nor short sessions are allowed by default.
    qs.new_session(time_limit=5, expect_error=422)
    qs.wait_for_session_open(session)


def test_unset_settings_not_stored(qscheduler_test, db_connect):
    qs = qscheduler_test
    qs.start()
    bare = {"version": 2, "name": "second", "backend": {"type": "test"}}

    def stored():
        with db_connect.cursor() as cur:
            return _machine_row(cur, "second")[1]

    info = qs.api_add_machine("second", test_settings=False).json()
    assert info["min_session_time_ms"] == 600_000
    assert info["allow_exclusive_sessions"] is False
    assert info["allow_shared_sessions"] is False
    assert stored() == bare

    # Explicit values are stored even if they equal the defaults.
    explicit = {"max_task_time_limit_ms": 180_000, "allow_shared_sessions": False}
    qs.api_update_machine("second", test_settings=False, **explicit)
    assert stored() == {**bare, **explicit}

    # `null` unsets a setting, like leaving it out.
    qs.api_update_machine(
        "second",
        test_settings=False,
        max_task_time_limit_ms=None,
        shared_sessions={"min_share": None, "max_share": 500},
    )
    assert stored() == {**bare, "shared_sessions": {"max_share": 500}}
    qs.restart()
    assert qs.api_get_machine("second") == {
        **info,
        "shared_sessions": {**DEFAULT_SHARED, "max_share": 500},
    }


def test_cli_boolean_settings(qscheduler_test, db_connect):
    qs = qscheduler_test
    qs.start()
    qs.stop(kill=False)
    flags = {
        "--pulse-access": "pulse_access",
        "--exclusive-sessions": "allow_exclusive_sessions",
        "--shared-sessions": "allow_shared_sessions",
    }
    for suffix, expected in [("", True), ("=true", True), ("=false", False)]:
        r = qs.update_machine(*(flag + suffix for flag in flags))
        assert r.returncode == 0, r.stderr
        with db_connect.cursor() as cur:
            _, config = _machine_row(cur)
        assert [config[key] for key in flags.values()] == [expected] * 3
    r = qs.update_machine()
    assert r.returncode == 0, r.stderr
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur)
    assert config.keys() == {"version", "name", "backend"}


def test_min_session_time_above_max_rejected(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    for settings in [
        {"max_session_time_ms": 599_999},
        {"min_session_time_ms": 7_200_001},
        {"min_session_time_ms": 2, "max_session_time_ms": 1},
    ]:
        qs.api_add_machine("m", test_settings=False, expect_status=422, **settings)


def test_openapi_defaults_match_service(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    info = qs.api_add_machine("second", test_settings=False).json()
    spec = requests.get(qs.url("api-docs/openapi.json"), timeout=5).json()
    schemas = spec["components"]["schemas"]

    def defaults(schema):
        properties = schemas[schema]["properties"].items()
        return {name: p["default"] for name, p in properties if "default" in p}

    assert defaults("SharedSessionsSettings") == info["shared_sessions"]
    settings = defaults("MachineSettings")
    assert settings == {name: info[name] for name in settings}
    assert info.keys() - settings.keys() == {
        "name",
        "backend",
        "suspension",
        "shared_sessions",
    }


def test_machine_config_writes_are_versioned(qscheduler_test, db_connect):
    qs = qscheduler_test
    qs.start()

    def assert_versioned(name=TEST_MACHINE_NAME):
        with db_connect.cursor() as cur:
            _, config = _machine_row(cur, name)
        assert config["version"] == 2

    assert_versioned()  # machine add
    qs.api_add_machine("second")
    assert_versioned("second")
    qs.api_update_machine(queue_size=3)
    assert_versioned()
    qs.stop(kill=False)
    r = qs.update_machine("--queue-size=7")
    assert r.returncode == 0, r.stderr
    assert_versioned()


def test_api_update_machine(qscheduler_test, db_connect):
    qs = qscheduler_test
    qs.config(max_session_time=60)
    qs.start()
    tasks = [qs.submit(TT().compute_time(0.5)) for _ in range(5)]
    qs.wait_for_running(tasks[0])

    info = qs.api_update_machine(
        queue_size=1, max_session_time_ms=10_000, decay_half_time_ms=60_000
    ).json()
    assert info["queue_size"] == 1
    assert info["max_session_time_ms"] == 10_000
    assert info["decay_half_time_ms"] == 60_000
    # Omitted fields get their defaults
    assert info["default_task_time_limit_ms"] == 180_000
    assert info["max_task_time_limit_ms"] == 180_000
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur)
    assert config["queue_size"] == 1
    assert config["max_session_time_ms"] == 10_000
    assert config["decay_half_time_ms"] == 60_000

    # Running and queued tasks survive the reconfiguration
    for task_id in tasks:
        qs.wait_for_finished(task_id)
    # The new limits apply right away
    qs.new_session(time_limit=30, expect_error=422)
    session_id = qs.new_session(time_limit=5)
    qs.wait_for_session_open(session_id)

    qs.api_update_machine("no-such-machine", expect_status=404)
    qs.api_update_machine(queue_size=0, expect_status=422)
    qs.api_update_machine(limit_check_interval_ms=0, expect_status=422)
    qs.api_update_machine(decay_half_time_ms=0, expect_status=422)
    qs.api_update_machine(decay_half_time_ms=0.5, expect_status=422)


DEFAULT_DECAY_HALF_TIME_MS = 90 * 60 * 1_000


def test_decay_half_time_default(qscheduler_test, db_connect):
    qs = qscheduler_test
    qs.start()
    assert qs.api_get_machine()["decay_half_time_ms"] == DEFAULT_DECAY_HALF_TIME_MS
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur)
    assert "decay_half_time_ms" not in config


@pytest.mark.parametrize(
    "value, expected_ms",
    [
        ("2h", 7_200_000),
        ("90m", 5_400_000),
        ("15s", 15_000),
        ("1ms", 1),
        # Stored in whole milliseconds, like the other times of a machine.
        ("1500us", 1),
    ],
)
def test_decay_half_time_cli_add(qscheduler_test, db_connect, value, expected_ms):
    qs = qscheduler_test
    qs.config(decay_half_time=value)
    qs.start()
    assert qs.api_get_machine()["decay_half_time_ms"] == expected_ms
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur)
    assert config["decay_half_time_ms"] == expected_ms


def test_decay_half_time_cli_update(qscheduler_test, db_connect):
    qs = qscheduler_test
    qs.start()
    qs.stop(kill=False)

    r = qs.update_machine("--decay-half-time=30m")
    assert r.returncode == 0, r.stderr
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur)
    assert config["decay_half_time_ms"] == 1_800_000

    qs.restart()
    assert qs.api_get_machine()["decay_half_time_ms"] == 1_800_000


@pytest.mark.parametrize("value", ["0s", "0ms", "1us", "500us", "999us"])
def test_decay_half_time_cli_rejects_below_1ms(qscheduler_test, db_connect, value):
    qs = qscheduler_test
    qs.config(decay_half_time="2h")
    qs.start()
    qs.stop(kill=False)

    r = qs.update_machine(f"--decay-half-time={value}")
    assert r.returncode != 0
    assert "decay_half_time must be at least 1 ms" in r.stderr
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur)
    assert config["decay_half_time_ms"] == 7_200_000

    r = qs._cli("machine", "add", "second", f"--decay-half-time={value}", "test")
    assert r.returncode != 0
    assert "decay_half_time must be at least 1 ms" in r.stderr
    with db_connect.cursor() as cur:
        cur.execute("SELECT count(*) FROM machines WHERE name = 'second'")
        assert cur.fetchone()[0] == 0


@pytest.mark.parametrize("value", ["soon", "-1m", ""])
def test_decay_half_time_cli_rejects_malformed(qscheduler_test, value):
    qs = qscheduler_test
    qs.start()
    qs.stop(kill=False)
    assert qs.update_machine(f"--decay-half-time={value}").returncode != 0


def test_decay_half_time_api_add(qscheduler_test, db_connect):
    qs = qscheduler_test
    qs.start()
    info = qs.api_add_machine("second", decay_half_time_ms=1).json()
    assert info["decay_half_time_ms"] == 1
    assert qs.api_get_machine("second") == info
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur, "second")
    assert config["decay_half_time_ms"] == 1

    qs.restart()
    assert qs.api_get_machine("second")["decay_half_time_ms"] == 1


def test_decay_half_time_api_update(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    info = qs.api_update_machine(decay_half_time_ms=60_000).json()
    assert info["decay_half_time_ms"] == 60_000
    assert qs.api_get_machine()["decay_half_time_ms"] == 60_000

    qs.restart()
    assert qs.api_get_machine()["decay_half_time_ms"] == 60_000

    # An update replaces the whole configuration: omitted fields get their defaults.
    info = qs.api_update_machine(queue_size=1).json()
    assert info["decay_half_time_ms"] == DEFAULT_DECAY_HALF_TIME_MS


@pytest.mark.parametrize("value", [0, 0.5, -1, "90m", 2**64])
def test_decay_half_time_api_rejects_invalid(qscheduler_test, db_connect, value):
    qs = qscheduler_test
    qs.start()
    qs.api_update_machine(decay_half_time_ms=value, expect_status=422)
    qs.api_add_machine("second", decay_half_time_ms=value, expect_status=422)

    # Nothing changed
    assert qs.api_get_machine()["decay_half_time_ms"] == DEFAULT_DECAY_HALF_TIME_MS
    assert [m["name"] for m in qs.api_list_machines()] == [TEST_MACHINE_NAME]
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur)
    assert "decay_half_time_ms" not in config


def test_decay_half_time_is_documented_in_openapi(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    spec = requests.get(qs.url("api-docs/openapi.json"), timeout=5).json()
    schemas = spec["components"]["schemas"]
    field = schemas["MachineSettings"]["properties"]["decay_half_time_ms"]
    assert field["default"] == DEFAULT_DECAY_HALF_TIME_MS
    assert field["minimum"] == 1
    assert "decay_half_time_ms" in schemas["MachineResponse"]["required"]


def test_api_update_machine_closes_open_session(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    session_id = qs.new_session(time_limit=30)
    qs.wait_for_session_open(session_id)
    task_id = qs.submit(TT().compute_time(10), session_id=session_id)
    qs.wait_for_running(task_id)

    qs.api_update_machine(queue_size=3)
    qs.wait_for_session_closed(session_id)
    qs.wait_for_cancelled(task_id)
    # The machine keeps working afterwards
    task_id = qs.submit(TT())
    qs.wait_for_finished(task_id)


def test_api_update_machine_backend(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    iqm = {
        "type": "iqm",
        "url": "http://127.0.0.1:1",
        "token": "secret",
        "machine_name": "garnet",
        "poll_interval_ms": 1_000,
    }
    info = qs.api_update_machine(backend=iqm).json()
    assert info["backend"] == {
        "type": "iqm",
        "url": "http://127.0.0.1:1",
        "machine_name": "garnet",
        "poll_interval_ms": 1_000,
    }
    assert "secret" not in json.dumps(qs.api_list_machines())
    qs.get_machine_about(expect_error=500)

    qs.api_update_machine(backend={**iqm, "poll_interval_ms": 0}, expect_status=422)
    qs.api_update_machine()
    assert qs.get_machine_about() == {"type": "test", "version": "1.0"}


def test_api_update_suspended_machine(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    qs.suspend_machine("maintenance")
    info = qs.api_update_machine(queue_size=3).json()
    assert info["suspension"]["message"] == "maintenance"
    qs.submit(TT(), expect_error=409)
    qs.resume_machine()
    task_id = qs.submit(TT())
    qs.wait_for_finished(task_id)


def test_api_remove_machine(qscheduler_test, db_connect):
    qs = qscheduler_test
    qs.start()
    qs.api_add_machine("second")
    assert qs.api_remove_machine("second").json() == {"tasks": 0, "sessions": 0}
    qs.api_remove_machine("second", expect_status=404)
    qs.submit(TT(), machine="second", expect_error=422)
    with db_connect.cursor() as cur:
        assert _count(cur, "machines") == 1

    finished = qs.submit(TT())
    qs.wait_for_finished(finished)
    running = qs.submit(TT().compute_time(10))
    qs.wait_for_running(running)
    r = qs.api_remove_machine(expect_status=409)
    assert "2 task(s) and 0 session(s)" in r.text
    # Not removed: the machine still works
    task_id = qs.submit(TT())
    qs.wait_for_finished(task_id)

    assert qs.api_remove_machine(force=True).json() == {"tasks": 3, "sessions": 0}
    with db_connect.cursor() as cur:
        assert _count(cur, "machines") == 0
        assert _count(cur, "tasks") == 0
    qs.get_machine_about(expect_error=404)
    for task_id in (finished, running):
        r = requests.get(qs.url(f"tasks/{task_id}"), timeout=5)
        assert r.status_code == 404, r.text
    assert qs.api_list_machines() == []

    qs.restart()
    assert qs.api_list_machines() == []


def test_api_admin_auth(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    qs.admin_request("GET", "machines", token="wrong", expect_status=401)
    qs.admin_request("GET", "notifiers", token="", expect_status=401)
    qs.admin_request(
        "DELETE", f"machine/{TEST_MACHINE_NAME}", token="wrong", expect_status=401
    )
    assert len(qs.api_list_machines()) == 1

    qs.stop()
    qs.config(admin_token=None)
    qs.restart()
    qs.admin_request("GET", "machines", token="anything", expect_status=403)


# Session shares


SHARED = {"min_share": 200, "max_share": 600, "share_step": 100}
# As reported: with the default alpha.
SHARED_WITH_ALPHA = {**SHARED, "alpha": 0.3}


def test_api_machine_session_shares(qscheduler_test, db_connect):
    qs = qscheduler_test
    qs.start()
    info = qs.api_add_machine(
        "second",
        allow_exclusive_sessions=False,
        allow_shared_sessions=True,
        shared_sessions=SHARED,
    ).json()
    assert info["allow_exclusive_sessions"] is False
    assert info["shared_sessions"] == SHARED_WITH_ALPHA
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur, "second")
    assert config["allow_exclusive_sessions"] is False
    assert config["shared_sessions"] == SHARED
    qs.new_session(time_limit=10, machine="second", expect_error=422)
    qs.new_session(time_limit=10, machine="second", share=300)

    qs.restart()
    assert qs.api_get_machine("second") == info

    # Like every setting, omitted from an update means the default: no shared sessions.
    info = qs.api_update_machine("second").json()
    assert info["allow_exclusive_sessions"] is True
    assert info["allow_shared_sessions"] is False
    assert info["shared_sessions"] == DEFAULT_SHARED
    qs.new_session(time_limit=10, machine="second", share=300, expect_error=422)
    qs.new_session(time_limit=10, machine="second")


@pytest.mark.parametrize(
    "shared",
    [
        {"min_share": 0, "max_share": 0, "share_step": 100},
        {"min_share": 150},
        {"min_share": 600, "max_share": 500, "share_step": 100},
        {"min_share": 100, "max_share": 1100, "share_step": 100},
        {"min_share": 100, "max_share": 500, "share_step": 0},
        {"min_share": 150, "max_share": 500, "share_step": 100},
        {"min_share": 100, "max_share": 550, "share_step": 100},
        {"min_share": 100, "max_share": 500, "share_step": 100, "extra": 1},
        {"min_share": 100, "max_share": 500, "share_step": 100, "alpha": -0.1},
        {"min_share": 100, "max_share": 500, "share_step": 100, "alpha": 11},
    ],
)
def test_api_machine_invalid_session_shares(qscheduler_test, shared):
    qs = qscheduler_test
    qs.start()
    qs.api_add_machine("second", shared_sessions=shared, expect_status=422)


def test_api_machine_session_alphas(qscheduler_test, db_connect):
    qs = qscheduler_test
    qs.start()
    shared = {**SHARED, "alpha": 1.2}
    info = qs.api_add_machine(
        "second", exclusive_session_alpha=0.5, shared_sessions=shared
    ).json()
    assert info["exclusive_session_alpha"] == 0.5
    assert info["shared_sessions"] == shared
    with db_connect.cursor() as cur:
        _, config = _machine_row(cur, "second")
    assert config["exclusive_session_alpha"] == 0.5
    assert config["shared_sessions"] == shared
    qs.restart()
    assert qs.api_get_machine("second") == info


@pytest.mark.parametrize("alpha", [-1, 10.5])
def test_api_machine_invalid_exclusive_session_alpha(qscheduler_test, alpha):
    qs = qscheduler_test
    qs.start()
    qs.api_add_machine("second", exclusive_session_alpha=alpha, expect_status=422)


def test_cli_machine_session_shares(qscheduler_test):
    qs = qscheduler_test
    qs.config(allow_exclusive_sessions=False, shared_sessions=(100, 1000, 100))
    qs.start()
    info = qs.api_get_machine()
    assert info["allow_exclusive_sessions"] is False
    assert info["shared_sessions"] == {
        "min_share": 100,
        "max_share": 1000,
        "share_step": 100,
        "alpha": 0.3,
    }
    assert info["exclusive_session_alpha"] == 1.0
    qs.stop(kill=False)

    # Every share option can be given alone.
    r = qs.update_machine("--shared-sessions", "--min-session-share=200")
    assert r.returncode == 0, r.stderr
    qs.restart()
    info = qs.api_get_machine()
    assert info["allow_shared_sessions"] is True
    assert info["shared_sessions"] == {**DEFAULT_SHARED, "min_share": 200}
    qs.stop(kill=False)
    r = qs.update_machine(
        "--min-session-share=300", "--max-session-share=200", "--session-share-step=100"
    )
    assert r.returncode != 0
    assert "min_share <= max_share" in r.stderr
