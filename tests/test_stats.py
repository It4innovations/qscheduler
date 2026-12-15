"""Public, anonymized machine statistics (`GET /stats`)."""

import json
import time

from utils import TEST_MACHINE_NAME, TEST_PROJECT
from utils import TestTask as TT

BUCKETS = 6 * 60 // 2


def _wait_stats(qs, predicate, timeout=5.0, machine=TEST_MACHINE_NAME):
    """The DB is updated asynchronously after a state change: polls until `predicate` holds for
    the machine's entry, and returns it."""
    deadline = time.monotonic() + timeout
    while True:
        entry = qs.get_machine_stats(machine)
        if predicate(entry):
            return entry
        assert time.monotonic() < deadline, f"stats never matched: {entry}"
        time.sleep(0.1)


def _recent(entry, key):
    """Highest value of `key` in the last two buckets: a test may cross a bucket boundary."""
    return max(b[key] for b in entry["buckets"][-2:])


def test_stats_public_and_idle(qscheduler_test):
    qs = qscheduler_test
    qs.config(admin_token=None)
    qs.start()
    stats = qs.get_stats()
    assert stats["bucket_secs"] == 120
    assert "generated_at" in stats
    assert [m["name"] for m in stats["machines"]] == [TEST_MACHINE_NAME]
    entry = stats["machines"][0]
    assert len(entry["buckets"]) == BUCKETS
    assert entry["sessions"] == []
    for b in entry["buckets"]:
        assert b["task_utilization"] == 0
        assert b["session_utilization"] == 0
        assert b["waiting_tasks"] == 0
        assert b["active_users"] == 0


def test_stats_lists_all_machines_sorted(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    qs.api_add_machine("aaa")
    names = [m["name"] for m in qs.get_stats()["machines"]]
    assert names == sorted(["aaa", TEST_MACHINE_NAME])


def test_stats_tasks(qscheduler_test):
    qs = qscheduler_test
    qs.config(queue_size=1)
    qs.start()
    first = qs.submit(TT().compute_time(1.0), user="alice")
    qs.wait_for_running(first)
    waiting = [qs.submit(TT().compute_time(0.1), user="bob") for _ in range(3)]

    entry = qs.get_machine_stats()
    last = entry["buckets"][-1]
    assert last["waiting_tasks"] >= 3
    assert last["active_users"] == 2
    assert _recent(entry, "task_utilization") > 0

    for t in waiting:
        qs.wait_for_finished(t)
    text = json.dumps(qs.get_stats())
    for secret in ("alice", "bob", TEST_PROJECT):
        assert secret not in text


def test_stats_survive_restart(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    task = qs.submit(TT().compute_time(0.5))
    qs.wait_for_finished(task)
    qs.restart()
    entry = qs.get_machine_stats()
    assert _recent(entry, "task_utilization") > 0
    assert _recent(entry, "active_users") == 1


def test_stats_sessions(qscheduler_test):
    qs = qscheduler_test
    qs.config(shared_sessions=(100, 1000, 100))
    qs.start()
    shared = qs.new_session(time_limit=60, share=500, owner="carol")
    qs.wait_for_session_open(shared)
    entry = _wait_stats(qs, lambda e: len(e["sessions"]) == 1)
    assert entry["sessions"] == [
        {
            "opened_at": entry["sessions"][0]["opened_at"],
            "closed_at": None,
            "share_per_mille": 500,
        }
    ]
    assert _recent(entry, "session_utilization") > 0
    assert entry["buckets"][-1]["session_utilization"] <= 0.5

    qs.cancel_session(shared)
    qs.wait_for_session_closed(shared)
    exclusive = qs.new_session(time_limit=60)
    qs.wait_for_session_open(exclusive)
    # Queued behind the open exclusive session: never opened, so not listed.
    queued = qs.new_session(time_limit=60)
    assert qs.get_session(queued)["state"] == "waiting"

    entry = _wait_stats(
        qs,
        lambda e: len(e["sessions"]) == 2 and e["sessions"][0]["closed_at"] is not None,
    )
    first, second = entry["sessions"]
    assert first["share_per_mille"] == 500
    assert first["opened_at"] <= first["closed_at"]
    assert second == {
        "opened_at": second["opened_at"],
        "closed_at": None,
        "share_per_mille": None,
    }
    assert "carol" not in json.dumps(entry)


def test_stats_cached(qscheduler_test):
    qs = qscheduler_test
    qs.config(stats_cache_ttl=None)  # the service's default: 1 minute
    qs.start()
    before = qs.get_stats()
    task = qs.submit(TT())
    qs.wait_for_finished(task)
    assert qs.get_stats() == before
