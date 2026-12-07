"""State restoration after a crash/restart.

Each test sets up some state, abruptly kills the service (SIGKILL, so nothing is
flushed on shutdown), then starts a fresh process against the same database and
asserts the state was rebuilt from the database.
"""

import time
from datetime import datetime

import pytest
from utils import KIB, MIB, padded_payload
from utils import TestTask as TT


def test_restore_running_task(qscheduler_test):
    """A task already submitted to the backend is re-attached and finishes."""
    qs = qscheduler_test
    qs.start()

    task_id = qs.submit(TT().compute_time(3))
    qs.wait_for_running(task_id)

    qs.restart()

    # On restart the task has a backend_id, so it is re-attached to the backend;
    # the test backend re-runs it from its payload and it finishes.
    qs.wait_for_finished(task_id)


def test_restore_task_time_limit(qscheduler_test):
    """A running task's time limit counts from its original start across a restart."""
    qs = qscheduler_test
    qs.config(limit_check_interval=1)
    qs.start()

    task_id = qs.submit(TT().compute_time(30), time_limit_ms=4_000)
    qs.wait_for_running(task_id)
    started_at = qs.get_task(task_id)["started_at"]
    assert started_at is not None

    qs.restart()

    qs.wait_for_failed(task_id)
    info = qs.get_task(task_id)
    assert info["error"] == "Task time limit exceeded"
    assert info["started_at"] == started_at


def test_restore_running_project_task_accounted_once(qscheduler_test):
    """A running project task isn't double-charged across a crash: `in_flight` is never
    persisted, so the resumed task is charged once from `started_at`, and only its exact exec
    time is ever confirmed."""
    qs = qscheduler_test
    qs.config(limit_check_interval=1)
    qs.start(add_test_project=False)
    # One charge from started_at (~1.5s before the crash + ~5s re-run by the test backend)
    # stays below the limit; charging it twice would exceed it and fail the task.
    qs.add_project("p", limit_ms=10_000)

    task_id = qs.submit(TT().compute_time(5), project="p")
    qs.wait_for_running(task_id)
    time.sleep(1.5)

    qs.restart()
    time.sleep(2.5)
    assert qs.get_project("p")["consumed_ms"] == 0

    qs.wait_for_finished(task_id)
    exec_ms = qs.get_task(task_id)["exectime_ms"]
    assert abs(qs.get_project("p")["consumed_ms"] - exec_ms) < 100

    # The DB value (restored after another restart) matches too. Not a crash this time: the API
    # reports the task finished a bit before that is in the DB, and a crash in between would
    # lose it.
    qs.restart(kill=False)
    assert abs(qs.get_project("p")["consumed_ms"] - exec_ms) < 100


def test_restore_waiting_task(qscheduler_test):
    """A task still waiting in the queue is re-queued and runs after a restart."""
    qs = qscheduler_test
    qs.config(queue_size=1)
    qs.start()

    # t1 occupies the only slot; t2 stays queued and is never sent to the backend.
    t1 = qs.submit(TT().compute_time(3))
    qs.wait_for_running(t1)
    t2 = qs.submit(TT())
    assert qs.get_task_state(t2) == "waiting"

    qs.restart()

    # t1 (running) is re-attached, t2 (waiting) is re-queued; both complete.
    qs.wait_for_finished(t2)
    qs.wait_for_finished(t1)


def test_restore_closes_running_session(qscheduler_test):
    """An open session is closed and all of its tasks are cancelled on restart."""
    qs = qscheduler_test
    qs.start()

    session_id = qs.new_session(time_limit=30)
    qs.wait_for_session_open(session_id)
    task_id = qs.submit(TT().compute_time(30), session_id=session_id)
    qs.wait_for_running(task_id)

    qs.restart()

    qs.wait_for_session_closed(session_id)
    qs.wait_for_cancelled(task_id)


def _restore_running(qs):
    task = qs.submit(None, payload=_restore_payload(), user="alice")
    qs.wait_for_running(task)
    return task


def _restore_waiting(qs):
    blocker = qs.submit(TT().compute_time(60), user="bob")
    qs.wait_for_running(blocker)
    task = qs.submit(None, payload=_restore_payload(), user="alice")
    qs.assert_task_waiting(task)
    return task


def _restore_session_running(qs):
    session_id = qs.new_session(time_limit=30, owner="bob")
    qs.wait_for_session_open(session_id)
    task = qs.submit(
        None, payload=_restore_payload(), session_id=session_id, user="alice"
    )
    qs.wait_for_running(task)
    return task


def _restore_session_orphan(qs):
    """A task of an open session never submitted to the backend: the restore cancels it without
    keeping it in memory."""
    session_id = qs.new_session(time_limit=30, owner="bob")
    qs.wait_for_session_open(session_id)
    blocker = qs.submit(TT().compute_time(60), session_id=session_id, user="bob")
    qs.wait_for_running(blocker)
    task = qs.submit(
        None, payload=_restore_payload(), session_id=session_id, user="alice"
    )
    qs.assert_task_waiting(task)
    return task


def _restore_payload():
    return padded_payload(400 * KIB, TT().compute_time(60))


@pytest.mark.parametrize(
    "setup",
    [
        _restore_running,
        _restore_waiting,
        _restore_session_running,
        _restore_session_orphan,
    ],
    ids=["running", "waiting", "session_running", "session_orphan"],
)
def test_restore_gives_user_full_allowance_back(qscheduler_test, setup):
    """Whichever way a task goes through `Core::restore`, once it has ended its user has both
    limits fully available: nothing stays counted that nothing would uncount."""
    qs = qscheduler_test
    qs.config(queue_size=1, max_user_active_items=2, max_user_active_payload="1M")
    qs.start()

    task = setup(qs)
    qs.restart()

    # The restore cancels the tasks of a session on its own.
    if qs.get_task(task).get("session") is None:
        qs.cancel_task(task)
    qs.wait_for_cancelled(task)

    # The whole limit of active tasks is free...
    tasks = [qs.submit(TT().compute_time(60), user="alice") for _ in range(2)]
    qs.submit(TT(), user="alice", expect_error=429)
    for t in tasks:
        qs.cancel_task(t)
        qs.wait_for_cancelled(t)

    # ... and so is the whole limit of payload bytes.
    qs.submit(None, payload=padded_payload(MIB, TT().compute_time(60)), user="alice")
    qs.submit(TT(), user="alice", expect_error=429)


def test_restore_keeps_user_payload_size(qscheduler_test):
    """Running and waiting tasks keep their bytes counted, exactly once, across restarts."""
    qs = qscheduler_test
    qs.config(queue_size=1, max_user_active_payload="1M")
    qs.start()

    running = qs.submit(None, payload=_restore_payload(), user="alice")
    qs.wait_for_running(running)
    waiting = qs.submit(None, payload=_restore_payload(), user="alice")
    qs.assert_task_waiting(waiting)
    free = MIB - 2 * 400 * KIB

    for _ in range(2):
        qs.restart()
        qs.submit(
            None, payload=padded_payload(free + 1), user="alice", expect_error=429
        )

    qs.submit(None, payload=padded_payload(free, TT().compute_time(60)), user="alice")
    qs.submit(TT(), user="alice", expect_error=429)


def test_machine_update_keeps_user_payload_size(qscheduler_test):
    """Updating a machine restores its tasks; their bytes must not be counted twice."""
    qs = qscheduler_test
    qs.config(queue_size=1, max_user_active_payload="1M")
    qs.start()

    running = qs.submit(None, payload=_restore_payload(), user="alice")
    qs.wait_for_running(running)
    waiting = qs.submit(None, payload=_restore_payload(), user="alice")
    qs.assert_task_waiting(waiting)
    free = MIB - 2 * 400 * KIB

    qs.api_update_machine(queue_size=1)

    qs.submit(None, payload=padded_payload(free + 1), user="alice", expect_error=429)
    qs.submit(None, payload=padded_payload(free, TT().compute_time(60)), user="alice")


def test_machine_removal_releases_user_payload_size(qscheduler_test):
    qs = qscheduler_test
    qs.config(max_user_active_payload="1M")
    qs.start()
    qs.api_add_machine("second")

    qs.submit(None, payload=_restore_payload(), machine="second", user="alice")
    qs.api_remove_machine("second", force=True)

    qs.submit(None, payload=padded_payload(MIB, TT().compute_time(60)), user="alice")


def test_restore_keeps_waiting_session_counted(qscheduler_test):
    """A session re-queued by a restart stays counted for its owner, exactly once."""
    qs = qscheduler_test
    qs.config(queue_size=1, max_user_active_items=2)
    qs.start()

    qs.wait_for_running(qs.submit(TT().compute_time(60), user="bob"))
    qs.new_session(time_limit=60, owner="alice")

    for _ in range(2):
        qs.restart()

    qs.new_session(time_limit=60, owner="alice")
    qs.new_session(time_limit=60, owner="alice", expect_error=429)


def test_restore_releases_closed_open_session(qscheduler_test):
    """An open session is closed by a restart, so it no longer counts for its owner."""
    qs = qscheduler_test
    qs.config(max_user_active_items=1)
    qs.start()

    session_id = qs.new_session(time_limit=60, owner="alice")
    qs.wait_for_session_open(session_id)

    qs.restart()
    qs.wait_for_session_closed(session_id)

    qs.new_session(time_limit=60, owner="alice")
    qs.new_session(time_limit=60, owner="alice", expect_error=429)


def test_machine_update_keeps_waiting_session_counted(qscheduler_test):
    qs = qscheduler_test
    qs.config(queue_size=1, max_user_active_items=2)
    qs.start()

    qs.wait_for_running(qs.submit(TT().compute_time(60), user="bob"))
    qs.new_session(time_limit=60, owner="alice")

    qs.api_update_machine(queue_size=1)

    qs.new_session(time_limit=60, owner="alice")
    qs.new_session(time_limit=60, owner="alice", expect_error=429)


def test_machine_update_releases_open_session(qscheduler_test):
    qs = qscheduler_test
    qs.config(max_user_active_items=1)
    qs.start()

    session_id = qs.new_session(time_limit=60, owner="alice")
    qs.wait_for_session_open(session_id)

    qs.api_update_machine()
    qs.wait_for_session_closed(session_id)

    qs.new_session(time_limit=60, owner="alice")
    qs.new_session(time_limit=60, owner="alice", expect_error=429)


def test_machine_removal_releases_sessions(qscheduler_test):
    qs = qscheduler_test
    qs.config(queue_size=1, max_user_active_items=2)
    qs.start()
    qs.api_add_machine("second")

    opened = qs.new_session(time_limit=60, owner="alice", machine="second")
    qs.wait_for_session_open(opened)
    qs.new_session(time_limit=60, owner="alice", machine="second")
    qs.new_session(time_limit=60, owner="alice", expect_error=429)

    qs.api_remove_machine("second", force=True)

    qs.new_session(time_limit=60, owner="alice")
    qs.new_session(time_limit=60, owner="alice")
    qs.new_session(time_limit=60, owner="alice", expect_error=429)


def test_restore_waiting_session(qscheduler_test):
    """A session queued but never opened is re-queued and opens after a restart."""
    qs = qscheduler_test
    qs.config(queue_size=1)
    qs.start()

    # Keep the machine busy so the session stays queued (waiting), not opened.
    t1 = qs.submit(TT().compute_time(2))
    qs.wait_for_running(t1)
    session_id = qs.new_session(time_limit=30, owner="dave")
    assert qs.get_session_state(session_id) == "waiting"

    qs.restart()
    assert qs.get_session(session_id)["owner"] == "dave"

    # Once the restored task frees the slot, the restored session opens.
    qs.wait_for_session_open(session_id)


def test_restore_finished_task_reachable_via_db(qscheduler_test):
    """A finished task is evicted from Core's in-memory state across a restart
    (Core::restore only reloads non-terminal rows), but GET /tasks/{id} still returns
    it via the DB fallback."""
    qs = qscheduler_test
    qs.start()

    task_id = qs.submit(TT())
    qs.wait_for_finished(task_id)
    before = qs.get_task(task_id)

    qs.restart()

    after = qs.get_task(task_id)
    assert after["state"] == "finished"
    assert after["id"] == before["id"]
    assert after["user"] == before["user"]
    assert after["machine"] == before["machine"]
    assert after["project"] == before["project"]
    assert after["finished_at"] is not None


def test_restore_dangling_session_closed_at_last_checkpoint(qscheduler_test):
    """A session that crashes while open, after several periodic checkpoints have
    already landed in the DB, is force-closed on restart using the *last checkpoint's*
    timestamp — not its original opened_at (proving the checkpoint's updated_at is
    actually used, not just a fallback that happens to coincide with it), and not the
    restart time (which would overstate how long it was open by however long the
    process was down)."""
    qs = qscheduler_test
    qs.config(limit_check_interval=1)
    qs.start()

    session_id = qs.new_session(time_limit=60)
    qs.wait_for_session_open(session_id)

    # Let several 1s checkpoints land so the DB's last update is well past opened_at.
    time.sleep(3.5)
    before_kill = time.time()

    # Simulate a crash, then wait a couple of seconds before restarting so the last
    # checkpoint and the restart time are clearly distinguishable.
    qs.stop(kill=True)
    time.sleep(2)
    qs._start_binary(log_name="qscheduler-restart.log")

    info = qs.get_session(session_id)
    assert info["state"] == "closed"
    opened_at = datetime.fromisoformat(info["opened_at"]).timestamp()
    closed_at = datetime.fromisoformat(info["closed_at"]).timestamp()

    assert closed_at - opened_at > 2.5, (
        f"closed_at ({closed_at}) should reflect a later checkpoint, not just fall "
        f"back to opened_at ({opened_at})"
    )
    assert abs(closed_at - before_kill) < 1.5, (
        f"closed_at ({closed_at}) should be near the last checkpoint / kill time "
        f"({before_kill}), not inflated by the delay before restart"
    )


def test_restore_closed_session_reachable_via_db(qscheduler_test):
    """A closed session not referenced by any active task is evicted from Core's
    in-memory state across a restart, but GET /sessions/{id} still returns it via the
    DB fallback."""
    qs = qscheduler_test
    qs.start()

    session_id = qs.new_session(time_limit=1)
    qs.wait_for_session_open(session_id)
    qs.wait_for_session_closed(session_id)
    before = qs.get_session(session_id)

    qs.restart()

    after = qs.get_session(session_id)
    assert after["state"] == "closed"
    assert after["machine"] == before["machine"]
    assert after["project"] == before["project"]
    assert after["closed_at"] is not None
