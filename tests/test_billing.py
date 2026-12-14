"""Billing: nothing may be billed twice.

Every task is billed its own execution time to its project and its user, inside a session or
not. A session is billed a fee, `alpha * max(0, share * open_time - used)`, to its project and its
owner, where `used` counts its tasks' time (running ones included), so the same time is never
billed both as a task's and as the fee.

Each test checks the accounting identities in the DB:

- a project's `consumed_ms` is the sum of its tasks' `exec_time_ms` and its sessions' `fee_ms`;
- it equals the sum of its users' `consumed_ms + unsettled_ms`;
- the API reports the same project consumption as the DB;

and, where the expected amount is known, that it was billed once: e.g. an exclusive session with
alpha 1 costs its project the time it was open, however busy it was.
"""

import time
from datetime import datetime

import pytest
from utils import TEST_PROJECT
from utils import TestTask as TT

# Slack for times measured on both sides of the API (task start/cancel latency, checkpoints).
SLACK_MS = 400


def _db_project(cur, project):
    """`(consumed, task time, fees, users' consumed + unsettled, active items)` of a project,
    in one statement: one consistent snapshot, while the service keeps writing."""
    cur.execute(
        "SELECT p.consumed_ms, "
        "(SELECT COALESCE(SUM(t.exec_time_ms), 0) FROM tasks t WHERE t.project_id = p.id), "
        "(SELECT COALESCE(SUM(s.fee_ms), 0) FROM sessions s WHERE s.project_id = p.id), "
        "(SELECT COALESCE(SUM(c.consumed_ms + c.unsettled_ms), 0) FROM user_consumption c "
        " WHERE c.project_id = p.id), "
        # Tasks not yet ended in the DB (submitted ones are 'waiting' too) and open sessions.
        "(SELECT count(*) FROM tasks t WHERE t.project_id = p.id AND t.state = 'waiting') + "
        "(SELECT count(*) FROM sessions s WHERE s.project_id = p.id AND s.closed_at IS NULL) "
        "FROM projects p WHERE p.name = %s",
        [project],
    )
    return tuple(int(v) for v in cur.fetchone())


def _db_user(cur, user, project=TEST_PROJECT):
    cur.execute(
        "SELECT COALESCE(SUM(c.consumed_ms), 0), COALESCE(SUM(c.unsettled_ms), 0) "
        "FROM user_consumption c JOIN users u ON u.id = c.user_id "
        "JOIN projects p ON p.id = c.project_id WHERE u.name = %s AND p.name = %s",
        [user, project],
    )
    return tuple(int(v) for v in cur.fetchone())


def _assert_billed_once(qs, db_connect, project=TEST_PROJECT, timeout=10.0):
    """Waits until every task and session has ended in the DB, then checks the identities.
    Returns the project's consumption."""
    deadline = time.monotonic() + timeout
    with db_connect.cursor() as cur:
        while True:
            consumed, task_ms, fee_ms, users_ms, active = _db_project(cur, project)
            settled = active == 0
            if settled and consumed == task_ms + fee_ms == users_ms:
                break
            assert time.monotonic() < deadline, (
                f"not settled ({settled}) or identities broken: consumed {consumed}, "
                f"tasks {task_ms}, fees {fee_ms}, users {users_ms}"
            )
            time.sleep(0.1)
    assert qs.get_project(project)["consumed_ms"] == consumed
    return consumed


def _session_ms(qs, session_id):
    session = qs.get_session(session_id)
    return session.get("exectime_ms", 0), session.get("fee_ms", 0)


def _task_ms(qs, task_id):
    return qs.get_task(task_id).get("exectime_ms", 0)


def _ms_between(start: str, end: str) -> float:
    return (
        datetime.fromisoformat(end) - datetime.fromisoformat(start)
    ).total_seconds() * 1000


def _idle_before_ms(qs, session_id, task_id):
    """How long the session was open before its task started executing: idle time, the task
    waited to start (under load, a while)."""
    opened_at = qs.get_session(session_id)["opened_at"]
    return _ms_between(opened_at, qs.get_task(task_id)["started_at"])


def _start(qs, **options):
    qs.config(limit_check_interval=1, **options)
    qs.start()


# Tasks outside sessions


def test_pool_tasks_billed_once(qscheduler_test, db_connect):
    qs = qscheduler_test
    _start(qs, queue_size=2)
    tasks = {
        "alice": [qs.submit(TT().compute_time(0.3), user="alice") for _ in range(2)],
        "bob": [qs.submit(TT().compute_time(0.2), user="bob") for _ in range(3)],
    }
    for ids in tasks.values():
        for t in ids:
            qs.wait_for_finished(t)

    consumed = _assert_billed_once(qs, db_connect)
    with db_connect.cursor() as cur:
        for user, ids in tasks.items():
            assert _db_user(cur, user) == (sum(_task_ms(qs, t) for t in ids), 0)
    assert consumed == sum(_task_ms(qs, t) for ids in tasks.values() for t in ids)


# Exclusive sessions with alpha 1: the project pays the time the session is open, once.


def _assert_costs_open_time(qs, db_connect, session_id, tasks):
    consumed = _assert_billed_once(qs, db_connect)
    open_ms, fee_ms = _session_ms(qs, session_id)
    task_ms = sum(_task_ms(qs, t) for t in tasks)
    assert consumed == fee_ms + task_ms
    # Task time past the close (until the backend confirms a cancel) is billed too.
    assert open_ms - SLACK_MS <= consumed <= open_ms + SLACK_MS, (
        f"open {open_ms} ms, billed {consumed} ms (fee {fee_ms}, tasks {task_ms})"
    )
    return open_ms, fee_ms, task_ms


def test_idle_exclusive_session_billed_open_time(qscheduler_test, db_connect):
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(time_limit=2)
    qs.wait_for_session_closed(session)
    open_ms, fee_ms, _ = _assert_costs_open_time(qs, db_connect, session, [])
    assert fee_ms == pytest.approx(open_ms, abs=2)


def test_busy_then_idle_exclusive_session_billed_open_time(qscheduler_test, db_connect):
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(time_limit=30)
    qs.wait_for_session_open(session)
    tasks = []
    for _ in range(2):
        tasks.append(qs.submit(TT().compute_time(1.2), session_id=session))
        qs.wait_for_finished(tasks[-1])
    time.sleep(1.0)
    qs.cancel_session(session)
    qs.wait_for_session_closed(session)
    _, _, task_ms = _assert_costs_open_time(qs, db_connect, session, tasks)
    assert task_ms >= 2_400


def test_task_running_at_session_deadline_billed_once(qscheduler_test, db_connect):
    """The task runs the whole session: its time is billed, the fee is (about) zero."""
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(time_limit=3)
    qs.wait_for_session_open(session)
    task = qs.submit(TT().compute_time(30), session_id=session)
    qs.wait_for_session_closed(session)
    qs.wait_for_task_state(task, ("cancelled", "failed"))
    _, fee_ms, _ = _assert_costs_open_time(qs, db_connect, session, [task])
    assert fee_ms == pytest.approx(_idle_before_ms(qs, session, task), abs=SLACK_MS)


def test_task_running_when_session_cancelled_billed_once(qscheduler_test, db_connect):
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(time_limit=30)
    qs.wait_for_session_open(session)
    time.sleep(1.0)
    task = qs.submit(TT().compute_time(30), session_id=session)
    qs.wait_for_running(task)
    time.sleep(2.0)
    qs.cancel_session(session)
    qs.wait_for_session_closed(session)
    qs.wait_for_task_state(task, ("cancelled", "failed"))
    _, fee_ms, task_ms = _assert_costs_open_time(qs, db_connect, session, [task])
    # Idle until the task started (1s and how long it waited to start), then 2s of task.
    assert fee_ms == pytest.approx(_idle_before_ms(qs, session, task), abs=SLACK_MS)
    assert task_ms >= 2_000


def test_overlapping_session_tasks_billed_once(qscheduler_test, db_connect):
    """Tasks running at once: each is billed its time and the fee is zero, the total is what
    the backend ran, not that plus the session's time."""
    qs = qscheduler_test
    _start(qs, queue_size=3)
    session = qs.new_session(time_limit=30)
    qs.wait_for_session_open(session)
    tasks = [qs.submit(TT().compute_time(1.5), session_id=session) for _ in range(3)]
    for t in tasks:
        qs.wait_for_finished(t)
    qs.cancel_session(session)
    qs.wait_for_session_closed(session)

    consumed = _assert_billed_once(qs, db_connect)
    open_ms, fee_ms = _session_ms(qs, session)
    task_ms = sum(_task_ms(qs, t) for t in tasks)
    assert consumed == fee_ms + task_ms
    first_start = min(_idle_before_ms(qs, session, t) for t in tasks)
    assert fee_ms <= first_start + SLACK_MS
    assert task_ms >= 4_500 > open_ms


def test_running_session_task_does_not_exhaust_project_early(qscheduler_test):
    """A running task's time counts once towards the project limit: the session ends at its
    deadline, well before the project runs out."""
    qs = qscheduler_test
    _start(qs)
    qs.add_project("p", limit_ms=7_000)
    session = qs.new_session(time_limit=4, project="p")
    qs.wait_for_session_open(session)
    task = qs.submit(TT().compute_time(30), session_id=session)
    qs.wait_for_session_closed(session)
    state = qs.wait_for_task_state(task, ("cancelled", "failed"))
    info = qs.get_task(task)
    assert info.get("error") != "Project time limit exceeded", state
    assert qs.get_session(session)["exectime_ms"] >= 4_000 - SLACK_MS


# Who is billed


def test_session_tasks_billed_to_their_users_and_fee_to_owner(
    qscheduler_test, db_connect
):
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(time_limit=30, owner="alice")
    qs.wait_for_session_open(session)
    time.sleep(0.5)
    tasks = {
        user: qs.submit(TT().compute_time(0.4), session_id=session, user=user)
        for user in ("bob", "carol", "alice")
    }
    for t in tasks.values():
        qs.wait_for_finished(t)
    time.sleep(0.5)
    qs.cancel_session(session)
    qs.wait_for_session_closed(session)

    _assert_billed_once(qs, db_connect)
    _, fee_ms = _session_ms(qs, session)
    assert fee_ms > 0
    with db_connect.cursor() as cur:
        assert _db_user(cur, "bob") == (_task_ms(qs, tasks["bob"]), 0)
        assert _db_user(cur, "carol") == (_task_ms(qs, tasks["carol"]), 0)
        assert _db_user(cur, "alice") == (fee_ms + _task_ms(qs, tasks["alice"]), 0)


# Shared sessions


def test_shared_session_billed_task_time_and_fee(qscheduler_test, db_connect):
    qs = qscheduler_test
    _start(qs, shared_sessions=(100, 1000, 100), shared_session_alpha=0.4)
    session = qs.new_session(time_limit=30, share=500)
    qs.wait_for_session_open(session)
    tasks = []
    for _ in range(2):
        time.sleep(0.8)
        tasks.append(qs.submit(TT().compute_time(0.3), session_id=session))
        qs.wait_for_finished(tasks[-1])
    time.sleep(0.8)
    qs.cancel_session(session)
    qs.wait_for_session_closed(session)

    consumed = _assert_billed_once(qs, db_connect)
    open_ms, fee_ms = _session_ms(qs, session)
    task_ms = sum(_task_ms(qs, t) for t in tasks)
    assert consumed == fee_ms + task_ms
    assert fee_ms == pytest.approx(0.4 * max(0, 0.5 * open_ms - task_ms), abs=5)


def test_shared_session_task_running_at_close_not_billed_as_fee(
    qscheduler_test, db_connect
):
    qs = qscheduler_test
    _start(qs, shared_sessions=(100, 1000, 100), shared_session_alpha=1.0)
    session = qs.new_session(time_limit=30, share=500)
    qs.wait_for_session_open(session)
    task = qs.submit(TT().compute_time(30), session_id=session)
    qs.wait_for_running(task)
    time.sleep(3.0)
    qs.cancel_session(session)
    qs.wait_for_session_closed(session)
    qs.wait_for_task_state(task, ("cancelled", "failed"))

    consumed = _assert_billed_once(qs, db_connect)
    open_ms, fee_ms = _session_ms(qs, session)
    task_ms = _task_ms(qs, task)
    assert consumed == fee_ms + task_ms
    # The task used more than the share all along: a fee only for before it started.
    assert fee_ms <= 0.5 * _idle_before_ms(qs, session, task) + SLACK_MS
    assert task_ms + _idle_before_ms(qs, session, task) == pytest.approx(
        open_ms, abs=SLACK_MS
    )


def test_two_shared_sessions_and_pool_on_one_project(qscheduler_test, db_connect):
    qs = qscheduler_test
    _start(qs, queue_size=3, shared_sessions=(100, 1000, 100))
    sessions = [
        qs.new_session(time_limit=30, share=300, owner=owner)
        for owner in ("alice", "bob")
    ]
    for s in sessions:
        qs.wait_for_session_open(s)
    tasks = [qs.submit(TT().compute_time(0.2), user="carol") for _ in range(6)]
    for s in sessions:
        tasks += [qs.submit(TT().compute_time(0.2), session_id=s) for _ in range(4)]
    for t in tasks:
        qs.wait_for_finished(t)
    for s in sessions:
        qs.cancel_session(s)
        qs.wait_for_session_closed(s)

    consumed = _assert_billed_once(qs, db_connect)
    fees = sum(_session_ms(qs, s)[1] for s in sessions)
    assert consumed == fees + sum(_task_ms(qs, t) for t in tasks)


# Session endings other than the deadline or a cancel


def test_suspension_with_running_session_task_billed_once(qscheduler_test, db_connect):
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(time_limit=30)
    qs.wait_for_session_open(session)
    task = qs.submit(TT().compute_time(30), session_id=session)
    qs.wait_for_running(task)
    time.sleep(2.0)
    qs.suspend_machine("maintenance", cancel="all")
    qs.wait_for_session_closed(session)
    qs.wait_for_failed(task)
    _, fee_ms, _ = _assert_costs_open_time(qs, db_connect, session, [task])
    assert fee_ms == pytest.approx(_idle_before_ms(qs, session, task), abs=SLACK_MS)


def test_restart_with_running_session_task_keeps_identities(
    qscheduler_test, db_connect
):
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(time_limit=30)
    qs.wait_for_session_open(session)
    time.sleep(1.0)
    task = qs.submit(TT().compute_time(30), session_id=session)
    qs.wait_for_running(task)
    time.sleep(1.5)
    restart_started = time.monotonic()
    qs.restart(kill=False)
    restart_ms = (time.monotonic() - restart_started) * 1000
    qs.wait_for_session_closed(session)
    qs.wait_for_task_state(task, ("cancelled", "failed"))

    consumed = _assert_billed_once(qs, db_connect)
    open_ms, fee_ms = _session_ms(qs, session)
    # The fee covers the time before the task started only; the task is billed what the backend
    # reports for it.
    assert fee_ms == pytest.approx(_idle_before_ms(qs, session, task), abs=SLACK_MS)
    assert consumed <= open_ms + restart_ms + SLACK_MS


def test_reconfiguration_with_running_session_task_keeps_identities(
    qscheduler_test, db_connect
):
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(time_limit=30)
    qs.wait_for_session_open(session)
    task = qs.submit(TT().compute_time(30), session_id=session)
    qs.wait_for_running(task)
    time.sleep(1.5)
    qs.api_update_machine(limit_check_interval_ms=1_000)
    qs.wait_for_session_closed(session)
    qs.wait_for_task_state(task, ("cancelled", "failed"))

    consumed = _assert_billed_once(qs, db_connect)
    open_ms, fee_ms = _session_ms(qs, session)
    assert fee_ms == pytest.approx(_idle_before_ms(qs, session, task), abs=SLACK_MS)
    # The test backend loses a running task across the reconfiguration (it re-runs and cancels
    # it at once, reporting no time), so only the upper bound is checked here.
    assert consumed <= open_ms + SLACK_MS


# The project's consumption never decreases


def test_project_consumption_never_decreases(qscheduler_test, db_connect):
    """Tasks of other users finishing in a session lower its fee, never the project total."""
    qs = qscheduler_test
    _start(qs, shared_sessions=(100, 1000, 100), shared_session_alpha=0.8)
    session = qs.new_session(time_limit=30, share=300, owner="alice")
    qs.wait_for_session_open(session)
    time.sleep(1.5)
    tasks = [
        qs.submit(TT().compute_time(0.4), session_id=session, user="bob")
        for _ in range(4)
    ]
    api, db = [], []
    with db_connect.cursor() as cur:
        while any(qs.get_task_state(t) != "finished" for t in tasks) or len(api) < 10:
            api.append(qs.get_project(TEST_PROJECT)["consumed_ms"])
            db.append(_db_project(cur, TEST_PROJECT)[0])
            time.sleep(0.05)
    assert api == sorted(api)
    assert db == sorted(db)
    qs.cancel_session(session)
    qs.wait_for_session_closed(session)
    _assert_billed_once(qs, db_connect)


# Fair share: the owner of a session is charged its cost once


def _debug_usage_s(qs, user):
    (machine,) = qs.api_debug_scheduler()["machines"]
    return next((u["usage_s"] for u in machine["users"] if u["user"] == user), 0.0)


def test_session_owner_charged_open_time_once_in_fair_share(qscheduler_test):
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(time_limit=30, owner="alice")
    qs.wait_for_session_open(session)
    time.sleep(1.0)
    task = qs.submit(TT().compute_time(1.5), session_id=session, user="bob")
    qs.wait_for_finished(task)
    time.sleep(1.0)
    qs.cancel_session(session)
    qs.wait_for_session_closed(session)

    open_s = qs.get_session(session)["exectime_ms"] / 1000
    # The task's time and the fee, together the open time: not the open time plus the task.
    assert _debug_usage_s(qs, "alice") == pytest.approx(open_s, abs=SLACK_MS / 1000)
    # The session's owner pays in fair share, not the task's user.
    assert _debug_usage_s(qs, "bob") == 0.0


def test_reconfiguration_does_not_charge_session_owner_twice(qscheduler_test):
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(time_limit=30, owner="alice")
    qs.wait_for_session_open(session)
    time.sleep(3.0)
    before = _debug_usage_s(qs, "alice")
    assert before >= 1.0
    qs.api_update_machine(limit_check_interval_ms=1_000)
    qs.wait_for_session_closed(session)
    open_s = qs.get_session(session)["exectime_ms"] / 1000
    after = _debug_usage_s(qs, "alice")
    # Charged as the session ran, up to its close: about its open time, not twice that.
    assert after == pytest.approx(open_s, abs=SLACK_MS / 1000)


@pytest.mark.parametrize("ending", ["deadline", "cancel", "suspension"])
def test_session_owner_charged_running_task_at_close_once(qscheduler_test, ending):
    """A task still running when its session closes: the owner is charged its time at the
    close, and not again when the backend reports it ended."""
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(
        time_limit=3 if ending == "deadline" else 30, owner="alice"
    )
    qs.wait_for_session_open(session)
    task = qs.submit(TT().compute_time(30), session_id=session, user="bob")
    qs.wait_for_running(task)
    if ending == "cancel":
        time.sleep(2.0)
        qs.cancel_session(session)
    elif ending == "suspension":
        time.sleep(2.0)
        qs.suspend_machine("maintenance", cancel="all")
    qs.wait_for_session_closed(session)
    qs.wait_for_task_state(task, ("cancelled", "failed"))
    time.sleep(0.3)

    open_s = qs.get_session(session)["exectime_ms"] / 1000
    assert _debug_usage_s(qs, "alice") == pytest.approx(open_s, abs=SLACK_MS / 1000)
    assert _debug_usage_s(qs, "bob") == 0.0
