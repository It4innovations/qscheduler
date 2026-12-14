"""Session shares: exclusive sessions and shared ones, with a share of the machine in thousandths."""

import time

import pytest
from utils import TEST_PROJECT
from utils import TestTask as TT


def _start(qs, shared=(100, 1000, 100), **options):
    qs.config(shared_sessions=shared, **options)
    qs.start()


# Requests


def test_session_is_exclusive_by_default(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    default = qs.new_session(time_limit=10)
    explicit = qs.new_session(time_limit=10, share="exclusive")
    assert qs.get_session(default)["share"] == "exclusive"
    assert qs.get_session(explicit)["share"] == "exclusive"


def test_shared_sessions_not_allowed_by_default(qscheduler_test):
    qs = qscheduler_test
    qs.start()
    r = qs.new_session(time_limit=10, share=500, expect_error=422)
    assert "does not allow shared sessions" in r.text


def test_exclusive_sessions_can_be_disallowed(qscheduler_test):
    qs = qscheduler_test
    _start(qs, allow_exclusive_sessions=False)
    r = qs.new_session(time_limit=10, expect_error=422)
    assert "does not allow exclusive sessions" in r.text
    qs.new_session(time_limit=10, share="exclusive", expect_error=422)
    session = qs.new_session(time_limit=10, share=500)
    assert qs.get_session(session)["share"] == 500


@pytest.mark.parametrize("share", [100, 700, 250])
def test_share_outside_machine_range_rejected(qscheduler_test, share):
    qs = qscheduler_test
    _start(qs, shared=(200, 600, 100))
    r = qs.new_session(time_limit=10, share=share, expect_error=422)
    assert "from 200 to 600 thousandths, in steps of 100" in r.text


@pytest.mark.parametrize("share", [0, 1001, -5, "abc", "Exclusive", "0.5"])
def test_invalid_share_rejected(qscheduler_test, share):
    qs = qscheduler_test
    _start(qs, shared=(1, 1000, 1))
    qs.new_session(time_limit=10, share=share, expect_error=422)


@pytest.mark.parametrize("share", [200, 300, 600])
def test_share_in_machine_range_accepted(qscheduler_test, share):
    qs = qscheduler_test
    _start(qs, shared=(200, 600, 100))
    session = qs.new_session(time_limit=10, share=share)
    assert qs.get_session(session)["share"] == share


def test_share_survives_restart(qscheduler_test):
    qs = qscheduler_test
    _start(qs, queue_size=1)
    closed = qs.new_session(time_limit=10, share=300)
    qs.wait_for_session_open(closed)
    qs.cancel_session(closed)
    qs.wait_for_session_closed(closed)
    # Waits behind the exclusive one, so it's restored as a waiting session.
    exclusive = qs.new_session(time_limit=30)
    qs.wait_for_session_open(exclusive)
    waiting = qs.new_session(time_limit=10, share=400)

    qs.restart()
    # Served from the DB, and restored from it.
    assert qs.get_session(closed)["share"] == 300
    assert qs.get_session(waiting)["share"] == 400
    qs.wait_for_session_open(waiting)
    assert qs.get_session(waiting)["share"] == 400


# Sharing the machine


def test_shared_sessions_open_together_while_they_fit(qscheduler_test):
    qs = qscheduler_test
    _start(qs)
    first = qs.new_session(time_limit=30, share=500)
    second = qs.new_session(time_limit=30, share=500)
    qs.wait_for_session_open(first)
    qs.wait_for_session_open(second)
    third = qs.new_session(time_limit=30, share=100)
    exclusive = qs.new_session(time_limit=30)
    assert qs.get_session_state(third) == "waiting"

    qs.cancel_session(first)
    qs.wait_for_session_open(third)
    # Strict order: the exclusive session waits for the whole machine.
    assert qs.get_session_state(exclusive) == "waiting"
    qs.cancel_session(second)
    qs.cancel_session(third)
    qs.wait_for_session_open(exclusive)


def test_tasks_of_shared_sessions_run_side_by_side(qscheduler_test):
    qs = qscheduler_test
    _start(qs)
    sessions = [qs.new_session(time_limit=30, share=500) for _ in range(2)]
    for session in sessions:
        qs.wait_for_session_open(session)
    tasks = [qs.submit(TT().compute_time(0.2), session_id=s) for s in sessions]
    for task in tasks:
        qs.wait_for_finished(task)


def test_full_shared_session_lets_pool_run_while_idle(qscheduler_test):
    """Unlike an exclusive session, a shared one reserving the whole machine leaves it to others
    while it has no work."""
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(time_limit=30, share=1000)
    qs.wait_for_session_open(session)
    task = qs.submit(TT())
    qs.wait_for_finished(task)
    inside = qs.submit(TT(), session_id=session)
    qs.wait_for_finished(inside)


def test_idle_exclusive_session_holds_back_pool(qscheduler_test):
    qs = qscheduler_test
    _start(qs)
    session = qs.new_session(time_limit=30)
    qs.wait_for_session_open(session)
    task = qs.submit(TT())
    inside = qs.submit(TT(), session_id=session)
    qs.wait_for_finished(inside)
    assert qs.get_task_state(task) == "waiting"
    qs.cancel_session(session)
    qs.wait_for_finished(task)


def _start_order(qs, tasks):
    for task in tasks:
        qs.wait_for_finished(task)
    return sorted(tasks, key=lambda t: qs.get_task(t)["started_at"])


def test_shared_session_and_pool_split_machine_by_share(qscheduler_test):
    """With one slot, a session with a quarter of the machine gets about every fourth task while
    both it and the pool have work."""
    qs = qscheduler_test
    _start(qs, shared=(50, 1000, 50), queue_size=1)
    # Holds the slot while the tasks are submitted. Started before the session opens, so its
    # time isn't the pool's share of the machine.
    hold = qs.submit(TT().compute_time(60), user="holder")
    qs.wait_for_running(hold)
    session = qs.new_session(time_limit=60, share=250, owner="alice")
    qs.wait_for_session_open(session)
    pool = [qs.submit(TT().compute_time(0.05), user="bob") for _ in range(12)]
    inside = [qs.submit(TT().compute_time(0.05), session_id=session) for _ in range(12)]
    qs.cancel_task(hold)

    first = _start_order(qs, pool + inside)[:16]
    in_session = sum(1 for t in first if t in inside)
    assert 3 <= in_session <= 5, f"{in_session} of the first 16 tasks in the session"


def test_two_shared_sessions_closed_by_restart(qscheduler_test):
    qs = qscheduler_test
    _start(qs)
    sessions = [qs.new_session(time_limit=30, share=500) for _ in range(2)]
    for session in sessions:
        qs.wait_for_session_open(session)
    tasks = [qs.submit(TT().compute_time(60), session_id=s) for s in sessions]
    for task in tasks:
        qs.wait_for_running(task)

    qs.restart()
    for session in sessions:
        qs.wait_for_session_closed(session)
    for task in tasks:
        qs.wait_for_cancelled(task)
    # The machine is free again.
    session = qs.new_session(time_limit=10)
    qs.wait_for_session_open(session)


def test_two_shared_sessions_closed_by_reconfiguration(qscheduler_test):
    qs = qscheduler_test
    _start(qs)
    sessions = [qs.new_session(time_limit=30, share=500) for _ in range(2)]
    for session in sessions:
        qs.wait_for_session_open(session)

    qs.api_update_machine(
        allow_shared_sessions=True,
    )
    for session in sessions:
        qs.wait_for_session_closed(session)
    session = qs.new_session(time_limit=10, share=500)
    qs.wait_for_session_open(session)


# Billing: a session is billed `alpha * max(0, share * open_time - task_time)` (`fee_ms`), and
# its tasks their own time.


def _billed(qs, session_id, tasks=()):
    session = qs.get_session(session_id)
    task_ms = sum(qs.get_task(t).get("exectime_ms", 0) for t in tasks)
    return session.get("exectime_ms", 0), session.get("fee_ms", 0), task_ms


def test_idle_shared_session_billed_alpha_of_its_share(qscheduler_test):
    qs = qscheduler_test
    _start(qs, shared_session_alpha=0.4, limit_check_interval=1)
    session = qs.new_session(time_limit=30, share=500)
    qs.wait_for_session_open(session)
    time.sleep(1.5)
    qs.cancel_session(session)
    qs.wait_for_session_closed(session)

    open_ms, fee_ms, _ = _billed(qs, session)
    assert open_ms >= 1_500
    assert abs(fee_ms - 0.4 * 0.5 * open_ms) <= 2
    assert qs.get_project(TEST_PROJECT)["consumed_ms"] == fee_ms


def test_idle_exclusive_session_billed_its_alpha(qscheduler_test):
    qs = qscheduler_test
    qs.config(exclusive_session_alpha=0.5)
    qs.start()
    session = qs.new_session(time_limit=30)
    qs.wait_for_session_open(session)
    time.sleep(1.0)
    qs.cancel_session(session)
    qs.wait_for_session_closed(session)

    open_ms, fee_ms, _ = _billed(qs, session)
    assert abs(fee_ms - 0.5 * open_ms) <= 2
    assert qs.get_project(TEST_PROJECT)["consumed_ms"] == fee_ms


def test_shared_session_fee_excludes_time_its_tasks_used(qscheduler_test):
    qs = qscheduler_test
    _start(qs, shared_session_alpha=0.4, limit_check_interval=1)
    session = qs.new_session(time_limit=30, share=500)
    qs.wait_for_session_open(session)
    task = qs.submit(TT().compute_time(0.5), session_id=session)
    qs.wait_for_finished(task)
    time.sleep(1.5)
    qs.cancel_session(session)
    qs.wait_for_session_closed(session)

    open_ms, fee_ms, task_ms = _billed(qs, session, [task])
    assert task_ms >= 500
    assert abs(fee_ms - 0.4 * max(0, 0.5 * open_ms - task_ms)) <= 3
    assert qs.get_project(TEST_PROJECT)["consumed_ms"] == fee_ms + task_ms


def test_running_session_tasks_count_towards_project_limit(qscheduler_test):
    """With alpha 0 only the tasks are billed: the running ones' time closes the project."""
    qs = qscheduler_test
    _start(qs, shared_session_alpha=0, limit_check_interval=1, queue_size=2)
    qs.add_project("small", limit_ms=8_000)
    session = qs.new_session(time_limit=7, share=1000, project="small")
    qs.wait_for_session_open(session)
    tasks = [qs.submit(TT().compute_time(30), session_id=session) for _ in range(2)]
    for t in tasks:
        qs.wait_for_failed(t)
        assert qs.get_task(t)["error"] == "Project time limit exceeded"
    qs.wait_for_session_closed(session)

    open_ms, fee_ms, task_ms = _billed(qs, session, tasks)
    # Closed by the project limit, before its own 7s.
    assert open_ms < 6_500
    assert fee_ms == 0
    assert qs.get_project("small")["consumed_ms"] == task_ms


# Budget: a new session needs room for `max(1, alpha) * share * time_limit` in its project.


def test_session_needs_budget_for_its_share(qscheduler_test):
    qs = qscheduler_test
    _start(qs)
    qs.add_project("small", limit_ms=5_000)
    # 0.5 * 8s fits in 5s, the whole 8s doesn't.
    qs.new_session(time_limit=8, project="small", expect_error=402)
    qs.new_session(time_limit=8, share=500, project="small")
    qs.new_session(time_limit=11, share=500, project="small", expect_error=402)


def test_session_budget_counts_alpha_above_one(qscheduler_test):
    qs = qscheduler_test
    _start(qs, shared_session_alpha=1.5)
    qs.add_project("small", limit_ms=5_000)
    # 1.5 * 0.5 * 8s = 6s doesn't fit in 5s; 1.5 * 0.5 * 6s = 4.5s does.
    qs.new_session(time_limit=8, share=500, project="small", expect_error=402)
    qs.new_session(time_limit=6, share=500, project="small")
