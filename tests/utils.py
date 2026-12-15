import json
import os
import socket
import subprocess
import time
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass, replace
from urllib.parse import quote, urlencode

import psycopg2
import requests

OK_OUTCOME = {"type": "Ok"}
TEST_PROJECT = "test-project"
TEST_MACHINE_NAME = "TestMachine"
TEST_USER = "test-user"
ADMIN_TOKEN = "test-admin-token"
KIB = 1024
MIB = 1024 * KIB
# How often `wait_for_*` asks the service for a state.
POLL_INTERVAL = 0.05


class QSchedulerError(Exception):
    pass


class TestTask:
    def __init__(self):
        self._submit_time = 0
        self._compute_time = 0
        self._outcome = OK_OUTCOME
        self._result = None
        self._artifacts = {}

    def submit_time(self, time: float):
        self._submit_time = time
        return self

    def compute_time(self, time: float):
        self._compute_time = time
        return self

    def error(self, message):
        self._outcome = {"type": "Fail", "message": message}
        return self

    def result(self, value: str):
        self._result = value
        return self

    def artifact(self, name: str, value: str):
        self._artifacts[name] = value
        return self

    def create_payload(self) -> dict:
        msg = {"outcome": self._outcome}
        if self._result is not None:
            msg["result"] = self._result
        if self._artifacts:
            msg["artifacts"] = self._artifacts
        if self._compute_time > 0:
            msg["compute_time"] = self._compute_time
        if self._submit_time > 0:
            msg["submit_time"] = self._submit_time
        data = json.dumps(msg)
        return data.encode()


def padded_payload(size: int, task: TestTask | None = None) -> bytes:
    """The payload of `task` (default: a plain `TestTask`) padded with trailing JSON whitespace
    to `size` bytes; it stays valid for the test backend."""
    payload = (task or TestTask()).create_payload()
    return payload + b" " * (size - len(payload))


def read_http_status(sock: socket.socket, timeout: float = 5.0) -> int:
    """Reads the status of the HTTP response arriving on `sock`; `TimeoutError` if there is none
    within `timeout`."""
    sock.settimeout(timeout)
    return int(sock.recv(4096).split()[1])


@dataclass(frozen=True)
class Config:
    """Settings of a `QScheduler`, changed with `QScheduler.config()`. None keeps the default of
    the service or the machine."""

    # (name, url, token) of notifiers registered by start()
    notifiers: Sequence[tuple[str, str, str | None]] = ()
    queue_size: int = 2
    # In seconds, as are `limit_check_interval` and the task time limits.
    max_session_time: int | None = None
    # Not the service's default (10 minutes), so tests can use short sessions.
    min_session_time: int | None = 0
    limit_check_interval: int | None = None
    default_task_time_limit: int | None = None
    max_task_time_limit: int | None = None
    # Half-time of the fair share usage decay (`--decay-half-time`, e.g. "90m").
    decay_half_time: str | None = None
    # Request body limit (`--max-payload`, e.g. "1M").
    max_payload: str | None = None
    # How long finished tasks stay in memory (`--task-retention`, e.g. "1s").
    task_retention: str | None = None
    # Limit of a user's active tasks and sessions (`--max-user-active-items`).
    max_user_active_items: int | None = None
    # Limit of the total size of a user's active payloads (`--max-user-active-payload`, e.g. "1M").
    max_user_active_payload: str | None = None
    pulse_access: bool = False
    # `--exclusive-sessions`; allowed in tests, unlike by the service's default.
    allow_exclusive_sessions: bool | None = True
    # (min, max, step) of shared session shares in thousandths; None: shared sessions not allowed.
    shared_sessions: tuple[int, int, int] | None = None
    # `--exclusive-session-alpha` / `--shared-session-alpha`; None: the default.
    exclusive_session_alpha: float | None = None
    shared_session_alpha: float | None = None
    # Bearer token of the admin endpoints; None starts the service without it.
    admin_token: str | None = ADMIN_TOKEN
    # Cache lifetime of `/stats` (`--stats-cache-ttl`); not the service's default (1 minute), so
    # tests see fresh statistics. None: the default.
    stats_cache_ttl: str | None = "0s"


# Settings `api_add_machine` and `api_update_machine` add to the given ones, matching `Config`:
# the service allows no sessions by default, and none this short.
TEST_MACHINE_SETTINGS = {"allow_exclusive_sessions": True, "min_session_time_ms": 0}


class QScheduler:
    # Without an instance `__dict__`, assigning a setting directly (`qs.queue_size = 1`) fails
    # instead of being silently ignored.
    __slots__ = (
        "_log_file",
        "_process",
        "backend",
        "cfg",
        "database_url",
        "port",
        "working_dir",
    )

    def __init__(
        self,
        working_dir: str,
        port: int,
        backend,
        database_url: str,
    ):
        self.working_dir = working_dir
        self.port = port
        self.backend = backend
        self.database_url = database_url
        self.cfg = Config()
        self._process = None
        self._log_file = None

    def config(self, **options):
        """Changes settings in `Config`; an unknown name raises `TypeError`. Most of them take
        effect on start(); those passed to `serve` are applied on restart() as well."""
        self.cfg = replace(self.cfg, **options)

    def url(self, path: str):
        return f"http://127.0.0.1:{self.port}/{path}"

    @property
    def _binary(self):
        override = os.environ.get("QSCHEDULER_BIN")
        if override:
            return override
        return os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            "target",
            "debug",
            "qscheduler",
        )

    def _add_machine(self):
        args = [
            self._binary,
            "machine",
            "add",
            TEST_MACHINE_NAME,
            f"--queue-size={self.cfg.queue_size}",
        ]
        if self.cfg.min_session_time is not None:
            args.append(f"--min-session-time={self.cfg.min_session_time}s")
        if self.cfg.max_session_time is not None:
            args.append(f"--max-session-time={self.cfg.max_session_time}s")
        if self.cfg.limit_check_interval is not None:
            args.append(f"--limit-check-interval={self.cfg.limit_check_interval}s")
        if self.cfg.default_task_time_limit is not None:
            args.append(
                f"--default-task-time-limit={self.cfg.default_task_time_limit}s"
            )
        if self.cfg.max_task_time_limit is not None:
            args.append(f"--max-task-time-limit={self.cfg.max_task_time_limit}s")
        if self.cfg.decay_half_time is not None:
            args.append(f"--decay-half-time={self.cfg.decay_half_time}")
        if self.cfg.pulse_access:
            args.append("--pulse-access")
        if self.cfg.allow_exclusive_sessions is not None:
            allow = str(self.cfg.allow_exclusive_sessions).lower()
            args.append(f"--exclusive-sessions={allow}")
        if self.cfg.shared_sessions is not None:
            min_share, max_share, step = self.cfg.shared_sessions
            args += [
                "--shared-sessions",
                f"--min-session-share={min_share}",
                f"--max-session-share={max_share}",
                f"--session-share-step={step}",
            ]
        if self.cfg.exclusive_session_alpha is not None:
            args.append(f"--exclusive-session-alpha={self.cfg.exclusive_session_alpha}")
        if self.cfg.shared_session_alpha is not None:
            args.append(f"--shared-session-alpha={self.cfg.shared_session_alpha}")
        args += self.backend.machine_args()
        subprocess.run(
            args,
            check=True,
            env={**os.environ, "DATABASE_URL": self.database_url},
        )

    def _cli(self, *args: str) -> subprocess.CompletedProcess:
        """Runs a qscheduler management command against the test DB, capturing its output."""
        return subprocess.run(
            [self._binary, *args],
            check=False,
            capture_output=True,
            text=True,
            env={**os.environ, "DATABASE_URL": self.database_url},
        )

    def update_machine(
        self, *args: str, name: str = TEST_MACHINE_NAME, backend_args=None
    ) -> subprocess.CompletedProcess:
        if backend_args is None:
            backend_args = self.backend.machine_args()
        return self._cli("machine", "update", name, *args, *backend_args)

    def add_notifier(
        self, name: str, url: str, token: str | None = None
    ) -> subprocess.CompletedProcess:
        args = ["notifier", "add", name, f"--url={url}"]
        if token is not None:
            args.append(f"--token={token}")
        return self._cli(*args)

    def list_notifiers(self) -> subprocess.CompletedProcess:
        return self._cli("notifier", "list")

    def remove_notifier(self, name: str) -> subprocess.CompletedProcess:
        return self._cli("notifier", "remove", name)

    def remove_machine(
        self, name: str = TEST_MACHINE_NAME, force: bool = False
    ) -> subprocess.CompletedProcess:
        args = ["machine", "remove", name]
        if force:
            args.append("--force")
        return self._cli(*args)

    def _serve_args(self) -> list[str]:
        args = []
        if self.cfg.max_payload is not None:
            args.append(f"--max-payload={self.cfg.max_payload}")
        if self.cfg.task_retention is not None:
            args.append(f"--task-retention={self.cfg.task_retention}")
        if self.cfg.max_user_active_items is not None:
            args.append(f"--max-user-active-items={self.cfg.max_user_active_items}")
        if self.cfg.max_user_active_payload is not None:
            args.append(f"--max-user-active-payload={self.cfg.max_user_active_payload}")
        if self.cfg.stats_cache_ttl is not None:
            args.append(f"--stats-cache-ttl={self.cfg.stats_cache_ttl}")
        return args

    def _start_binary(self, log_name="qscheduler.log"):
        log_path = os.path.join(self.working_dir, log_name)
        # Handle outlives this function: it is the subprocess' stdout/stderr and
        # is closed in stop()/cleanup, so a context manager is not applicable.
        self._log_file = open(log_path, "w")  # noqa: SIM115
        env = {"RUST_LOG": "debug", "DATABASE_URL": self.database_url}
        if self.cfg.admin_token is not None:
            env["ADMIN_TOKEN"] = self.cfg.admin_token
        self._process = subprocess.Popen(
            [self._binary, "serve", "--port", str(self.port), *self._serve_args()],
            stdout=self._log_file,
            stderr=self._log_file,
            env=env,
            cwd=self.working_dir,
        )

        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if self._process.poll() is not None:
                raise RuntimeError(
                    f"qscheduler exited early with code {self._process.returncode}"
                )
            try:
                r = requests.get(self.url("version"), timeout=1)
                if r.status_code == 200:
                    return
            except requests.ConnectionError:
                pass
            time.sleep(0.1)

        raise RuntimeError("qscheduler did not start within 10 seconds")

    def start(self, add_test_project=True):
        self.backend.start()
        self._add_machine()
        for name, url, token in self.cfg.notifiers:
            r = self.add_notifier(name, url, token)
            assert r.returncode == 0, r.stderr
        self._start_binary()
        if add_test_project:
            self.add_project(TEST_PROJECT, 100_000)

    def cleanup(self):
        if self._process is None:
            return
        if self._process.poll() is not None:
            if self._log_file:
                self._log_file.close()
            raise RuntimeError(
                f"qscheduler exited unexpectedly with code {self._process.returncode}"
            )
        self._process.terminate()
        try:
            self._process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self._process.kill()
            self._process.wait()
        finally:
            if self._log_file:
                self._log_file.close()

    def stop(self, kill=True):
        """Stop the running service process without tearing down the DB.

        With kill=True the process is SIGKILLed to simulate an abrupt crash, so no
        graceful shutdown logic runs and recovery happens purely from the database.
        With kill=False it is sent SIGTERM and shuts down gracefully.

        Returns the process exit code.
        """
        if self._process is None:
            return None
        if self._process.poll() is None:
            if kill:
                self._process.kill()
            else:
                self._process.terminate()
            try:
                self._process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self._process.kill()
                self._process.wait()
        if self._log_file:
            self._log_file.close()
            self._log_file = None
        returncode = self._process.returncode
        self._process = None
        return returncode

    def restart(self, kill=True):
        """Simulate a crash and restart: stop the process and start a fresh one
        against the same database and port."""
        self.stop(kill=kill)
        self._start_binary(log_name="qscheduler-restart.log")

    def add_project(
        self, name: str, limit_ms: int, active: bool = True, expect_status_code=None
    ):
        r = requests.post(
            self.url("projects"),
            json={"name": name, "limit_ms": limit_ms, "active": active},
            timeout=5,
        )
        if expect_status_code is None:
            r.raise_for_status()
        else:
            assert r.status_code == expect_status_code, (
                f"Expected HTTP {expect_status_code}, got {r.status_code}: {r.text}"
            )

    def update_project(
        self,
        name: str,
        active: bool | None = None,
        limit_ms: int | None = None,
        expect_status_code=None,
    ):
        body = {}
        if active is not None:
            body["active"] = active
        if limit_ms is not None:
            body["limit_ms"] = limit_ms
        r = requests.patch(self.url(f"projects/{name}"), json=body, timeout=5)
        if expect_status_code is None:
            r.raise_for_status()
        else:
            assert r.status_code == expect_status_code, (
                f"Expected HTTP {expect_status_code}, got {r.status_code}: {r.text}"
            )
        return r

    def list_projects(self) -> list[dict]:
        r = requests.get(self.url("projects"), timeout=5)
        r.raise_for_status()
        return r.json()

    def get_project(self, name: str) -> dict:
        r = requests.get(self.url(f"projects/{name}"), timeout=5)
        r.raise_for_status()
        return r.json()

    def list_users(self) -> list[str]:
        r = requests.get(self.url("users"), timeout=5)
        r.raise_for_status()
        return r.json()

    def get_stats(self) -> dict:
        """`GET /stats`, without the admin token."""
        r = requests.get(self.url("stats"), timeout=5)
        r.raise_for_status()
        return r.json()

    def get_machine_stats(self, machine: str = TEST_MACHINE_NAME) -> dict:
        """The entry of `machine` in `GET /stats`."""
        (entry,) = [m for m in self.get_stats()["machines"] if m["name"] == machine]
        return entry

    def get_user_consumption(self, name: str, expect_error: int | None = None):
        r = requests.get(
            self.url(f"users/{quote(name, safe='')}/consumption"), timeout=5
        )
        if expect_error is not None:
            assert r.status_code == expect_error, (
                f"Expected HTTP {expect_error}, got {r.status_code}: {r.text}"
            )
            return r
        r.raise_for_status()
        return r.json()

    def submit(
        self,
        task: TestTask,
        session_id: int | None = None,
        machine: str = TEST_MACHINE_NAME,
        project: str | None = None,
        user: str = TEST_USER,
        time_limit_ms: int | None = None,
        notify: str | None = None,
        kind: str | None = None,
        payload: bytes | None = None,
        content_type: str = "application/octet-stream",
        expect_error: int | None = None,
    ):
        """Submits `task` (or a raw `payload`, e.g. a protobuf for a pulse task on IQM)."""
        if session_id is not None and project is not None:
            raise ValueError("Cannot set both session_id and project")
        if session_id is None and project is None:
            # Attach to default project
            project = TEST_PROJECT
        if payload is None:
            payload = task.create_payload()
        msg = {
            "session_id": session_id,
            "machine": machine,
            "project": project,
            "user": user,
        }
        if session_id is not None:
            msg["session_id"] = session_id
        if time_limit_ms is not None:
            msg["time_limit_ms"] = time_limit_ms
        if notify is not None:
            msg["notify"] = notify
        if kind is not None:
            msg["kind"] = kind

        r = requests.post(
            self.url("tasks"),
            params=msg,
            data=payload,
            headers={"Content-Type": content_type},
            timeout=5,
        )
        if expect_error is not None:
            assert r.status_code == expect_error, (
                f"Expected HTTP {expect_error}, got {r.status_code}: {r.text}"
            )
            return r
        if not r.ok:
            raise QSchedulerError(f"HTTP {r.status_code} submitting task: {r.text}")
        return r.json()

    def submit_headers_only(
        self, content_length: int, user: str = TEST_USER
    ) -> socket.socket:
        """Starts a task upload by sending just its headers, announcing `content_length` bytes.
        Returns the open connection: the body can be sent on it, and the response read with
        `read_http_status`."""
        query = urlencode(
            {"machine": TEST_MACHINE_NAME, "project": TEST_PROJECT, "user": user}
        )
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=5)
        sock.sendall(
            f"POST /tasks?{query} HTTP/1.1\r\n"
            "Host: 127.0.0.1\r\n"
            "Content-Type: application/octet-stream\r\n"
            f"Content-Length: {content_length}\r\n\r\n".encode()
        )
        return sock

    def new_session(
        self,
        time_limit: int,
        machine: str = TEST_MACHINE_NAME,
        project: str = TEST_PROJECT,
        owner: str = TEST_USER,
        notify: str | None = None,
        share: int | str | None = None,
        expect_error: int | None = None,
    ):
        """`share`: thousandths of the machine for a shared session, or "exclusive"; None
        leaves it out (exclusive)."""
        msg = {
            "machine": machine,
            "time_limit_ms": time_limit * 1_000,
            "project": project,
            "owner": owner,
        }
        if notify is not None:
            msg["notify"] = notify
        if share is not None:
            msg["share"] = share
        r = requests.post(self.url("sessions"), params=msg, timeout=5)
        if expect_error is not None:
            assert r.status_code == expect_error, (
                f"Expected HTTP {expect_error}, got {r.status_code}: {r.text}"
            )
            return r
        r.raise_for_status()
        return r.json()

    def cancel_task(self, task_id: int, expect_error: int | None = None):
        r = requests.delete(self.url(f"tasks/{task_id}"), timeout=5)
        if expect_error is not None:
            assert r.status_code == expect_error, (
                f"Expected HTTP {expect_error}, got {r.status_code}: {r.text}"
            )
            return r
        r.raise_for_status()
        return r

    def cancel_session(self, session_id: int, expect_error: int | None = None):
        r = requests.delete(self.url(f"sessions/{session_id}"), timeout=5)
        if expect_error is not None:
            assert r.status_code == expect_error, (
                f"Expected HTTP {expect_error}, got {r.status_code}: {r.text}"
            )
            return r
        r.raise_for_status()
        return r

    def get_session(self, session_id: int) -> dict:
        r = requests.get(self.url(f"sessions/{session_id}"), timeout=5)
        r.raise_for_status()
        return r.json()

    def get_session_state(self, session_id: int) -> str:
        return self.get_session(session_id)["state"]

    def wait_for_session_state(self, session_id: int, target: str):
        TIMEOUT = 10
        deadline = time.monotonic() + TIMEOUT
        state = None
        while time.monotonic() < deadline:
            state = self.get_session_state(session_id)
            if state == target:
                return state
            if state == "closed":
                raise QSchedulerError(
                    f"Session {session_id}: expected state {target} but got {state}"
                )
            time.sleep(POLL_INTERVAL)
        raise QSchedulerError(
            f"Session {session_id}: expected state {target} but got {state} after {TIMEOUT}s"
        )

    def wait_for_task_state(self, task_id: int, target: str | Sequence[str]):
        if isinstance(target, str):
            target = (target,)
        TIMEOUT = 10
        deadline = time.monotonic() + TIMEOUT
        while time.monotonic() < deadline:
            state = self.get_task_state(task_id)
            if state in target:
                return state
            if state in ("failed", "finished", "cancelled"):
                raise QSchedulerError(
                    f"Task {task_id}: expects state {target} but got {state}"
                )
            time.sleep(POLL_INTERVAL)
        raise QSchedulerError(
            f"Task {task_id}: expects state {target} but got {state} after {TIMEOUT}s"
        )

    def assert_task_finished(self, task_id: int):
        state = self.get_task_state(task_id)
        assert state == "finished", (
            f"Expected task {task_id} to be finished, got {state!r}"
        )

    def assert_task_canceled(self, task_id: int):
        state = self.get_task_state(task_id)
        assert state == "cancelled", (
            f"Expected task {task_id} to be cancelled, got {state!r}"
        )

    def wait_for_running(self, task_id: int):
        self.wait_for_task_state(task_id, "running")

    def wait_for_finished(self, task_id: int):
        self.wait_for_task_state(task_id, "finished")

    def wait_for_cancelled(self, task_id: int):
        self.wait_for_task_state(task_id, "cancelled")

    def wait_for_finished_or_canceled(self, task_id: int):
        self.wait_for_task_state(task_id, ("cancelled", "finished"))

    def wait_for_failed(self, task_id: int):
        return self.wait_for_task_state(task_id, "failed")

    def assert_session_open(self, session_id: int):
        state = self.get_session_state(session_id)
        assert state == "open", (
            f"Expected session {session_id} to be open, got {state!r}"
        )

    def wait_for_session_open(self, session_id: int):
        """Waits until the session is open, and its opening is in the DB: the API reports it
        open a bit before, and a crash in between restores it as never opened."""
        self.wait_for_session_state(session_id, "open")
        deadline = time.monotonic() + 5
        while True:
            try:
                # `closing`: a psycopg2 connection's own `with` doesn't close it.
                with (
                    closing(psycopg2.connect(self.database_url)) as conn,
                    conn.cursor() as cur,
                ):
                    cur.execute(
                        "SELECT opened_at IS NOT NULL FROM sessions WHERE id = %s",
                        [session_id],
                    )
                    if cur.fetchone()[0]:
                        return
            # Out of connections while the suite runs in parallel: try again.
            except psycopg2.OperationalError:
                pass
            assert time.monotonic() < deadline, (
                f"Session {session_id}: open, but not in the DB after 5s"
            )
            time.sleep(POLL_INTERVAL)

    def wait_for_session_closed(self, task_id: int):
        self.wait_for_session_state(task_id, "closed")

    def assert_task_waiting(self, task_id: int):
        return self.get_task_state(task_id) == "waiting"

    def get_task(self, task_id: int) -> dict:
        r = requests.get(self.url(f"tasks/{task_id}"), timeout=5)
        r.raise_for_status()
        return r.json()

    def get_task_state(self, task_id: int) -> str:
        return self.get_task(task_id)["state"]

    def get_task_result(self, task_id: int, expect_error: int | None = None) -> str:
        """Returns the raw text body of GET /tasks/{id}/result — the backend's result
        is forwarded verbatim and is not necessarily JSON (e.g. the test backend's
        result is a plain string)."""
        r = requests.get(self.url(f"tasks/{task_id}/result"), timeout=5)
        if expect_error is not None:
            assert r.status_code == expect_error, (
                f"Expected HTTP {expect_error}, got {r.status_code}: {r.text}"
            )
            return r
        r.raise_for_status()
        return r.text

    def get_task_artifact(
        self, task_id: int, name: str, expect_error: int | None = None
    ) -> str:
        """Returns the raw text body of GET /tasks/{id}/artifacts/{name} (see
        get_task_result for why this isn't parsed as JSON)."""
        r = requests.get(self.url(f"tasks/{task_id}/artifacts/{name}"), timeout=5)
        if expect_error is not None:
            assert r.status_code == expect_error, (
                f"Expected HTTP {expect_error}, got {r.status_code}: {r.text}"
            )
            return r
        r.raise_for_status()
        return r.text

    def get_task_artifact_response(
        self, task_id: int, name: str, accept: str | None = None
    ) -> requests.Response:
        """Raw response of GET /tasks/{id}/artifacts/{name}, for checking headers or
        binary bodies."""
        headers = {"Accept": accept} if accept is not None else {}
        r = requests.get(
            self.url(f"tasks/{task_id}/artifacts/{name}"), headers=headers, timeout=5
        )
        r.raise_for_status()
        return r

    def get_machine_artifact(
        self,
        name: str,
        machine: str = TEST_MACHINE_NAME,
        accept: str | None = None,
        expect_error: int | None = None,
    ) -> requests.Response:
        headers = {"Accept": accept} if accept is not None else {}
        r = requests.get(
            self.url(f"machine/{machine}/artifacts/{name}"), headers=headers, timeout=5
        )
        if expect_error is not None:
            assert r.status_code == expect_error, (
                f"Expected HTTP {expect_error}, got {r.status_code}: {r.text}"
            )
            return r
        r.raise_for_status()
        return r

    def get_machine_calibration_set(
        self, calibration: str = "default", machine: str = TEST_MACHINE_NAME
    ) -> dict:
        r = requests.get(
            self.url(f"machine/{machine}/calibration/{calibration}"), timeout=5
        )
        r.raise_for_status()
        return r.json()

    def get_machine_about(
        self, machine: str = TEST_MACHINE_NAME, expect_error: int | None = None
    ):
        r = requests.get(self.url(f"machine/{machine}/about"), timeout=5)
        if expect_error is not None:
            assert r.status_code == expect_error, (
                f"Expected HTTP {expect_error}, got {r.status_code}: {r.text}"
            )
            return r
        r.raise_for_status()
        return r.json()

    def suspend_machine(
        self,
        message: str,
        cancel: str | None = None,
        machine: str = TEST_MACHINE_NAME,
        expect_error: int | None = None,
    ):
        body = {"message": message}
        if cancel is not None:
            body["cancel"] = cancel
        r = requests.post(
            self.url(f"machine/{machine}/suspension"), json=body, timeout=5
        )
        if expect_error is not None:
            assert r.status_code == expect_error, (
                f"Expected HTTP {expect_error}, got {r.status_code}: {r.text}"
            )
            return r
        assert r.status_code == 201, r.text
        return r.json()

    def resume_machine(
        self, machine: str = TEST_MACHINE_NAME, expect_error: int | None = None
    ):
        r = requests.delete(self.url(f"machine/{machine}/suspension"), timeout=5)
        if expect_error is not None:
            assert r.status_code == expect_error, (
                f"Expected HTTP {expect_error}, got {r.status_code}: {r.text}"
            )
            return r
        r.raise_for_status()
        return r.json()

    def list_suspensions(
        self, machine: str = TEST_MACHINE_NAME, expect_error: int | None = None
    ):
        r = requests.get(self.url(f"machine/{machine}/suspensions"), timeout=5)
        if expect_error is not None:
            assert r.status_code == expect_error, (
                f"Expected HTTP {expect_error}, got {r.status_code}: {r.text}"
            )
            return r
        r.raise_for_status()
        return r.json()

    def version(self) -> str:
        r = requests.get(self.url("version"), timeout=5)
        r.raise_for_status()
        return r.text

    def health(self):
        r = requests.get(self.url("health"), timeout=5)
        return r

    def admin_request(
        self,
        method: str,
        path: str,
        expect_status: int = 200,
        token: str | None = None,
        **kwargs,
    ) -> requests.Response:
        """Calls an admin endpoint, authorized with `token` (default: the service's admin
        token), and checks the response status."""
        token = self.cfg.admin_token if token is None else token
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        r = requests.request(
            method, self.url(path), headers=headers, timeout=10, **kwargs
        )
        assert r.status_code == expect_status, (
            f"Expected HTTP {expect_status}, got {r.status_code}: {r.text}"
        )
        return r

    def api_debug_scheduler(self) -> dict:
        return self.admin_request("GET", "debug/scheduler").json()

    def api_list_machines(self) -> list[dict]:
        return self.admin_request("GET", "machines").json()

    def api_get_machine(self, name: str = TEST_MACHINE_NAME) -> dict:
        return self.admin_request("GET", f"machine/{name}").json()

    def api_add_machine(
        self,
        name: str,
        backend: dict | None = None,
        expect_status=201,
        test_settings=True,
        **settings,
    ):
        """Without `test_settings`, only the given `settings` are sent."""
        if test_settings:
            settings = {**TEST_MACHINE_SETTINGS, **settings}
        body = {"name": name, "backend": backend or {"type": "test"}, **settings}
        return self.admin_request(
            "POST", "machines", expect_status=expect_status, json=body
        )

    def api_update_machine(
        self,
        name: str = TEST_MACHINE_NAME,
        backend: dict | None = None,
        expect_status=200,
        test_settings=True,
        **settings,
    ):
        """Without `test_settings`, only the given `settings` are sent."""
        if test_settings:
            settings = {**TEST_MACHINE_SETTINGS, **settings}
        body = {"backend": backend or {"type": "test"}, **settings}
        return self.admin_request(
            "PUT", f"machine/{name}", expect_status=expect_status, json=body
        )

    def api_remove_machine(
        self, name: str = TEST_MACHINE_NAME, force: bool = False, expect_status=200
    ):
        return self.admin_request(
            "DELETE",
            f"machine/{name}",
            expect_status=expect_status,
            params={"force": "true"} if force else None,
        )

    def api_list_notifiers(self) -> list[dict]:
        return self.admin_request("GET", "notifiers").json()

    def api_add_notifier(
        self, name: str, url: str, token: str | None = None, expect_status=201
    ):
        body = {"name": name, "url": url}
        if token is not None:
            body["token"] = token
        return self.admin_request(
            "POST", "notifiers", expect_status=expect_status, json=body
        )

    def api_remove_notifier(self, name: str, expect_status=204):
        return self.admin_request(
            "DELETE", f"notifiers/{name}", expect_status=expect_status
        )
