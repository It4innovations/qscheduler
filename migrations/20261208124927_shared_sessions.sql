-- How a session holds its machine: NULL for an exclusive session, otherwise the share of a shared
-- session in thousandths of the machine (1000 = the whole machine, still shared: others use it
-- while the session has no work).
ALTER TABLE sessions
    ADD COLUMN share_per_mille SMALLINT NULL
        CHECK (share_per_mille BETWEEN 1 AND 1000);

-- Session billing: a session is billed a fee for the capacity it reserved but left unused,
-- `alpha * max(0, share * open_time - task_time)`, and its tasks are billed their own execution
-- time like any other task. `sessions.exec_time_ms` keeps the time the session was open, but
-- is no longer billed.
ALTER TABLE sessions ADD COLUMN fee_ms BIGINT;

DROP TRIGGER session_exec_time_changed ON sessions;
DROP TRIGGER session_exec_time_changed_user ON sessions;

-- A user's `consumed_ms` never decreases: it holds the time of finished tasks and the final fees
-- of closed sessions. The fee of an open session may still drop (when one of its tasks
-- finishes, by at most that task's time, which is billed to the task's user), so until the
-- session closes it's kept in its owner's `unsettled_ms` and moved to `consumed_ms` on close.
ALTER TABLE user_consumption ADD COLUMN unsettled_ms BIGINT NOT NULL DEFAULT 0;

-- Bills a change of a session's fee to its project, and to its owner: to `unsettled_ms` while
-- the session is open, moving the final fee to `consumed_ms` when it closes.
CREATE FUNCTION bill_session_fee() RETURNS TRIGGER AS $$
DECLARE
    old_fee BIGINT := COALESCE(OLD.fee_ms, 0);
    new_fee BIGINT := COALESCE(NEW.fee_ms, 0);
    consumed_delta BIGINT := 0;
    unsettled_delta BIGINT := 0;
BEGIN
    IF new_fee <> old_fee THEN
        UPDATE projects SET consumed_ms = consumed_ms + new_fee - old_fee
            WHERE id = NEW.project_id;
    END IF;
    IF NEW.closed_at IS NULL THEN
        unsettled_delta := new_fee - old_fee;
    ELSIF OLD.closed_at IS NULL THEN
        unsettled_delta := -old_fee;
        consumed_delta := new_fee;
    ELSE
        consumed_delta := new_fee - old_fee;
    END IF;
    IF consumed_delta <> 0 OR unsettled_delta <> 0 THEN
        INSERT INTO user_consumption (user_id, project_id, machine_id, consumed_ms, unsettled_ms)
        VALUES (NEW.user_id, NEW.project_id, NEW.machine_id, consumed_delta, unsettled_delta)
        ON CONFLICT (user_id, project_id, machine_id)
        DO UPDATE SET consumed_ms = user_consumption.consumed_ms + EXCLUDED.consumed_ms,
                      unsettled_ms = user_consumption.unsettled_ms + EXCLUDED.unsettled_ms;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER session_fee_changed
    AFTER UPDATE OF fee_ms, closed_at ON sessions
    FOR EACH ROW EXECUTE FUNCTION bill_session_fee();

-- Every task carries a project, inside a session too (the session's project), and is billed its
-- execution time to it and to its user. The backfill doesn't touch `exec_time_ms`, so no time
-- is billed by it.
--
-- Upgrade with no session open: the open time of a session open across the upgrade was already
-- billed under the old rules, and its tasks still running are billed their time again once they
-- end (the restart closes the session and cancels them).
UPDATE tasks t SET project_id = s.project_id
    FROM sessions s
    WHERE t.session_id = s.id AND t.project_id IS NULL;
ALTER TABLE tasks DROP CONSTRAINT tasks_check;
ALTER TABLE tasks ALTER COLUMN project_id SET NOT NULL;

DROP TRIGGER task_exec_time_changed_user ON tasks;
CREATE TRIGGER task_exec_time_changed_user
    AFTER UPDATE OF exec_time_ms ON tasks
    FOR EACH ROW EXECUTE FUNCTION update_user_consumption();
