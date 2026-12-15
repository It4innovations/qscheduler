-- The statistics API reads the tasks and sessions that ended in a recent window, or have not
-- ended yet. B-tree indexes also serve `IS NULL`.
CREATE INDEX tasks_finished_at ON tasks (finished_at);
CREATE INDEX sessions_closed_at ON sessions (closed_at);
