//! Public, anonymized machine statistics: per machine, a time series over a recent window of
//! task-execution and session utilization, waiting tasks and active users, plus the sessions
//! open in the window. Computed from the DB, so it survives restarts.

use crate::MachineId;
use jiff::Timestamp;
use serde::Serialize;
use std::collections::HashSet;
use std::time::Duration;

/// How far back the statistics reach.
pub const STATS_WINDOW: Duration = Duration::from_secs(6 * 60 * 60);
/// Length of one aggregation bucket.
pub const STATS_BUCKET: Duration = Duration::from_secs(2 * 60);

/// Statistics of all machines over the last [`STATS_WINDOW`].
#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct MachineStats {
    /// When the statistics were computed; the last bucket ends here.
    #[serde(serialize_with = "crate::timestamp::serialize")]
    pub generated_at: Timestamp,
    /// Length of a bucket in seconds.
    pub bucket_secs: u64,
    /// All registered machines, sorted by name.
    pub machines: Vec<MachineStatsEntry>,
}

/// Statistics of one machine.
#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct MachineStatsEntry {
    /// Machine name.
    pub name: String,
    /// Consecutive buckets, oldest first. Buckets are aligned to multiples of `bucket_secs`; the
    /// first one starts at the first boundary within the window, the last one is partial and
    /// ends at `generated_at`.
    pub buckets: Vec<StatsBucket>,
    /// Every session open at any time in the window (opened, closed, or open throughout it),
    /// sorted by `opened_at`. Sessions that never opened are not listed.
    pub sessions: Vec<StatsSession>,
}

/// Aggregated activity of a machine in one bucket.
#[derive(Debug, Clone, PartialEq, Serialize, utoipa::ToSchema)]
pub struct StatsBucket {
    /// Start of the bucket.
    #[serde(serialize_with = "crate::timestamp::serialize")]
    pub start: Timestamp,
    /// Fraction (0 to 1) of the bucket during which the backend was executing at least one task
    /// (from the backend reporting it running until it ended).
    pub task_utilization: f64,
    /// Fraction (0 to 1) of the bucket the machine was held by open sessions: an exclusive
    /// session counts fully, a shared one by its share. Capped at 1.
    pub session_utilization: f64,
    /// Highest number of tasks waiting at the same time during the bucket: submitted, but not
    /// yet reported running by the backend nor ended.
    pub waiting_tasks: u32,
    /// Number of distinct users that had an unfinished (waiting or running) task during the
    /// bucket.
    pub active_users: u32,
}

/// A session open at some time within the window; anonymized.
#[derive(Debug, Clone, PartialEq, Serialize, utoipa::ToSchema)]
pub struct StatsSession {
    #[serde(serialize_with = "crate::timestamp::serialize")]
    pub opened_at: Timestamp,
    /// When the session closed; `null` while it is still open.
    #[serde(serialize_with = "crate::timestamp::serialize_opt")]
    pub closed_at: Option<Timestamp>,
    /// The share of a shared session in thousandths of the machine; `null` for an exclusive
    /// session.
    pub share_per_mille: Option<u16>,
}

/// A task as needed for the statistics.
#[derive(Debug, Clone)]
pub(crate) struct StatsTask {
    pub machine_id: MachineId,
    pub user_id: i32,
    pub created_at: Timestamp,
    pub started_at: Option<Timestamp>,
    pub finished_at: Option<Timestamp>,
}

/// Start of the statistics window ending at `now`: the first bucket boundary not before
/// `now - window`.
pub(crate) fn window_start(now: Timestamp, window: Duration, bucket: Duration) -> Timestamp {
    let b = bucket.as_micros() as i64;
    let from = now.as_microsecond() - window.as_micros() as i64;
    Timestamp::from_microsecond(from.div_euclid(b) * b + if from % b == 0 { 0 } else { b })
        .expect("window start in range")
}

#[derive(Default)]
struct Acc {
    exec: Vec<(i64, i64)>,
    waiting: Vec<(i64, i64)>,
    users: HashSet<i32>,
    session_us: f64,
}

/// Buckets from the window start to `now`, by microseconds.
struct Grid {
    start: i64,
    now: i64,
    bucket: i64,
}

impl Grid {
    fn len(&self) -> usize {
        if self.now <= self.start {
            0
        } else {
            ((self.now - self.start + self.bucket - 1) / self.bucket) as usize
        }
    }

    fn bucket_range(&self, idx: usize) -> (i64, i64) {
        let s = self.start + idx as i64 * self.bucket;
        (s, (s + self.bucket).min(self.now))
    }

    /// Calls `f` with each bucket index overlapped by `[from, to)` and the part of the interval
    /// within that bucket. Empty intervals and the parts outside the window are skipped.
    fn for_each(&self, from: i64, to: i64, mut f: impl FnMut(usize, i64, i64)) {
        let from = from.max(self.start);
        let to = to.min(self.now);
        if from >= to {
            return;
        }
        let first = ((from - self.start) / self.bucket) as usize;
        let last = ((to - 1 - self.start) / self.bucket) as usize;
        for idx in first..=last {
            let (bs, be) = self.bucket_range(idx);
            f(idx, from.max(bs), to.min(be));
        }
    }
}

fn round4(x: f64) -> f64 {
    (x * 10_000.0).round() / 10_000.0
}

/// Total length of the union of `intervals`.
fn union_length(intervals: &mut [(i64, i64)]) -> i64 {
    intervals.sort_unstable();
    let mut total = 0;
    let mut current: Option<(i64, i64)> = None;
    for &(s, e) in intervals.iter() {
        match &mut current {
            Some((_, ce)) if s <= *ce => *ce = (*ce).max(e),
            _ => {
                if let Some((cs, ce)) = current {
                    total += ce - cs;
                }
                current = Some((s, e));
            }
        }
    }
    if let Some((cs, ce)) = current {
        total += ce - cs;
    }
    total
}

/// Highest number of `intervals` (half-open) overlapping at one moment.
fn max_overlap(intervals: &[(i64, i64)]) -> u32 {
    let mut events: Vec<(i64, i32)> = intervals
        .iter()
        .flat_map(|&(s, e)| [(s, 1), (e, -1)])
        .collect();
    // At equal times an end goes first: an interval ending when another starts doesn't overlap it.
    events.sort_unstable();
    let mut current = 0i32;
    let mut max = 0i32;
    for (_, delta) in events {
        current += delta;
        max = max.max(current);
    }
    max as u32
}

/// The buckets of one machine from its tasks and sessions, over `window` ending at `now`.
pub(crate) fn compute_buckets(
    now: Timestamp,
    window: Duration,
    bucket: Duration,
    tasks: &[StatsTask],
    sessions: &[StatsSession],
) -> Vec<StatsBucket> {
    let grid = Grid {
        start: window_start(now, window, bucket).as_microsecond(),
        now: now.as_microsecond(),
        bucket: bucket.as_micros() as i64,
    };
    let mut accs: Vec<Acc> = (0..grid.len()).map(|_| Acc::default()).collect();
    let us = |t: Timestamp| t.as_microsecond();

    for task in tasks {
        let created = us(task.created_at);
        let finished = task.finished_at.map_or(grid.now, us);
        grid.for_each(created, finished, |i, _, _| {
            accs[i].users.insert(task.user_id);
        });
        let waiting_end = task.started_at.map_or(finished, |s| us(s).min(finished));
        grid.for_each(created, waiting_end, |i, s, e| accs[i].waiting.push((s, e)));
        if let Some(started) = task.started_at {
            grid.for_each(us(started), finished, |i, s, e| accs[i].exec.push((s, e)));
        }
    }
    for session in sessions {
        let weight = session
            .share_per_mille
            .map_or(1.0, |share| f64::from(share) / 1000.0);
        let closed = session.closed_at.map_or(grid.now, us);
        grid.for_each(us(session.opened_at), closed, |i, s, e| {
            accs[i].session_us += weight * (e - s) as f64;
        });
    }

    accs.into_iter()
        .enumerate()
        .map(|(idx, mut acc)| {
            let (bs, be) = grid.bucket_range(idx);
            let len = (be - bs) as f64;
            StatsBucket {
                start: Timestamp::from_microsecond(bs).expect("bucket start in range"),
                task_utilization: round4(union_length(&mut acc.exec) as f64 / len),
                session_utilization: round4((acc.session_us / len).min(1.0)),
                waiting_tasks: max_overlap(&acc.waiting),
                active_users: acc.users.len() as u32,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const BUCKET: Duration = Duration::from_secs(120);
    const WINDOW: Duration = Duration::from_secs(600);

    /// `secs` seconds after a bucket-aligned origin.
    fn t(secs: i64) -> Timestamp {
        Timestamp::from_second(1_800_000_000 + secs).unwrap()
    }

    fn task(user: i32, created: i64, started: Option<i64>, finished: Option<i64>) -> StatsTask {
        StatsTask {
            machine_id: MachineId::from_db(1),
            user_id: user,
            created_at: t(created),
            started_at: started.map(t),
            finished_at: finished.map(t),
        }
    }

    fn session(opened: i64, closed: Option<i64>, share: Option<u16>) -> StatsSession {
        StatsSession {
            opened_at: t(opened),
            closed_at: closed.map(t),
            share_per_mille: share,
        }
    }

    #[test]
    fn window_starts_at_next_boundary() {
        assert_eq!(window_start(t(600), WINDOW, BUCKET), t(0));
        assert_eq!(window_start(t(630), WINDOW, BUCKET), t(120));
    }

    #[test]
    fn empty_machine_has_zero_buckets() {
        let buckets = compute_buckets(t(630), WINDOW, BUCKET, &[], &[]);
        // 120, 240, 360, 480 full; 600 partial (30 s).
        assert_eq!(buckets.len(), 5);
        assert_eq!(buckets[0].start, t(120));
        assert_eq!(buckets[4].start, t(600));
        for b in &buckets {
            assert_eq!(b.task_utilization, 0.0);
            assert_eq!(b.session_utilization, 0.0);
            assert_eq!(b.waiting_tasks, 0);
            assert_eq!(b.active_users, 0);
        }
    }

    #[test]
    fn overlapping_execution_is_not_counted_twice() {
        let tasks = [
            task(1, 0, Some(0), Some(60)),
            task(1, 0, Some(30), Some(90)),
        ];
        let b = compute_buckets(t(600), WINDOW, BUCKET, &tasks, &[]);
        assert_eq!(b[0].task_utilization, 0.75);
    }

    #[test]
    fn interval_is_split_across_buckets() {
        let tasks = [task(1, 0, Some(60), Some(180))];
        let b = compute_buckets(t(600), WINDOW, BUCKET, &tasks, &[]);
        assert_eq!(b[0].task_utilization, 0.5);
        assert_eq!(b[1].task_utilization, 0.5);
        assert_eq!(b[2].task_utilization, 0.0);
        assert_eq!(b[0].waiting_tasks, 1);
        assert_eq!(b[1].waiting_tasks, 0);
        assert_eq!(b[1].active_users, 1);
        assert_eq!(b[2].active_users, 0);
    }

    #[test]
    fn unfinished_task_runs_until_now_and_partial_bucket() {
        // Last bucket: 600..630 (30 s), fully executing.
        let tasks = [task(1, 500, Some(500), None)];
        let b = compute_buckets(t(630), WINDOW, BUCKET, &tasks, &[]);
        let last = b.last().unwrap();
        assert_eq!(last.start, t(600));
        assert_eq!(last.task_utilization, 1.0);
        assert_eq!(last.active_users, 1);
        assert_eq!(b[3].task_utilization, 0.8333); // 480..600, executing 500..600
    }

    #[test]
    fn task_never_started_only_waits() {
        let tasks = [task(1, 10, None, Some(50)), task(2, 20, None, None)];
        let b = compute_buckets(t(600), WINDOW, BUCKET, &tasks, &[]);
        assert_eq!(b[0].task_utilization, 0.0);
        assert_eq!(b[0].waiting_tasks, 2);
        assert_eq!(b[0].active_users, 2);
        assert_eq!(b[4].waiting_tasks, 1);
        assert_eq!(b[4].active_users, 1);
    }

    #[test]
    fn waiting_counts_the_maximum_overlap() {
        let tasks = [
            task(1, 0, Some(30), Some(40)),
            task(1, 10, Some(40), Some(50)),
            task(2, 20, Some(50), Some(60)),
            // Starts waiting exactly when the first one starts running: max stays 3.
            task(2, 30, Some(60), Some(70)),
        ];
        let b = compute_buckets(t(600), WINDOW, BUCKET, &tasks, &[]);
        assert_eq!(b[0].waiting_tasks, 3);
        assert_eq!(b[0].active_users, 2);
    }

    #[test]
    fn tasks_outside_the_window_are_ignored() {
        let tasks = [task(1, -500, Some(-400), Some(-300))];
        let b = compute_buckets(t(600), WINDOW, BUCKET, &tasks, &[]);
        assert!(b.iter().all(|b| b.active_users == 0));
    }

    #[test]
    fn sessions_are_weighted_by_share_and_capped() {
        let sessions = [
            session(0, Some(120), None),
            session(120, Some(240), Some(250)),
            session(240, None, None),
            session(240, None, Some(500)),
        ];
        let b = compute_buckets(t(600), WINDOW, BUCKET, &[], &sessions);
        assert_eq!(b[0].session_utilization, 1.0);
        assert_eq!(b[1].session_utilization, 0.25);
        assert_eq!(b[2].session_utilization, 1.0);
        assert_eq!(b[4].session_utilization, 1.0);
    }
}
