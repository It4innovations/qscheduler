use axum::{Json, extract::State, http::StatusCode};
use runner::reactor::get_machine_stats;
use runner::stats::MachineStats;
use std::sync::Arc;
use std::time::Instant;

use crate::{AppState, internal_error};

/// Get anonymized usage statistics of all machines over the last 6 hours. Needs no token.
///
/// Per machine, the window is split into 2-minute buckets (`bucket_secs`) reporting how much of
/// the time tasks were executing and sessions held the machine, the highest number of waiting
/// tasks, and how many distinct users had unfinished tasks. Every session open within the window
/// is listed with its open and close times. No user, project, task or session is identified.
///
/// The response is cached: it may be up to a minute old (see `generated_at`).
#[utoipa::path(
    get,
    path = "/stats",
    responses(
        (status = 200, description = "Statistics of all machines", body = MachineStats)
    )
)]
pub(crate) async fn get_stats_handler(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Arc<MachineStats>>, (StatusCode, String)> {
    // Held while computing, so concurrent requests on an expired cache compute it only once.
    let mut cache = state.stats_cache.lock().await;
    if let Some((computed_at, stats)) = cache.as_ref()
        && computed_at.elapsed() < state.stats_cache_ttl
    {
        return Ok(Json(stats.clone()));
    }
    let stats = Arc::new(
        get_machine_stats(&state.core_ref)
            .await
            .map_err(internal_error)?,
    );
    *cache = Some((Instant::now(), stats.clone()));
    Ok(Json(stats))
}
