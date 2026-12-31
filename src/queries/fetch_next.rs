use apalis_core::worker::context::WorkerContext;
use sqlx::Executor;

use crate::{PgTask, config::Config, error::Error};

/// Fetch and fence the next batch of tasks from PostgreSQL
pub async fn fetch_next<E>(
    conn: &mut E,
    config: &Config,
    worker: &WorkerContext,
) -> Result<Vec<PgTask>, Error>
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres>,
{
    use crate::from_row::PgTaskRow;
    let job_type = config.queue.as_ref();
    let buffer_size = config.batch_size as i32;
    let worker = worker.name();

    sqlx::query_file_as!(
        PgTaskRow,
        "queries/task/fetch_next.sql",
        worker,
        job_type,
        buffer_size
    )
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(|row| {
        if row.claim_token.is_none() {
            return Err(Error::MissingClaimToken);
        }
        row.try_into()
    })
    .collect()
}
