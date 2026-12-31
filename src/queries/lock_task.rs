use crate::{error::Error, queries::ClaimedTask};
use sqlx::Executor;

/// Mark specifically claimed tasks running. Stale claims are ignored.
pub async fn lock_tasks<E>(
    conn: &mut E,
    claims: &[ClaimedTask],
    worker_id: &str,
) -> Result<u64, Error>
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres>,
{
    let payload = serde_json::to_value(claims).map_err(Error::JsonError)?;
    let res = sqlx::query_file!("queries/task/lock_by_id.sql", payload, worker_id)
        .execute(&mut *conn)
        .await?;
    Ok(res.rows_affected())
}
