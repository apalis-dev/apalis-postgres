use std::time::Duration;

use apalis_core::worker::context::WorkerContext;
use sqlx::Executor;

use crate::{error::Error, timestamp::Timestamp};

/// Register a worker in the database
///
/// Errors if worker already exists
pub async fn register_worker<E>(
    conn: &mut E,
    queue: &str,
    worker: &WorkerContext,
    last_seen: &Timestamp,
    backend_type: &str,
    lock_timeout: Duration,
) -> Result<(), Error>
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres>,
{
    let res = sqlx::query_file!(
        "queries/worker/register.sql",
        worker.name(),
        queue,
        backend_type,
        worker.get_service(),
        last_seen,
        lock_timeout.as_secs_f64()
    )
    .execute(conn)
    .await?;
    if res.rows_affected() == 0 {
        return Err(Error::WorkerAlreadyExists(worker.name().to_owned()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use apalis_core::{
        backend::{TaskSink, ext::BackendExt},
        error::BoxDynError,
        worker::{builder::WorkerBuilder, context::WorkerContext},
    };
    use sqlx::PgPool;
    use std::{
        env,
        time::{SystemTime, UNIX_EPOCH},
    };

    use crate::{Config, PostgresStorage};

    async fn job_state(admin: &PgPool, queue: &str) -> (String, Option<String>) {
        sqlx::query_as("SELECT status, lock_by FROM apalis.jobs WHERE job_type = $1")
            .bind(queue)
            .fetch_one(admin)
            .await
            .unwrap()
    }

    async fn never_finish(_: u32) -> Result<(), BoxDynError> {
        std::future::pending().await
    }

    async fn stop_after_task(_: u32, wrk: WorkerContext) -> Result<(), BoxDynError> {
        wrk.stop().unwrap();
        Ok(())
    }

    #[tokio::test]
    async fn reregistered_worker_recovers_previous_jobs() {
        let url = env::var("DATABASE_URL").unwrap();
        let admin = PgPool::connect(&url).await.unwrap();
        PostgresStorage::setup(&admin).await.unwrap();

        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let queue = format!("reregister-{suffix}");
        let name = format!("reregister-worker-{suffix}");
        let config = Config::default()
            .queue(&queue)
            .heartbeat_interval(Duration::from_secs(1))
            .missed_heartbeats(3);

        let first_pool = PgPool::connect(&url).await.unwrap();
        let mut backend = PostgresStorage::new(&first_pool).with_config(config.clone());
        backend.push(1u32).await.unwrap();
        let first_run = tokio::spawn(
            WorkerBuilder::new(name.as_str())
                .backend(backend)
                .build(never_finish)
                .run(),
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            while job_state(&admin, &queue).await != ("Running".to_owned(), Some(name.clone())) {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("job wasn't locked by the first run");
        first_run.abort();
        first_pool.close().await;

        let second_pool = PgPool::connect(&url).await.unwrap();
        let backend = PostgresStorage::new(&second_pool).with_config(config.clone());
        let second_run = WorkerBuilder::new(name.as_str())
            .backend(backend)
            .build(stop_after_task)
            .run();

        let result = tokio::time::timeout(Duration::from_secs(3), second_run)
            .await
            .unwrap();
        let (status, lock_by) = job_state(&admin, &queue).await;
        assert_eq!(
            status, "Running",
            "job should still be reported as running: status {status}, lock_by {lock_by:?}"
        );
        second_pool.close().await;
        assert!(
            result.is_err(),
            "job was never recovered: status {status}, lock_by {lock_by:?}"
        );
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("WorkerAlreadyExists"),
            "Worker couldn't register as it is still registered from the first run, but it should have been able to re-register and recover its job."
        );

        // Wait for the heartbeat to expire
        tokio::time::sleep(Duration::from_secs(4)).await;

        let third_pool = PgPool::connect(&url).await.unwrap();
        let q = queue.clone();
        let backend = PostgresStorage::new(&third_pool)
            .with_config(config)
            .after_start(move |pg| {
                let pool = pg.pool().clone();
                let q = q.clone();
                async move {
                    let (status, lock_by) = job_state(&pool, &q).await;
                    assert_eq!(
                        status, "Pending",
                        "job should still be reported as pending: status {status}, lock_by {lock_by:?}"
                    );
                    Ok(())
                }
            });
        let third_run = WorkerBuilder::new(name.as_str())
            .backend(backend)
            .build(stop_after_task)
            .run();

        let result = tokio::time::timeout(Duration::from_secs(3), third_run)
            .await
            .unwrap();

        let (status, lock_by) = job_state(&admin, &queue).await;

        assert_eq!(
            status, "Done",
            "job was recovered: status {status}, lock_by {lock_by:?}"
        );

        assert!(
            result.is_ok(),
            "job was recovered: status {status}, lock_by {lock_by:?}"
        );
    }
}
