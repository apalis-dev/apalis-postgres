//! Queries needed for polling, updating and exposing tasks.
use apalis_core::{backend::persistence::ClaimToken, task::task_id::TaskId};
use serde::Serialize;

/// Identifies a specific claim of a durable task, not merely its worker.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, Hash)]
pub struct ClaimedTask {
    /// Stable task identifier.
    pub task_id: TaskId,
    /// Unique token returned by the claim operation.
    pub claim_token: ClaimToken,
}

mod fetch_by_id;
mod fetch_next;
mod handle_result;
mod keep_alive;
mod list_queues;
mod list_tasks;
mod list_workers;
mod lock_task;
mod metrics;
mod reenqueue_orphaned;
mod register_worker;
mod wait_for;

pub use crate::queries::{
    fetch_next::fetch_next, handle_result::ClaimedResult, handle_result::Payload as ResultPayload,
    handle_result::handle_results, keep_alive::keep_alive, lock_task::lock_tasks,
    reenqueue_orphaned::reenqueue_abandoned, reenqueue_orphaned::reenqueue_orphaned,
    register_worker::register_worker,
};
pub use crate::sink::push_tasks;

#[cfg(test)]
mod claim_fencing_tests {
    use super::*;
    use crate::{Config, PgTask, PostgresStorage};
    use apalis_core::{
        task::{builder::TaskBuilder, status::Status},
        worker::context::WorkerContext,
    };
    use sqlx::PgPool;

    fn claim(task: &PgTask) -> ClaimedTask {
        ClaimedTask {
            task_id: task.task_id().unwrap().clone(),
            claim_token: task.ctx().data().get::<ClaimToken>().unwrap().clone(),
        }
    }

    fn result(claim: &ClaimedTask, attempt: usize) -> ClaimedResult {
        ClaimedResult {
            claim_token: claim.claim_token.clone(),
            result: ResultPayload {
                task_id: claim.task_id.clone(),
                attempt,
                status: Status::Done,
                result: Ok(serde_json::Value::Null),
            },
        }
    }

    #[tokio::test]
    async fn stale_events_cannot_mutate_a_reclaimed_task() {
        let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
            .await
            .unwrap();
        PostgresStorage::<()>::setup(&pool).await.unwrap();
        let name = format!("fencing-{}", ulid::Ulid::generate());
        let worker = WorkerContext::new(&name);
        let config = Config::default().queue(&name).batch_size(1);
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO apalis.workers (id, worker_type, storage_name) VALUES ($1,$1,'postgres')",
        )
        .bind(&name)
        .execute(&mut *tx)
        .await
        .unwrap();
        push_tasks(
            &mut *tx,
            &name,
            vec![TaskBuilder::new(vec![1]).run_at_timestamp(0).build()],
        )
        .await
        .unwrap();
        let first = claim(&fetch_next(&mut *tx, &config, &worker).await.unwrap()[0]);
        assert_eq!(
            lock_tasks(&mut *tx, std::slice::from_ref(&first), &name)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            reenqueue_abandoned(&mut *tx, &name, &name, std::slice::from_ref(&first))
                .await
                .unwrap(),
            1
        );
        let second = claim(&fetch_next(&mut *tx, &config, &worker).await.unwrap()[0]);
        assert_eq!(first.task_id, second.task_id);
        assert_ne!(first.claim_token, second.claim_token);
        assert_eq!(
            lock_tasks(&mut *tx, std::slice::from_ref(&first), &name)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            reenqueue_abandoned(&mut *tx, &name, &name, std::slice::from_ref(&first))
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            handle_results(&mut *tx, &[result(&first, 1)], &name)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            lock_tasks(&mut *tx, std::slice::from_ref(&second), "foreign-worker")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            lock_tasks(&mut *tx, std::slice::from_ref(&second), &name)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            handle_results(&mut *tx, &[result(&second, 2)], "foreign-worker")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            handle_results(&mut *tx, &[result(&second, 2)], &name)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            handle_results(&mut *tx, &[result(&second, 2)], &name)
                .await
                .unwrap(),
            0
        );
        let state: (String, Option<String>, i32) =
            sqlx::query_as("SELECT status, claim_token, attempts FROM apalis.jobs WHERE id=$1")
                .bind(second.task_id.to_string())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(state, ("Done".into(), None, 2));
        tx.rollback().await.unwrap();
    }
}
