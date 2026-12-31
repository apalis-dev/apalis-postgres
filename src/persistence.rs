use std::{
    collections::HashSet,
    time::{SystemTime, UNIX_EPOCH},
};

use apalis_core::{
    backend::persistence::{ClaimToken, Persistence, TaskEvent},
    worker::context::WorkerContext,
};
use serde_json::Value;
use sqlx::PgPool;

use crate::{
    PgTask,
    config::Config,
    error::Error,
    queries::{
        self, ClaimedResult, ClaimedTask, fetch_next, keep_alive, reenqueue_abandoned,
        reenqueue_orphaned, register_worker,
    },
    sink::push_tasks,
    timestamp::Timestamp,
};

#[derive(Debug, Clone)]
pub(crate) struct SqlxPersistence {
    pub(crate) pool: PgPool,
    pub(crate) config: Config,
}

impl Persistence for SqlxPersistence {
    type Compact = Vec<u8>;
    type Error = Error;
    type Response = Value;
    async fn register(&mut self, worker: &WorkerContext) -> Result<(), Error> {
        let mut tx = self.pool.begin().await?;
        let dead_for = self.config.orphaned_duration().as_secs();
        let queue = self.config.queue.as_ref();
        let count = reenqueue_orphaned(&mut *tx, queue, dead_for).await?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        register_worker(
            &mut *tx,
            queue,
            worker,
            &Timestamp(now),
            "PgStorage",
            self.config.orphaned_duration(),
        )
        .await?;
        tx.commit().await?;
        if count > 0 {
            tracing::debug!(
                "{count} Re-enqueued orphaned tasks by worker {}",
                worker.name()
            );
        }
        tracing::debug!("Registered Worker: {}", worker.name());
        Ok(())
    }
    async fn heartbeat(&mut self, worker: &WorkerContext) -> Result<(), Error> {
        let mut txn = self.pool.begin().await?;
        let queue = self.config.queue.as_ref();
        let dead_for = self.config.orphaned_duration().as_secs();
        keep_alive(&mut *txn, queue, worker).await?;
        let count = reenqueue_orphaned(&mut *txn, queue, dead_for).await?;
        txn.commit().await?;
        if count > 0 {
            tracing::debug!(
                "Re-enqueued {count} orphaned tasks by worker {}",
                worker.name()
            );
        }
        Ok(())
    }
    async fn fetch_next(&mut self, worker: &WorkerContext) -> Result<Vec<PgTask>, Error> {
        let mut tx = self.pool.begin().await?;
        let res = fetch_next(&mut *tx, &self.config, worker).await?;
        tx.commit().await?;
        Ok(res)
    }

    async fn handle_events(
        &mut self,
        messages: Vec<TaskEvent<Self::Response>>,
        worker: &WorkerContext,
    ) -> Result<(), Error> {
        let pool = &self.pool;
        let mut locks = Vec::new();
        let mut acknowledgements = Vec::new();
        for event in messages {
            match event {
                TaskEvent::LockClaimed {
                    task_id,
                    claim_token,
                } => locks.push(ClaimedTask {
                    task_id,
                    claim_token,
                }),
                TaskEvent::CompleteClaimed {
                    result,
                    claim_token,
                } => acknowledgements.push(ClaimedResult {
                    result,
                    claim_token,
                }),
                TaskEvent::Lock { .. } | TaskEvent::Complete(_) => {
                    return Err(Error::MissingClaimToken);
                }
                _ => {}
            }
        }
        if locks.is_empty() && acknowledgements.is_empty() {
            return Ok(());
        }
        let acknowledged: HashSet<_> = acknowledgements
            .iter()
            .map(|ack| ClaimedTask {
                task_id: ack.result.task_id.clone(),
                claim_token: ack.claim_token.clone(),
            })
            .collect();
        locks.retain(|claim| !acknowledged.contains(claim));
        let mut tx = pool.begin().await?;
        if !acknowledgements.is_empty() {
            queries::handle_results(&mut *tx, &acknowledgements, worker.name()).await?;
        }
        if !locks.is_empty() {
            queries::lock_tasks(&mut *tx, &locks, worker.name()).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn reenqueue_abandoned(
        &mut self,
        tasks: Vec<PgTask>,
        worker: &WorkerContext,
    ) -> Result<u64, Error> {
        let config = &self.config;
        let pool = &self.pool;
        let mut txn = pool.begin().await?;
        let claims = tasks
            .iter()
            .map(|task| {
                Ok(ClaimedTask {
                    task_id: task.task_id().ok_or(Error::MissingClaimToken)?.clone(),
                    claim_token: task
                        .ctx()
                        .data()
                        .get::<ClaimToken>()
                        .ok_or(Error::MissingClaimToken)?
                        .clone(),
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let queue = config.queue.as_ref();
        let count = reenqueue_abandoned(&mut *txn, queue, worker.name(), &claims).await?;
        txn.commit().await?;
        Ok(count)
    }

    async fn push_tasks(&mut self, tasks: Vec<PgTask>) -> Result<(), Self::Error> {
        let queue = self.config.queue.as_ref();
        let mut tx = self.pool.begin().await?;
        push_tasks(&mut *tx, queue, tasks).await?;
        tx.commit().await?;
        Ok(())
    }
}
