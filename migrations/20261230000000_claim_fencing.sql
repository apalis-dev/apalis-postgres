-- Upgrade only with workers stopped: in-flight claims from older workers
-- have no token and must be requeued before the fenced protocol is used.
ALTER TABLE apalis.jobs ADD COLUMN claim_token TEXT;
UPDATE apalis.jobs SET status = 'Pending', lock_by = NULL, lock_at = NULL,
    done_at = NULL, attempts = attempts + 1
WHERE status IN ('Queued', 'Running');

CREATE OR REPLACE FUNCTION apalis.get_jobs(
    worker_id TEXT,
    v_job_type TEXT,
    v_job_count INTEGER DEFAULT 5
)
RETURNS SETOF apalis.jobs
LANGUAGE sql
VOLATILE
AS $$
    WITH jobs AS (
        SELECT id
        FROM apalis.jobs
        WHERE
            (
                status = 'Pending'
                OR (
                    status = 'Failed'
                    AND attempts < max_attempts
                )
            )
            AND run_at < now()
            AND job_type = v_job_type
        ORDER BY priority DESC, run_at ASC
        LIMIT v_job_count
        FOR UPDATE SKIP LOCKED
    )
    UPDATE apalis.jobs j
    SET
        status = 'Queued',
        lock_by = worker_id,
        lock_at = now(),
        claim_token = gen_random_uuid()::text
    FROM jobs
    WHERE j.id = jobs.id
    RETURNING j.*;
$$;
