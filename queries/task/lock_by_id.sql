UPDATE apalis.jobs AS jobs
SET status = 'Running', lock_at = now()
FROM jsonb_array_elements($1::jsonb) AS claim
WHERE jobs.id = claim ->> 'task_id'
    AND jobs.claim_token = claim ->> 'claim_token'
    AND jobs.lock_by = $2
    AND jobs.status = 'Queued';
