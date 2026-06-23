"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
const db_1 = require("./db");
const config_1 = require("./config");
const workerId = process.env.WORKER_ID || `cron-worker-${Math.random().toString(36).substring(2, 9)}`;
const enableLocking = config_1.config.enableAdvisoryLocking;
const intervalMs = config_1.config.cronIntervalMs;
console.log(`Starting Cron Service (${workerId}) with interval ${intervalMs}ms. Advisory locking: ${enableLocking}`);
async function pollAndProcessJobs() {
    // We use pool.connect() to check out a client session.
    // This is required because session advisory locks must be held and released
    // on the SAME client connection session.
    const client = await db_1.pool.connect();
    try {
        // 1. Fetch pending CRON jobs
        const selectRes = await client.query("SELECT id, attempts FROM jobs WHERE type = 'CRON' AND status = 'PENDING' ORDER BY submitted_at ASC");
        const pendingJobs = selectRes.rows;
        if (pendingJobs.length > 0) {
            console.log(`[${workerId}] Found ${pendingJobs.length} pending CRON jobs.`);
        }
        for (const job of pendingJobs) {
            const jobId = job.id;
            let hasLock = false;
            if (enableLocking) {
                // Try to acquire session-level advisory lock on the job's UUID hash
                const lockRes = await client.query("SELECT pg_try_advisory_lock(hashtext($1::text)) as locked", [jobId]);
                hasLock = lockRes.rows[0].locked;
                if (!hasLock) {
                    console.log(`[${workerId}] Failed to acquire advisory lock for job ${jobId}. Skipping.`);
                    continue;
                }
                console.log(`[${workerId}] Acquired advisory lock for job ${jobId}.`);
            }
            try {
                // Double check status inside transaction/after locking (if locking is enabled, status must still be PENDING)
                const statusRes = await client.query("SELECT status, attempts FROM jobs WHERE id = $1", [jobId]);
                const currentStatus = statusRes.rows[0]?.status;
                const currentAttempts = statusRes.rows[0]?.attempts || 0;
                if (enableLocking && currentStatus !== 'PENDING') {
                    console.log(`[${workerId}] Job ${jobId} is no longer PENDING (status: ${currentStatus}). Skipping.`);
                    continue;
                }
                // 2. Mark job as ACTIVE, record started_at
                const startedAt = Date.now();
                const newAttempts = currentAttempts + 1;
                await client.query("UPDATE jobs SET status = 'ACTIVE', started_at = $1, worker_id = $2, attempts = $3 WHERE id = $4", [startedAt, workerId, newAttempts, jobId]);
                // 3. Log execution start
                await client.query("INSERT INTO execution_logs (job_id, worker_id, started_at) VALUES ($1, $2, $3)", [jobId, workerId, startedAt]);
                console.log(`[${workerId}] Processing job ${jobId} (Attempt ${newAttempts})...`);
                // 4. Simulate work
                const sleepMs = (0, config_1.getMockSleepDuration)();
                await (0, config_1.sleep)(sleepMs);
                // 5. Mark job as DONE, record completed_at
                const completedAt = Date.now();
                await client.query("UPDATE jobs SET status = 'DONE', completed_at = $1 WHERE id = $2", [completedAt, jobId]);
                // 6. Update execution log completion
                await client.query("UPDATE execution_logs SET completed_at = $1 WHERE job_id = $2 AND worker_id = $3 AND started_at = $4", [completedAt, jobId, workerId, startedAt]);
                console.log(`[${workerId}] Completed job ${jobId} in ${completedAt - startedAt}ms.`);
            }
            catch (err) {
                console.error(`[${workerId}] Error processing job ${jobId}:`, err);
                // Set job to FAILED on error
                await client.query("UPDATE jobs SET status = 'FAILED' WHERE id = $1", [jobId]);
            }
            finally {
                if (enableLocking && hasLock) {
                    // Release the advisory lock on the connection session
                    await client.query("SELECT pg_advisory_unlock(hashtext($1::text))", [jobId]);
                    console.log(`[${workerId}] Released advisory lock for job ${jobId}.`);
                }
            }
        }
    }
    catch (err) {
        console.error(`[${workerId}] Error in Cron poll loop:`, err);
    }
    finally {
        client.release();
    }
}
async function runCronService() {
    await pollAndProcessJobs();
    setTimeout(runCronService, intervalMs);
}
// Start the cron service loop
runCronService();
