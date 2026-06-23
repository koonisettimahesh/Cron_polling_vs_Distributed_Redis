"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
const bullmq_1 = require("bullmq");
const db_1 = require("./db");
const queue_1 = require("./queue");
const config_1 = require("./config");
const workerId = process.env.WORKER_ID || `queue-worker-${Math.random().toString(36).substring(2, 9)}`;
console.log(`Starting Queue Worker (${workerId}) with concurrency 3`);
const worker = new bullmq_1.Worker(queue_1.exportQueueName, async (job) => {
    const { jobId, userId, priority } = job.data;
    const currentAttempt = job.attemptsMade + 1; // BullMQ counts attemptsMade starting at 0
    const startedAt = Date.now();
    // 1. Update database: ACTIVE status, worker_id, increment attempts, record started_at
    await db_1.pool.query(`UPDATE jobs 
       SET status = 'ACTIVE', started_at = $1, worker_id = $2, attempts = $3 
       WHERE id = $4`, [startedAt, workerId, currentAttempt, jobId]);
    // 2. Insert into execution_logs
    await db_1.pool.query(`INSERT INTO execution_logs (job_id, worker_id, started_at) 
       VALUES ($1, $2, $3)`, [jobId, workerId, startedAt]);
    console.log(`[${workerId}] Started processing job ${jobId} (Attempt ${currentAttempt}/${job.opts.attempts})`);
    // 3. Simulate 20% failure rate
    // We only simulate failure if it's not a special manual verification job (e.g. user_id = 'test-force-success')
    const shouldFail = userId !== 'test-force-success' && Math.random() < 0.2;
    if (shouldFail) {
        console.log(`[${workerId}] Simulating random failure for job ${jobId}`);
        throw new Error(`Simulated worker failure for job ${jobId}`);
    }
    // 4. Simulate work (sleep 2-10s)
    const sleepMs = (0, config_1.getMockSleepDuration)();
    await (0, config_1.sleep)(sleepMs);
    // 5. Update database: DONE status, record completed_at
    const completedAt = Date.now();
    await db_1.pool.query(`UPDATE jobs 
       SET status = 'DONE', completed_at = $1 
       WHERE id = $2`, [completedAt, jobId]);
    // 6. Update execution log completed_at
    await db_1.pool.query(`UPDATE execution_logs 
       SET completed_at = $1 
       WHERE job_id = $2 AND worker_id = $3 AND started_at = $4`, [completedAt, jobId, workerId, startedAt]);
    console.log(`[${workerId}] Completed job ${jobId} in ${completedAt - startedAt}ms`);
}, {
    connection: queue_1.redisConnection,
    concurrency: 3,
    lockDuration: 5000, // Keep lock duration short (5s) for quick stall detection
    stalledInterval: 5000, // Check for stalled jobs every 5s
});
// Worker error handler
worker.on('error', (err) => {
    console.error(`[${workerId}] Global worker error:`, err);
});
// Event listener for failed jobs (individual attempts failed)
worker.on('failed', async (job, err) => {
    if (!job)
        return;
    const jobId = job.data.jobId;
    const attemptsMade = job.attemptsMade;
    const maxAttempts = job.opts.attempts || 4;
    if (attemptsMade >= maxAttempts) {
        // All attempts exhausted: Mark as FAILED
        console.log(`[${workerId}] Job ${jobId} failed permanently after ${attemptsMade} attempts.`);
        await db_1.pool.query(`UPDATE jobs 
       SET status = 'FAILED', attempts = $1 
       WHERE id = $2`, [attemptsMade, jobId]);
    }
    else {
        // Retrying: set status back to PENDING and update attempts count
        console.log(`[${workerId}] Job ${jobId} failed attempt ${attemptsMade}. Retrying in backoff delay.`);
        await db_1.pool.query(`UPDATE jobs 
       SET status = 'PENDING', attempts = $1 
       WHERE id = $2`, [attemptsMade, jobId]);
    }
});
