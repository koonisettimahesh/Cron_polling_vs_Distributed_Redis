"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
const express_1 = __importDefault(require("express"));
const uuid_1 = require("uuid");
const db_1 = require("./db");
const queue_1 = require("./queue");
const config_1 = require("./config");
const api_1 = require("@bull-board/api");
const bullMQAdapter_1 = require("@bull-board/api/bullMQAdapter");
const express_2 = require("@bull-board/express");
const app = (0, express_1.default)();
app.use(express_1.default.json());
// Set up Bull-Board Dashboard for monitoring BullMQ queue
const serverAdapter = new express_2.ExpressAdapter();
serverAdapter.setBasePath('/admin/queues');
(0, api_1.createBullBoard)({
    queues: [new bullMQAdapter_1.BullMQAdapter(queue_1.exportQueue)],
    serverAdapter: serverAdapter,
});
app.use('/admin/queues', serverAdapter.getRouter());
// Endpoint: POST /api/export
app.post('/api/export', async (req, res) => {
    const { type, priority = 10, user_id } = req.body;
    // Validation
    if (!type || (type !== 'CRON' && type !== 'QUEUE')) {
        return res.status(400).json({ error: "Invalid type. Must be 'CRON' or 'QUEUE'" });
    }
    const priorityVal = parseInt(priority, 10);
    if (isNaN(priorityVal) || priorityVal < 1 || priorityVal > 10) {
        return res.status(400).json({ error: "Invalid priority. Must be a number between 1 and 10" });
    }
    if (!user_id || typeof user_id !== 'string') {
        return res.status(400).json({ error: "Invalid user_id. Must be a non-empty string" });
    }
    const jobId = (0, uuid_1.v4)();
    const submittedAt = Date.now();
    try {
        // 1. Insert into postgres jobs table
        await db_1.pool.query(`INSERT INTO jobs (id, type, priority, status, submitted_at, attempts) 
       VALUES ($1, $2, $3, 'PENDING', $4, 0)`, [jobId, type, priorityVal, submittedAt]);
        // 2. Dispatch to queue if type is QUEUE
        if (type === 'QUEUE') {
            await queue_1.exportQueue.add('export', { jobId, userId: user_id, priority: priorityVal }, {
                jobId: jobId, // Set BullMQ job ID same as db UUID
                priority: priorityVal,
                attempts: 4, // 1 initial + 3 retries
                backoff: {
                    type: 'exponential',
                    delay: 5000, // 5s, 10s, 20s
                },
            });
        }
        console.log(`Submitted ${type} job: ${jobId} (priority: ${priorityVal})`);
        return res.status(201).json({
            job_id: jobId,
            status: 'PENDING',
            type: type,
        });
    }
    catch (err) {
        console.error('Error submitting job:', err);
        return res.status(500).json({ error: 'Internal Server Error' });
    }
});
// Endpoint: GET /api/jobs/:id (for verification and debugging)
app.get('/api/jobs/:id', async (req, res) => {
    try {
        const jobRes = await db_1.pool.query('SELECT * FROM jobs WHERE id = $1', [req.params.id]);
        if (jobRes.rows.length === 0) {
            return res.status(404).json({ error: 'Job not found' });
        }
        const logRes = await db_1.pool.query('SELECT * FROM execution_logs WHERE job_id = $1 ORDER BY started_at ASC', [req.params.id]);
        return res.json({
            job: jobRes.rows[0],
            execution_logs: logRes.rows,
        });
    }
    catch (err) {
        console.error('Error fetching job details:', err);
        return res.status(500).json({ error: 'Internal Server Error' });
    }
});
// Startup server logic
const PORT = config_1.config.port;
async function startServer() {
    try {
        // Run DB Migrations
        await (0, db_1.runMigrations)();
        app.listen(PORT, () => {
            console.log(`API Server is running on port ${PORT}`);
            console.log(`Queue Dashboard available at http://localhost:${PORT}/admin/queues`);
        });
    }
    catch (err) {
        console.error('Failed to start API Server:', err);
        process.exit(1);
    }
}
startServer();
