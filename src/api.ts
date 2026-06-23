import express from 'express';
import { v4 as uuidv4 } from 'uuid';
import { pool, runMigrations } from './db';
import { exportQueue } from './queue';
import { config } from './config';
import { createBullBoard } from '@bull-board/api';
import { BullMQAdapter } from '@bull-board/api/bullMQAdapter';
import { ExpressAdapter } from '@bull-board/express';

const app = express();
app.use(express.json());

// Set up Bull-Board Dashboard for monitoring BullMQ queue
const serverAdapter = new ExpressAdapter();
serverAdapter.setBasePath('/admin/queues');

createBullBoard({
  queues: [new BullMQAdapter(exportQueue as any) as any],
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

  const jobId = uuidv4();
  const submittedAt = Date.now();

  try {
    // 1. Insert into postgres jobs table
    await pool.query(
      `INSERT INTO jobs (id, type, priority, status, submitted_at, attempts) 
       VALUES ($1, $2, $3, 'PENDING', $4, 0)`,
      [jobId, type, priorityVal, submittedAt]
    );

    // 2. Dispatch to queue if type is QUEUE
    if (type === 'QUEUE') {
      await exportQueue.add(
        'export',
        { jobId, userId: user_id, priority: priorityVal },
        {
          jobId: jobId, // Set BullMQ job ID same as db UUID
          priority: priorityVal,
          attempts: 4, // 1 initial + 3 retries
          backoff: {
            type: 'exponential',
            delay: 5000, // 5s, 10s, 20s
          },
        }
      );
    }

    console.log(`Submitted ${type} job: ${jobId} (priority: ${priorityVal})`);

    return res.status(201).json({
      job_id: jobId,
      status: 'PENDING',
      type: type,
    });
  } catch (err) {
    console.error('Error submitting job:', err);
    return res.status(500).json({ error: 'Internal Server Error' });
  }
});

// Endpoint: GET /api/jobs/:id (for verification and debugging)
app.get('/api/jobs/:id', async (req, res) => {
  try {
    const jobRes = await pool.query('SELECT * FROM jobs WHERE id = $1', [req.params.id]);
    if (jobRes.rows.length === 0) {
      return res.status(404).json({ error: 'Job not found' });
    }
    const logRes = await pool.query(
      'SELECT * FROM execution_logs WHERE job_id = $1 ORDER BY started_at ASC',
      [req.params.id]
    );
    return res.json({
      job: jobRes.rows[0],
      execution_logs: logRes.rows,
    });
  } catch (err) {
    console.error('Error fetching job details:', err);
    return res.status(500).json({ error: 'Internal Server Error' });
  }
});

// Startup server logic
const PORT = config.port;

async function startServer() {
  try {
    // Run DB Migrations
    await runMigrations();

    app.listen(PORT, () => {
      console.log(`API Server is running on port ${PORT}`);
      console.log(`Queue Dashboard available at http://localhost:${PORT}/admin/queues`);
    });
  } catch (err) {
    console.error('Failed to start API Server:', err);
    process.exit(1);
  }
}

startServer();
