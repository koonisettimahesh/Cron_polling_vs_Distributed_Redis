const { Client } = require('pg');

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

async function verify() {
  console.log('--- Verifying Advisory Locking (No Double Processing) ---');
  console.log('Inserting 10 CRON jobs directly into the database...');

  const client = new Client({ connectionString: 'postgresql://postgres:postgres@localhost:5432/jobs_db' });
  await client.connect();
  try {
    const { v4: uuidv4 } = require('uuid');
    const jobIds = [];
    const now = Date.now();
    for (let i = 0; i < 10; i++) {
      const id = require('crypto').randomUUID();
      await client.query(
        `INSERT INTO jobs (id, type, priority, status, submitted_at, attempts) VALUES ($1, 'CRON', 10, 'PENDING', $2, 0)`,
        [id, now + i]
      );
      jobIds.push(id);
    }
    console.log(`Inserted 10 CRON jobs.`);

    // Wait for all to complete (cron interval is 10s, work is 2-10s per job)
    console.log('Waiting for all 10 CRON jobs to complete (may take ~100-200s)...');
    while (true) {
      const res = await client.query(
        `SELECT id, status FROM jobs WHERE id = ANY($1)`,
        [jobIds]
      );
      const done = res.rows.filter(r => r.status === 'DONE' || r.status === 'FAILED').length;
      process.stdout.write(`\rProgress: ${done}/10 completed...`);
      if (done === 10) { console.log(''); break; }
      await sleep(2000);
    }

    // Check execution_logs for double processing
    const logRes = await client.query(
      `SELECT job_id, COUNT(*) as log_count FROM execution_logs WHERE job_id = ANY($1) GROUP BY job_id`,
      [jobIds]
    );
    const doubleProcessed = logRes.rows.filter(r => parseInt(r.log_count) > 1);

    console.log('\nExecution log counts per job:');
    logRes.rows.forEach(r => console.log(`  Job ${r.job_id}: ${r.log_count} execution(s)`));

    if (doubleProcessed.length === 0) {
      console.log('✅ Advisory locking verified: No job was double-processed!');
    } else {
      console.log(`❌ ${doubleProcessed.length} jobs were double-processed! Advisory locking may have an issue.`);
      doubleProcessed.forEach(r => console.log(`  Job ${r.job_id} processed ${r.log_count} times`));
    }
  } finally {
    await client.end();
  }
}

verify().catch(err => { console.error('❌ Failed:', err); process.exit(1); });
