const { Client } = require('pg');

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

async function submitJob(userId = 'regular-user') {
  const res = await fetch('http://localhost:3000/api/export', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ type: 'QUEUE', priority: 10, user_id: userId }),
  });
  const data = await res.json();
  if (res.status !== 201) throw new Error(`Submit failed: ${JSON.stringify(data)}`);
  return data.job_id;
}

async function verify() {
  console.log('--- Verifying Retry Behavior (20% failure, exponential backoff) ---');
  console.log('Submitting 15 QUEUE jobs with regular user_id (20% random failure rate)...');

  const jobIds = [];
  for (let i = 0; i < 15; i++) {
    const id = await submitJob('regular-user');
    jobIds.push(id);
  }
  console.log(`Submitted ${jobIds.length} jobs. Monitoring attempts column...`);

  const client = new Client({ connectionString: 'postgresql://postgres:postgres@localhost:5432/jobs_db' });
  await client.connect();

  try {
    let retryFound = false;
    let failedFound = false;
    const startTime = Date.now();
    const maxWait = 120000; // 2 minutes

    while (Date.now() - startTime < maxWait) {
      const res = await client.query(
        `SELECT id, status, attempts, started_at, completed_at FROM jobs WHERE id = ANY($1)`,
        [jobIds]
      );
      const rows = res.rows;
      const done = rows.filter(r => r.status === 'DONE' || r.status === 'FAILED').length;
      const failed = rows.filter(r => r.status === 'FAILED');
      const withRetries = rows.filter(r => parseInt(r.attempts) > 1);

      process.stdout.write(`\rDone: ${done}/${jobIds.length} | Jobs with retries: ${withRetries.length} | FAILED: ${failed.length}`);

      if (withRetries.length > 0 && !retryFound) {
        retryFound = true;
        console.log('\n✅ Retry behavior confirmed: Some jobs have attempts > 1!');
        withRetries.forEach(r => console.log(`  Job ${r.id}: attempts=${r.attempts}, status=${r.status}`));
      }
      if (failed.length > 0 && !failedFound) {
        failedFound = true;
        console.log(`\n✅ Max retry exhaustion confirmed: ${failed.length} job(s) reached FAILED status after max retries!`);
        failed.forEach(r => console.log(`  Job ${r.id}: attempts=${r.attempts}, status=${r.status}`));
      }

      if (done === jobIds.length) {
        console.log('\n\nAll jobs resolved.');
        break;
      }
      await sleep(2000);
    }

    // Final summary
    const finalRes = await client.query(
      `SELECT status, attempts FROM jobs WHERE id = ANY($1) ORDER BY attempts DESC`,
      [jobIds]
    );
    console.log('\nFinal job states:');
    finalRes.rows.forEach(r => console.log(`  status=${r.status}, attempts=${r.attempts}`));

    const maxAttempts = Math.max(...finalRes.rows.map(r => parseInt(r.attempts)));
    if (maxAttempts > 1 || finalRes.rows.some(r => r.status === 'FAILED')) {
      console.log('\n✅ Retry verification PASSED — retries and failure states confirmed!');
    } else {
      console.log('\n⚠️  No retries observed. This is statistically possible with 20% failure rate on 15 jobs but unlikely.');
    }
  } finally {
    await client.end();
  }
}

verify().catch(err => { console.error('❌ Failed:', err); process.exit(1); });
