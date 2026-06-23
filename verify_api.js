const { Client } = require('pg');

async function verify() {
  console.log('--- Verifying POST /api/export endpoint ---');
  
  // Submit job
  const res = await fetch('http://localhost:3000/api/export', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      type: 'QUEUE',
      priority: 5,
      user_id: 'test-verify-api',
    }),
  });

  console.log('API Response status:', res.status);
  const data = await res.json();
  console.log('API Response body:', data);

  if (res.status !== 201) {
    throw new Error(`Expected status 201, got ${res.status}`);
  }
  if (!data.job_id) {
    throw new Error('Expected job_id to be present');
  }

  // Connect to database
  const client = new Client({
    connectionString: 'postgresql://postgres:postgres@localhost:5432/jobs_db',
  });
  await client.connect();

  try {
    const dbRes = await client.query('SELECT * FROM jobs WHERE id = $1', [data.job_id]);
    console.log('Database entry found:', dbRes.rows[0]);

    if (dbRes.rows.length === 0) {
      throw new Error('Job not found in database');
    }

    const job = dbRes.rows[0];
    if (job.type !== 'QUEUE') throw new Error(`Expected type QUEUE, got ${job.type}`);
    if (job.status !== 'PENDING' && job.status !== 'ACTIVE' && job.status !== 'DONE') {
      throw new Error(`Unexpected job status: ${job.status}`);
    }
    if (!job.submitted_at) throw new Error('Expected submitted_at to be populated');

    console.log('✅ API and Database entry verified successfully!');
  } finally {
    await client.end();
  }
}

verify().catch((err) => {
  console.error('❌ Verification failed:', err);
  process.exit(1);
});
