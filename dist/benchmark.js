"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
const fs_1 = __importDefault(require("fs"));
const path_1 = __importDefault(require("path"));
const db_1 = require("./db");
const config_1 = require("./config");
const API_URL = process.env.API_URL || 'http://localhost:3000';
async function submitJob(type) {
    const response = await fetch(`${API_URL}/api/export`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            type,
            priority: 10,
            user_id: 'test-force-success', // ensure workers don't fail these jobs
        }),
    });
    if (!response.ok) {
        const errText = await response.text();
        throw new Error(`Failed to submit job: ${response.statusText}. Details: ${errText}`);
    }
    const data = (await response.json());
    return data.job_id;
}
async function monitorAndFetchMetrics(jobIds) {
    console.log(`Waiting for ${jobIds.length} jobs to complete...`);
    while (true) {
        const res = await db_1.pool.query(`SELECT id, status, submitted_at, started_at, completed_at 
       FROM jobs 
       WHERE id = ANY($1)`, [jobIds]);
        const rows = res.rows;
        const completedCount = rows.filter((r) => r.status === 'DONE' || r.status === 'FAILED').length;
        console.log(`Progress: ${completedCount}/${jobIds.length} completed.`);
        if (completedCount === jobIds.length) {
            return rows.map((r) => ({
                id: r.id,
                submitted_at: parseInt(r.submitted_at, 10),
                started_at: parseInt(r.started_at, 10),
                completed_at: parseInt(r.completed_at, 10),
            }));
        }
        await (0, config_1.sleep)(1000);
    }
}
function calculateStats(metrics) {
    const latencies = metrics.map((m) => m.started_at - m.submitted_at);
    latencies.sort((a, b) => a - b);
    const sumLatency = latencies.reduce((sum, val) => sum + val, 0);
    const avg_latency_ms = sumLatency / latencies.length;
    // 95th Percentile
    const p95Index = Math.min(Math.floor(latencies.length * 0.95), latencies.length - 1);
    const p95_latency_ms = latencies[p95Index];
    // Throughput: total jobs divided by total time span in minutes
    const minSubmitted = Math.min(...metrics.map((m) => m.submitted_at));
    const maxCompleted = Math.max(...metrics.map((m) => m.completed_at));
    const timeSpanMinutes = (maxCompleted - minSubmitted) / 60000;
    const total_throughput_jobs_per_min = timeSpanMinutes > 0 ? metrics.length / timeSpanMinutes : metrics.length;
    return {
        avg_latency_ms: parseFloat(avg_latency_ms.toFixed(2)),
        p95_latency_ms: parseFloat(p95_latency_ms.toFixed(2)),
        total_throughput_jobs_per_min: parseFloat(total_throughput_jobs_per_min.toFixed(2)),
    };
}
async function runBenchmark() {
    console.log('=== Starting Performance Benchmarking ===');
    console.log(`Connecting to API at ${API_URL}`);
    try {
        // ----------------------------------------------------
        // Step 1: CRON Pathway
        // ----------------------------------------------------
        console.log('\n--- Evaluating CRON Polling Pathway ---');
        const cronJobIds = [];
        console.log('Submitting 100 jobs to CRON...');
        for (let i = 0; i < 100; i++) {
            const jobId = await submitJob('CRON');
            cronJobIds.push(jobId);
        }
        console.log('All 100 CRON jobs submitted.');
        const cronMetrics = await monitorAndFetchMetrics(cronJobIds);
        const cronStats = calculateStats(cronMetrics);
        console.log('CRON Stats:', cronStats);
        // ----------------------------------------------------
        // Step 2: QUEUE Pathway
        // ----------------------------------------------------
        console.log('\n--- Evaluating Redis QUEUE Pathway ---');
        const queueJobIds = [];
        console.log('Submitting 100 jobs to QUEUE...');
        for (let i = 0; i < 100; i++) {
            const jobId = await submitJob('QUEUE');
            queueJobIds.push(jobId);
        }
        console.log('All 100 QUEUE jobs submitted.');
        const queueMetrics = await monitorAndFetchMetrics(queueJobIds);
        const queueStats = calculateStats(queueMetrics);
        console.log('QUEUE Stats:', queueStats);
        // ----------------------------------------------------
        // Step 3: Write Results
        // ----------------------------------------------------
        const results = {
            cron_stats: cronStats,
            queue_stats: queueStats,
        };
        const outputDir = path_1.default.join(__dirname, '../output');
        if (!fs_1.default.existsSync(outputDir)) {
            fs_1.default.mkdirSync(outputDir, { recursive: true });
        }
        const outputPath = path_1.default.join(outputDir, 'benchmarking.json');
        fs_1.default.writeFileSync(outputPath, JSON.stringify(results, null, 2), 'utf-8');
        console.log(`\n=== Benchmarking completed successfully! ===`);
        console.log(`Results saved to: ${outputPath}`);
        // Explicit exit to close active postgres pools
        process.exit(0);
    }
    catch (err) {
        console.error('Error during benchmarking execution:', err);
        process.exit(1);
    }
}
// Execute benchmark
runBenchmark();
