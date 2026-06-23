"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.pool = void 0;
exports.runMigrations = runMigrations;
const pg_1 = require("pg");
const config_1 = require("./config");
exports.pool = new pg_1.Pool({
    connectionString: config_1.config.databaseUrl,
});
async function runMigrations() {
    const client = await exports.pool.connect();
    try {
        console.log('Running database migrations...');
        // Create jobs table
        await client.query(`
      CREATE TABLE IF NOT EXISTS jobs (
        id UUID PRIMARY KEY,
        type VARCHAR(10) NOT NULL CHECK (type IN ('CRON', 'QUEUE')),
        priority INT DEFAULT 10 CHECK (priority >= 1 AND priority <= 10),
        status VARCHAR(20) DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'ACTIVE', 'DONE', 'FAILED')),
        submitted_at BIGINT NOT NULL,
        started_at BIGINT,
        completed_at BIGINT,
        worker_id VARCHAR(255),
        attempts INT DEFAULT 0
      );
    `);
        // Create execution_logs table
        await client.query(`
      CREATE TABLE IF NOT EXISTS execution_logs (
        id SERIAL PRIMARY KEY,
        job_id UUID REFERENCES jobs(id) ON DELETE CASCADE,
        worker_id VARCHAR(255) NOT NULL,
        started_at BIGINT NOT NULL,
        completed_at BIGINT
      );
    `);
        console.log('Database migrations completed successfully.');
    }
    catch (err) {
        console.error('Error running migrations:', err);
        throw err;
    }
    finally {
        client.release();
    }
}
