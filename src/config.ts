import dotenv from 'dotenv';
import path from 'path';

// Load environment variables from .env file
dotenv.config();

export const config = {
  port: parseInt(process.env.PORT || '3000', 10),
  databaseUrl: process.env.DATABASE_URL || 'postgresql://postgres:postgres@localhost:5432/jobs_db',
  redisUrl: process.env.REDIS_URL || 'redis://localhost:6379',
  cronIntervalMs: parseInt(process.env.CRON_INTERVAL_MS || '10000', 10),
  mockWorkMinMs: parseInt(process.env.MOCK_WORK_MIN_MS || '2000', 10),
  mockWorkMaxMs: parseInt(process.env.MOCK_WORK_MAX_MS || '10000', 10),
  enableAdvisoryLocking: process.env.ENABLE_ADVISORY_LOCKING !== 'false', // defaults to true
};

export function getMockSleepDuration(): number {
  const min = config.mockWorkMinMs;
  const max = config.mockWorkMaxMs;
  if (min >= max) return min;
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
