import { Queue } from 'bullmq';
import IORedis from 'ioredis';
import { config } from './config';

// Create a connection pool to Redis
export const redisConnection = new IORedis(config.redisUrl, {
  maxRetriesPerRequest: null,
});

export const exportQueueName = 'export-queue';

// Configure the BullMQ Queue
export const exportQueue = new Queue(exportQueueName, {
  connection: redisConnection as any,
  defaultJobOptions: {
    attempts: 4, // 1 initial + 3 retries
    backoff: {
      type: 'exponential',
      delay: 5000, // 5s, 10s, 20s
    },
    removeOnComplete: false,
    removeOnFail: false,
  },
});
