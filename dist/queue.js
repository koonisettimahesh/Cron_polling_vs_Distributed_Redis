"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.exportQueue = exports.exportQueueName = exports.redisConnection = void 0;
const bullmq_1 = require("bullmq");
const ioredis_1 = __importDefault(require("ioredis"));
const config_1 = require("./config");
// Create a connection pool to Redis
exports.redisConnection = new ioredis_1.default(config_1.config.redisUrl, {
    maxRetriesPerRequest: null,
});
exports.exportQueueName = 'export-queue';
// Configure the BullMQ Queue
exports.exportQueue = new bullmq_1.Queue(exports.exportQueueName, {
    connection: exports.redisConnection,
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
