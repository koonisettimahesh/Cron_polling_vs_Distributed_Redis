"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.config = void 0;
exports.getMockSleepDuration = getMockSleepDuration;
exports.sleep = sleep;
const dotenv_1 = __importDefault(require("dotenv"));
// Load environment variables from .env file
dotenv_1.default.config();
exports.config = {
    port: parseInt(process.env.PORT || '3000', 10),
    databaseUrl: process.env.DATABASE_URL || 'postgresql://postgres:postgres@localhost:5432/jobs_db',
    redisUrl: process.env.REDIS_URL || 'redis://localhost:6379',
    cronIntervalMs: parseInt(process.env.CRON_INTERVAL_MS || '10000', 10),
    mockWorkMinMs: parseInt(process.env.MOCK_WORK_MIN_MS || '2000', 10),
    mockWorkMaxMs: parseInt(process.env.MOCK_WORK_MAX_MS || '10000', 10),
    enableAdvisoryLocking: process.env.ENABLE_ADVISORY_LOCKING !== 'false', // defaults to true
};
function getMockSleepDuration() {
    const min = exports.config.mockWorkMinMs;
    const max = exports.config.mockWorkMaxMs;
    if (min >= max)
        return min;
    return Math.floor(Math.random() * (max - min + 1)) + min;
}
function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}
