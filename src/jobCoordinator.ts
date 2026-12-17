import Redis from 'ioredis';

export interface Job {
  totalPages: number;
  status: 'PROCESSING' | 'AGGREGATING';
  pages: Record<string, string>;
}

export class JobCoordinator {
  private readonly redis: Redis;

  constructor(redis: Redis) {
    this.redis = redis;
  }

  private jobKey(jobId: string): string {
    return `job:{${jobId}}`;
  }

  async initJob(jobId: string, totalPages: number): Promise<void> {
    const key = this.jobKey(jobId);
    const job: Job = { totalPages, status: 'PROCESSING', pages: {} };
    await this.redis.multi().set(key, JSON.stringify(job)).del(`${key}:count`).exec();
  }

  async completePage(
    jobId: string,
    pageNum: number,
    extractedText: string,
  ): Promise<{ shouldFinalize: boolean }> {
    const key = this.jobKey(jobId);
    const serialized = await this.redis.get(key);
    if (serialized === null) {
      throw new Error('JOB_NOT_FOUND');
    }

    const job: Job = JSON.parse(serialized);
    job.pages[pageNum] = extractedText;
    const completedCount = await this.redis.incr(`${key}:count`);
    const shouldFinalize = completedCount >= job.totalPages && job.status === 'PROCESSING';
    if (shouldFinalize) {
      job.status = 'AGGREGATING';
    }
    await this.redis.set(key, JSON.stringify(job));
    return { shouldFinalize };
  }

  async getJob(jobId: string): Promise<Job | null> {
    const serialized = await this.redis.get(this.jobKey(jobId));
    return serialized === null ? null : JSON.parse(serialized);
  }

  async cleanup(jobId: string): Promise<void> {
    const key = this.jobKey(jobId);
    await this.redis.del(key, `${key}:count`);
  }
}
