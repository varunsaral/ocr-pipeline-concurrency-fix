import Redis from 'ioredis';

export interface Job {
  totalPages: number;
  status: 'PROCESSING' | 'AGGREGATING';
  pages: Record<string, string>;
}

const completePageScript = `
  local status = redis.call('HGET', KEYS[1], 'status')
  if not status then
    return redis.error_reply('JOB_NOT_FOUND')
  end
  redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
  if status ~= 'PROCESSING' then
    return 0
  end
  local totalPages = tonumber(redis.call('HGET', KEYS[1], 'totalPages'))
  if redis.call('HLEN', KEYS[2]) >= totalPages then
    redis.call('HSET', KEYS[1], 'status', 'AGGREGATING')
    return 1
  end
  return 0
`;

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
    await this.redis.eval(
      `redis.call('DEL', KEYS[2])
       redis.call('HSET', KEYS[1], 'totalPages', ARGV[1], 'status', 'PROCESSING')
       return 1`,
      2,
      `${key}:meta`,
      `${key}:pages`,
      totalPages,
    );
  }

  async completePage(
    jobId: string,
    pageNum: number,
    extractedText: string,
  ): Promise<{ shouldFinalize: boolean }> {
    const key = this.jobKey(jobId);
    const result = await this.redis.eval(
      completePageScript,
      2,
      `${key}:meta`,
      `${key}:pages`,
      pageNum,
      extractedText,
    );
    if (result !== 0 && result !== 1) {
      throw new Error('Unexpected page completion result');
    }
    return { shouldFinalize: result === 1 };
  }

  async getJob(jobId: string): Promise<Job | null> {
    const key = this.jobKey(jobId);
    const [meta, pages] = await Promise.all([
      this.redis.hgetall(`${key}:meta`),
      this.redis.hgetall(`${key}:pages`),
    ]);
    if (Object.keys(meta).length === 0) {
      return null;
    }
    const totalPages = Number(meta.totalPages);
    if (
      !Number.isInteger(totalPages) ||
      meta.totalPages === undefined ||
      (meta.status !== 'PROCESSING' && meta.status !== 'AGGREGATING')
    ) {
      throw new Error('Invalid job metadata');
    }
    return { totalPages, status: meta.status, pages };
  }

  async cleanup(jobId: string): Promise<void> {
    const key = this.jobKey(jobId);
    await this.redis.del(`${key}:meta`, `${key}:pages`);
  }
}
