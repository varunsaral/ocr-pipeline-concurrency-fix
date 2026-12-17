# OCR pipeline concurrency fix

This repository reproduces a Redis race in a parallel multi-page OCR pipeline.
The `main` branch deliberately contains the buggy implementation. The
`fix/atomic-page-finalization` branch replaces it with atomic page updates and
a single finalization transition.

## Requirements

- Node.js 22 or later
- Redis 7

Start Redis if needed:

```sh
docker run --rm --name ocr-redis -p 127.0.0.1:6379:6379 redis:7-alpine
```

In another terminal:

```sh
npm ci
npm run typecheck
npm run build
```

## Behavior

`JobCoordinator` accepts an ioredis connection. `initJob` initializes a job,
`completePage` stores page text and returns `shouldFinalize`, `getJob` returns
the job or `null`, and `cleanup` removes its keys. Page numbers should be
unique integers in the range `1..totalPages`; callers must validate inputs.
Retrying a page replaces its text. A `true` result identifies the worker that
transitioned the job to `AGGREGATING`, not a guarantee of downstream delivery.
