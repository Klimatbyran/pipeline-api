# Garbo Pipeline API

This repository contains an API to interact with the Garbo pipeline for processing company reports. The current scope of the API is to provide endpoints for the validation to query jobs and processes and allow interaction between the Garbo pipeline and the user through validation requests.

The latest run of each Company is shown in the company list.

## Terminology
- **Queue**: A BullMQ queue that holds jobs to be processed. The pipeline consists of many independent queues.
- **Job**: An item in a BullMQ queue. A job contains data (payload) and metadata for processing.
- **Worker**: A BullMQ processor attached to a queue. Each queue has a defined worker that processes jobs from the queue.
- **Pipeline**: A acyclic graph of queues defined by us. The pipeline is defined in the `src/config/pipeline.ts` file.
- **Process**: A whole run of a report through the pipeline. A process is definded by us through a the property `id` in the job data. A process consists of	many jobs.

## API Definition

After running the API, the API definition can be found at [http://localhost:3001/api](http://localhost:3001/api).

## Getting Started

### Deployment in the Garbo Environment 

![Deployment Diagram](./docs/deployment.png)

Stage follows the latest `*-rc.*` image tag via Flux ImagePolicy (semver). Each successful main CI run must publish a **new** tag for stage to roll; reusing an already-deployed tag does not redeploy.

### Prerequisites

- Node.js (23+)
- npm or yarn
- Running [Garbo Pipeline](https://github.com/Klimatbyran/garbo) (only `npm run dev-workers` necessary)

### Environment Variables

The following environment variables are available:

**Required:**
- `REDIS_HOST`: Redis host (default: `localhost`)
- `REDIS_PORT`: Redis port (default: `6379`)
- `NODE_ENV`: Environment (`development`, `staging`, or `production`, default: `production`)
- `PORT`: API port (default: `3001`)

**Optional:**
- `JWT_SECRET`: Secret key for JWT token validation. Must match the secret used by the main auth API (`api.klimatkollen.se`). **Required for all methods on protected routes** when `NODE_ENV` is not `development`. Staging/production must not run with `NODE_ENV=development`.
- `REDIS_PASSWORD`: Redis password (optional)
- `API_BASE_URL`: Base URL for the API (default: `http://localhost:3001`)

**Optional (PDF upload to object storage):**
- `S3_BUCKET`: Bucket name used for `POST /api/queues/parsePdf/upload` (required only if you use that endpoint)
- `S3_ENDPOINT`: S3-compatible endpoint URL (optional; set when using a non-AWS provider/custom endpoint)
- `S3_REGION`: AWS SDK client region (optional; defaults to `eu-north-1`)
- `S3_ACCESS_KEY_ID` / `S3_SECRET_ACCESS_KEY` / `S3_SESSION_TOKEN`: Optional credentials if not using workload identity/role-based auth
- `S3_PUBLIC_BASE_URL`: Optional stable public base URL for uploaded PDFs. If set, `parsePdf/upload` will construct public URLs as `${S3_PUBLIC_BASE_URL}/${key}`. Example: `https://storage.googleapis.com/<bucket>`

Create a `.env` file in the root directory with these variables.

### PDF Upload (parsePdf)

If you need to upload PDF files directly (instead of passing URLs), use:

- `POST /api/queues/parsePdf/upload` (`multipart/form-data`)

This endpoint uploads PDFs to object storage and enqueues `parsePdf` jobs using a stable public URL. PDFs are stored using **content-hash keys** to avoid duplicates:

- Key format: `uploads/{env}/{sha256}.pdf` where `{env}` is derived from `NODE_ENV`:
  - `production` → `prod`
  - `staging` → `stage`
  - otherwise → `dev`
- Uploading the exact same PDF bytes twice reuses the same object key and returns the existing URL.

It requires `S3_BUCKET` and either:
- `S3_PUBLIC_BASE_URL`, or
- `S3_ENDPOINT` (publicly routable; URL constructed as `${S3_ENDPOINT}/${S3_BUCKET}/${key}`).

### PDF Caching for URL-based jobs (optional)

When adding jobs via `POST /api/queues/parsePdf`, you can set `cachePdf=true` to:

- Fetch each provided URL server-side (overall timeout, capped redirects, `%PDF` header check, and basic blocking of private/reserved destinations—see `src/lib/outbound-pdf-url.ts`)
- Store the PDF to object storage at `uploads/{env}/{sha256}.pdf`
- Enqueue the job using the stored URL (so workers read from storage)
- Preserve the original URL in job data as `sourceUrl` (for UI/history)

The response includes `cached[]` when caching ran. If some URLs fail, you may get `errors[]` alongside successful `jobs` (HTTP 400 if every URL fails). Details: `docs/pdf-caching.md`.

### Installation

1. Clone the repository
```bash
git clone <repository-url>
cd <repository-directory>
```

2. Install dependencies
```bash
npm install
# or
yarn install
```

3. Start the development server
```bash
npm run dev
# or
yarn dev
```

4. Open your browser and navigate to `http://localhost:3001/api`

## Redis run retention

BullMQ jobs live in the shared Garbo Redis (`maxmemory` + `noeviction` in prod). Retention is run-level (whole `threadId`), not per-queue:

| Mechanism | When | What it keeps / removes |
| --- | --- | --- |
| Cron `pipeline-api-prune-runs` | Every 10 minutes at **:05,:15,:25,:35,:45,:55** (staggered vs memory-guard `*/3`) | **Outcome policy:** keep the **5 newest successful/skipped** runs globally; prune **failed** runs older than **24 hours**. Live/active runs are never removed. Loads retention refs via a sequential paged scan (`getRetentionJobRefs`) so the CronJob does not OOM holding every queue’s full BullMQ payloads at once. Also trims infra queues (`pipelineAutoRun` → 20 completed / 50 failed; `chromaSweep` → 24 / 50) and **callbackUrl hand-offs** (`parsePdf` / `doclingParsePDF` / `indexMarkdown` jobs with `callbackUrl`, e.g. climate-plans PDF parses — kept **24h** then removed via a `callbackUrl`-filtered scan; **not** BullMQ `removeOnComplete:{age}`, which would also delete company jobs in those queues) unless `--company` is set (those trims are global). |
| Memory guard cron `pipeline-api-redis-memory-guard` | Every 3 minutes (`:00,:03,:06,…`) | Reads Redis `INFO memory`. Trims infra queues **and** callbackUrl hand-offs **before** any run prune (run prune never sees them). Below threshold: age-trim hand-offs older than 24h. **≥70%**: prune with `keepCount=0` — remove **every non-live** company run **and** every terminal callbackUrl hand-off; Discord fires **after** company-run prune with run/job counts (`REDIS_MEMORY_ALERT_WEBHOOK_URL` on Secret `env`). **≥85%**: fail-safe force-clear — remove **every** company run including live/active/waiting **and** live callbackUrl hand-offs (unlocks active jobs); Discord fires after with counts. No soft alert-only band below prune. Infra + hand-off trim also run below the prune threshold / when INFO parsing is skipped. |
| Staff clear `POST /api/runs/clear` (JWT) | Goffer Jobbstatus / manual | Clear selected `threadIds` or `{ "clearAllTerminal": true }` (same as keepCount 0). Active/waiting runs are never removed. Does **not** clear callbackUrl hand-offs (use memory-guard / prune cron, or wait for age trim). |

Local: `npm run redis-memory-guard` (add `--dry-run` to only report). Manual: `npm run prune-runs-by-company` (outcome policy defaults), or `--keep=0` for legacy wipe-all-terminal, or `--keep-successful=5 --failed-max-age-hours=24`.

### Clearing finished runs (staff / Goffer)

`POST /api/runs/clear` (JWT) removes finished BullMQ runs from Redis. Provide **either** selected thread ids **or** clear-all (not both; if both are sent, `clearAllTerminal` wins):

```json
{ "threadIds": ["abc", "def"] }
```

```json
{ "clearAllTerminal": true }
```

Active/waiting jobs are never removed. Use Goffer Jobbstatus for the UI, or call the endpoint directly.

## Development

### Project Structure

- `/src`: Source code
  - `/config`: Configuration files
  - `/lib`: General functions and utilities
  - `/middleware`: Middleware functions (JWT authentication)
  - `/routes`: API endpoint definitions
  - `/schemas`: Zod schemas for validation
  - `/services`: Business logic and data processing
- `app.ts`: Fastify application setup
- `index.ts`: Entry point

## Authentication

The API uses JWT (JSON Web Token) authentication on **all HTTP methods** for protected route prefixes. That blocks anonymous reads of queue/process state as well as unauthorized pipeline triggers.

When `NODE_ENV=development`, the global JWT gate is skipped for local DX. Deployed staging/production must not use `NODE_ENV=development`.

### Protected Operations

All methods under these prefixes require `Authorization: Bearer <jwt>` (except in development):

- `/api/queues/*` — list/add/rerun jobs, uploads, etc.
- `/api/processes/*` — process/company status reads
- `/api/pipeline/*` — pipeline status reads
- `/api/runs/*` — e.g. `POST /api/runs/clear`
- `/api/cache-pdf` — PDF cache writes

`/api/internal/*` does **not** use JWT; those routes use `x-internal-service-token` on the route `preHandler` (e.g. prune-runs cron).

### Always Public Endpoints

The following endpoints never require authentication:

- `/api/health` — Health check
- `/api/export/openapi.json` — OpenAPI specification export
- `/api` — API documentation (Scalar UI)

### Using the API

Protected operations require a JWT token in the `Authorization` header:

```
Authorization: Bearer <your-jwt-token>
```

If a token is missing, invalid, or expired, the API will return a `401 Unauthorized` response.
