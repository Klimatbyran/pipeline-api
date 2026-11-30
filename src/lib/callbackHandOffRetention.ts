import type { Job, JobType, Queue } from "bullmq";
import { QUEUE_NAMES } from "./bullmq";
import redis from "../config/redis";
import { isLiveJobStatus, LIVE_JOB_STATUSES } from "./runRetention";

/**
 * Climate-plan (and other) PDF hand-offs set `callbackUrl` and are excluded
 * from RunRetentionService so they never appear as company runs. They still
 * live in Garbo Redis with `removeOnComplete: false`, so without a dedicated
 * trim they accumulate forever (often with large Docling payloads/logs).
 *
 * Keep recent terminal hand-offs briefly for `/api/processes/:id/pdf-parsing`
 * debugging; under memory pressure drop all terminal hand-offs (and live ones
 * on the fail-safe path).
 *
 * Age defaults match the failed-company-run window (24h). Keep in sync with
 * garbo `withCallbackHandOffJobOpts` enqueue caps where possible.
 */
export const DEFAULT_CALLBACK_HAND_OFF_COMPLETED_MAX_AGE_MS =
  24 * 60 * 60 * 1000;
export const DEFAULT_CALLBACK_HAND_OFF_FAILED_MAX_AGE_MS = 24 * 60 * 60 * 1000;

/** Cap removals per status per queue per pass — same budget as infra trim. */
export const CALLBACK_HAND_OFF_TRIM_BATCH_SIZE = 500;

/** Queues that can carry callbackUrl hand-offs today. */
export const CALLBACK_HAND_OFF_QUEUES = [
  QUEUE_NAMES.PARSE_PDF,
  QUEUE_NAMES.DOCLING_PARSE_PDF,
  QUEUE_NAMES.INDEX_MARKDOWN,
] as const;

export type CallbackHandOffTrimOptions = {
  dryRun?: boolean;
  /** 0 = remove every terminal hand-off of this status (memory ≥70%). */
  completedMaxAgeMs?: number;
  /** 0 = remove every terminal hand-off of this status. */
  failedMaxAgeMs?: number;
  /** Also remove active/waiting/delayed/… hand-offs (memory ≥85% fail-safe). */
  includeLive?: boolean;
  /** Unlock locked jobs before remove (fail-safe only). */
  forceRemoveLocked?: boolean;
  nowMs?: number;
  batchSize?: number;
};

export type CallbackHandOffQueueTrimResult = {
  queue: string;
  completedRemoved: number;
  failedRemoved: number;
  liveRemoved: number;
  error?: string;
};

export type CallbackHandOffTrimResult = {
  dryRun: boolean;
  completedMaxAgeMs: number;
  failedMaxAgeMs: number;
  includeLive: boolean;
  queues: CallbackHandOffQueueTrimResult[];
  totalRemoved: number;
};

/** @internal exported for unit tests */
export function jobHasCallbackUrl(
  data: unknown,
): data is { callbackUrl: string } {
  return (
    !!data &&
    typeof data === "object" &&
    typeof (data as { callbackUrl?: unknown }).callbackUrl === "string" &&
    (data as { callbackUrl: string }).callbackUrl.length > 0
  );
}

/** @internal exported for unit tests */
export function jobAnchorMs(job: {
  finishedOn?: number | null;
  timestamp?: number | null;
}): number {
  if (typeof job.finishedOn === "number" && job.finishedOn > 0) {
    return job.finishedOn;
  }
  if (typeof job.timestamp === "number" && job.timestamp > 0) {
    return job.timestamp;
  }
  return 0;
}

/**
 * Whether a finished (or live, when includeLive) callbackUrl job should be
 * removed under the given age policy.
 *
 * @internal exported for unit tests
 */
export function shouldRemoveCallbackHandOffJob(
  job: {
    data?: unknown;
    finishedOn?: number | null;
    timestamp?: number | null;
  },
  status: string,
  options: {
    completedMaxAgeMs: number;
    failedMaxAgeMs: number;
    includeLive: boolean;
    nowMs: number;
  },
): boolean {
  if (!jobHasCallbackUrl(job.data)) return false;

  if (isLiveJobStatus(status)) {
    return options.includeLive;
  }

  if (status !== "completed" && status !== "failed") return false;

  const maxAgeMs =
    status === "completed"
      ? options.completedMaxAgeMs
      : options.failedMaxAgeMs;
  if (maxAgeMs <= 0) return true;

  const anchor = jobAnchorMs(job);
  if (anchor <= 0) return true;
  return options.nowMs - anchor >= maxAgeMs;
}

async function clearJobLocks(queue: Queue, jobId: string): Promise<void> {
  const client = await queue.client;
  const jobKey = queue.toKey(jobId);
  const visited = new Set<string>();
  const stack = [jobKey];

  while (stack.length > 0) {
    const key = stack.pop()!;
    if (visited.has(key)) continue;
    visited.add(key);

    await client.del(`${key}:lock`);
    const deps = await client.smembers(`${key}:dependencies`);
    for (const depKey of deps) {
      if (typeof depKey === "string" && depKey.length > 0) {
        stack.push(depKey);
      }
    }
  }
}

async function removeHandOffJob(
  queue: Queue,
  job: Job,
  forceRemoveLocked: boolean,
): Promise<boolean> {
  try {
    try {
      await job.remove({ removeChildren: true });
      return true;
    } catch (error) {
      if (!forceRemoveLocked || !job.id) throw error;
      await clearJobLocks(queue, job.id);
      await job.remove({ removeChildren: true });
      return true;
    }
  } catch (error) {
    console.warn("[callbackHandOffRetention] failed to remove job", {
      queue: queue.name,
      jobId: job.id,
      error,
    });
    return false;
  }
}

/**
 * One pass over oldest-first jobs for a status: remove matching callbackUrl
 * jobs up to `batchSize`. Cron ticks catch up over subsequent runs (same
 * pattern as infra trimJobSet — avoids infinite loops on locked jobs).
 *
 * @internal exported for unit tests
 */
export async function trimCallbackHandOffStatus(
  queue: Queue,
  status: JobType,
  options: {
    completedMaxAgeMs: number;
    failedMaxAgeMs: number;
    includeLive: boolean;
    forceRemoveLocked: boolean;
    nowMs: number;
    batchSize: number;
    dryRun: boolean;
  },
): Promise<number> {
  const counts = await queue.getJobCounts(status);
  const total = counts[status] ?? 0;
  if (total === 0) return 0;

  // Scan a window larger than batchSize so company jobs interleaved with
  // hand-offs do not starve the trim; still cap work per pass.
  const scanSize = Math.min(total, Math.max(options.batchSize * 2, 100));
  const page = await queue.getJobs([status], 0, scanSize - 1, true);

  let removed = 0;
  for (const job of page) {
    if (removed >= options.batchSize) break;
    if (
      !shouldRemoveCallbackHandOffJob(job, status, {
        completedMaxAgeMs: options.completedMaxAgeMs,
        failedMaxAgeMs: options.failedMaxAgeMs,
        includeLive: options.includeLive,
        nowMs: options.nowMs,
      })
    ) {
      continue;
    }
    if (options.dryRun) {
      removed += 1;
      continue;
    }
    if (await removeHandOffJob(queue, job, options.forceRemoveLocked)) {
      removed += 1;
    }
  }

  return removed;
}

export async function trimCallbackHandOffJobs(
  options: CallbackHandOffTrimOptions = {},
): Promise<CallbackHandOffTrimResult> {
  const dryRun = options.dryRun ?? false;
  const completedMaxAgeMs =
    options.completedMaxAgeMs ?? DEFAULT_CALLBACK_HAND_OFF_COMPLETED_MAX_AGE_MS;
  const failedMaxAgeMs =
    options.failedMaxAgeMs ?? DEFAULT_CALLBACK_HAND_OFF_FAILED_MAX_AGE_MS;
  const includeLive = options.includeLive ?? false;
  const forceRemoveLocked = options.forceRemoveLocked ?? false;
  const nowMs = options.nowMs ?? Date.now();
  const batchSize = options.batchSize ?? CALLBACK_HAND_OFF_TRIM_BATCH_SIZE;

  const queues: CallbackHandOffQueueTrimResult[] = [];
  let totalRemoved = 0;

  for (const queueName of CALLBACK_HAND_OFF_QUEUES) {
    const queue = new Queue(queueName, { connection: redis });
    try {
      await queue.waitUntilReady();
      const trimOpts = {
        completedMaxAgeMs,
        failedMaxAgeMs,
        includeLive,
        forceRemoveLocked,
        nowMs,
        batchSize,
        dryRun,
      };

      const completedRemoved = await trimCallbackHandOffStatus(
        queue,
        "completed",
        trimOpts,
      );
      const failedRemoved = await trimCallbackHandOffStatus(
        queue,
        "failed",
        trimOpts,
      );

      let liveRemoved = 0;
      if (includeLive) {
        for (const status of LIVE_JOB_STATUSES) {
          liveRemoved += await trimCallbackHandOffStatus(
            queue,
            status as JobType,
            trimOpts,
          );
        }
      }

      const queueTotal = completedRemoved + failedRemoved + liveRemoved;
      totalRemoved += queueTotal;
      queues.push({
        queue: queueName,
        completedRemoved,
        failedRemoved,
        liveRemoved,
      });
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      console.error("[callbackHandOffRetention] queue trim failed", {
        queue: queueName,
        error,
      });
      queues.push({
        queue: queueName,
        completedRemoved: 0,
        failedRemoved: 0,
        liveRemoved: 0,
        error: message,
      });
    } finally {
      await queue.close().catch(() => undefined);
    }
  }

  const result: CallbackHandOffTrimResult = {
    dryRun,
    completedMaxAgeMs,
    failedMaxAgeMs,
    includeLive,
    queues,
    totalRemoved,
  };
  console.info("[callbackHandOffRetention] trimCallbackHandOffJobs", result);
  return result;
}
