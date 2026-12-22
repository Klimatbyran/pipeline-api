import { Job, type JobType, Queue } from "bullmq";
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
 * Do NOT use BullMQ `removeOnComplete: { age }` on these jobs at enqueue time:
 * that Lua path deletes every job in the queue's completed set older than
 * `age`, including company-report jobs Jobbstatus still needs.
 *
 * Age defaults match the failed-company-run window (24h).
 */
export const DEFAULT_CALLBACK_HAND_OFF_COMPLETED_MAX_AGE_MS =
  24 * 60 * 60 * 1000;
export const DEFAULT_CALLBACK_HAND_OFF_FAILED_MAX_AGE_MS = 24 * 60 * 60 * 1000;

/** Cap removals per status per queue per pass — same budget as infra trim. */
export const CALLBACK_HAND_OFF_TRIM_BATCH_SIZE = 500;

/**
 * Page size for getJobs. Full BullMQ payloads (legacy markdown/thumbnails) can
 * be huge — keep pages small so the cron heap stays under --max-old-space-size.
 */
export const CALLBACK_HAND_OFF_SCAN_PAGE_SIZE = 50;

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
  pageSize?: number;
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

/**
 * Oldest-first scored sets: once a job is newer than the age cutoff, every
 * later job is too. Used to stop paging early on the routine age trim.
 *
 * @internal exported for unit tests
 */
export function isPastAgeCutoff(
  job: {
    finishedOn?: number | null;
    timestamp?: number | null;
  },
  maxAgeMs: number,
  nowMs: number,
): boolean {
  if (maxAgeMs <= 0) return false;
  const anchor = jobAnchorMs(job);
  if (anchor <= 0) return false;
  return nowMs - anchor < maxAgeMs;
}

async function clearJobLocks(queue: Queue, jobId: string): Promise<void> {
  // BullMQ 6: raw Redis client lives on the Redis backend, not Queue
  const client = await queue.getBackend().client;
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

function maxAgeForStatus(
  status: string,
  completedMaxAgeMs: number,
  failedMaxAgeMs: number,
): number {
  if (status === "completed") return completedMaxAgeMs;
  if (status === "failed") return failedMaxAgeMs;
  return 0;
}

/**
 * Page oldest-first through a status set and remove matching callbackUrl jobs
 * up to `batchSize`. For age-based terminal trims, stop once jobs are newer
 * than the cutoff (sorted sets). Live / maxAge-0 paths page until the budget
 * is spent or the set ends — so a prefix of company jobs cannot hide hand-offs.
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
    pageSize: number;
    dryRun: boolean;
  },
): Promise<number> {
  const counts = await queue.getJobCounts(status);
  const total = counts[status] ?? 0;
  if (total === 0) return 0;

  const maxAgeMs = maxAgeForStatus(
    status,
    options.completedMaxAgeMs,
    options.failedMaxAgeMs,
  );
  const canEarlyStop =
    !isLiveJobStatus(status) && maxAgeMs > 0 && !options.includeLive;

  let removed = 0;
  let start = 0;

  while (removed < options.batchSize) {
    const page = await queue.getJobs(
      [status],
      start,
      start + options.pageSize - 1,
      true,
    );
    if (page.length === 0) break;

    let removedInPage = 0;
    let hitYoungJob = false;

    for (const job of page) {
      if (removed >= options.batchSize) break;

      if (canEarlyStop && isPastAgeCutoff(job, maxAgeMs, options.nowMs)) {
        hitYoungJob = true;
        break;
      }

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
        removedInPage += 1;
        continue;
      }
      if (await removeHandOffJob(queue, job, options.forceRemoveLocked)) {
        removed += 1;
        removedInPage += 1;
      }
    }

    if (hitYoungJob) break;

    // Removals shift the scored set — stay at the same start index so the
    // next page is the new oldest remaining. Advance only when the page had
    // no removals (all skipped / dry-run counted without delete).
    if (options.dryRun) {
      // Dry-run does not shift Redis; advance to avoid an infinite loop.
      if (page.length < options.pageSize) break;
      start += options.pageSize;
    } else if (removedInPage === 0) {
      if (page.length < options.pageSize) break;
      start += options.pageSize;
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
  const pageSize = options.pageSize ?? CALLBACK_HAND_OFF_SCAN_PAGE_SIZE;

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
        pageSize,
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
