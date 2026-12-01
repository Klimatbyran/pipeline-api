import assert from "node:assert/strict";
import { describe, it, mock } from "node:test";
import type { Job, Queue } from "bullmq";
import {
  CALLBACK_HAND_OFF_QUEUES,
  CALLBACK_HAND_OFF_SCAN_PAGE_SIZE,
  DEFAULT_CALLBACK_HAND_OFF_COMPLETED_MAX_AGE_MS,
  DEFAULT_CALLBACK_HAND_OFF_FAILED_MAX_AGE_MS,
  isPastAgeCutoff,
  jobAnchorMs,
  jobHasCallbackUrl,
  shouldRemoveCallbackHandOffJob,
  trimCallbackHandOffStatus,
} from "./callbackHandOffRetention.js";
import { QUEUE_NAMES } from "./bullmq.js";

describe("callbackHandOffRetention helpers", () => {
  it("targets parse/docling/index queues that carry callbackUrl hand-offs", () => {
    assert.deepEqual([...CALLBACK_HAND_OFF_QUEUES], [
      QUEUE_NAMES.PARSE_PDF,
      QUEUE_NAMES.DOCLING_PARSE_PDF,
      QUEUE_NAMES.INDEX_MARKDOWN,
    ]);
  });

  it("keeps scan pages small to limit heap from fat Docling payloads", () => {
    assert.equal(CALLBACK_HAND_OFF_SCAN_PAGE_SIZE, 50);
  });

  it("jobHasCallbackUrl requires a non-empty string", () => {
    assert.equal(jobHasCallbackUrl({ callbackUrl: "https://x" }), true);
    assert.equal(jobHasCallbackUrl({ callbackUrl: "" }), false);
    assert.equal(jobHasCallbackUrl({}), false);
    assert.equal(jobHasCallbackUrl(null), false);
  });

  it("jobAnchorMs prefers finishedOn then timestamp", () => {
    assert.equal(jobAnchorMs({ finishedOn: 50, timestamp: 10 }), 50);
    assert.equal(jobAnchorMs({ finishedOn: 0, timestamp: 10 }), 10);
    assert.equal(jobAnchorMs({}), 0);
  });

  it("keeps recent completed hand-offs under the default age window", () => {
    const nowMs = 1_000_000;
    assert.equal(
      shouldRemoveCallbackHandOffJob(
        {
          data: { callbackUrl: "https://climate" },
          finishedOn: nowMs - 60_000,
        },
        "completed",
        {
          completedMaxAgeMs: DEFAULT_CALLBACK_HAND_OFF_COMPLETED_MAX_AGE_MS,
          failedMaxAgeMs: DEFAULT_CALLBACK_HAND_OFF_FAILED_MAX_AGE_MS,
          includeLive: false,
          nowMs,
        },
      ),
      false,
    );
  });

  it("removes completed hand-offs older than the age window", () => {
    const nowMs = 1_000_000;
    assert.equal(
      shouldRemoveCallbackHandOffJob(
        {
          data: { callbackUrl: "https://climate" },
          finishedOn:
            nowMs - DEFAULT_CALLBACK_HAND_OFF_COMPLETED_MAX_AGE_MS - 1,
        },
        "completed",
        {
          completedMaxAgeMs: DEFAULT_CALLBACK_HAND_OFF_COMPLETED_MAX_AGE_MS,
          failedMaxAgeMs: DEFAULT_CALLBACK_HAND_OFF_FAILED_MAX_AGE_MS,
          includeLive: false,
          nowMs,
        },
      ),
      true,
    );
  });

  it("maxAge 0 removes every terminal hand-off", () => {
    assert.equal(
      shouldRemoveCallbackHandOffJob(
        {
          data: { callbackUrl: "https://climate" },
          finishedOn: Date.now(),
        },
        "failed",
        {
          completedMaxAgeMs: 0,
          failedMaxAgeMs: 0,
          includeLive: false,
          nowMs: Date.now(),
        },
      ),
      true,
    );
  });

  it("never removes company jobs without callbackUrl", () => {
    assert.equal(
      shouldRemoveCallbackHandOffJob(
        { data: { threadId: "t1" }, finishedOn: 1 },
        "completed",
        {
          completedMaxAgeMs: 0,
          failedMaxAgeMs: 0,
          includeLive: true,
          nowMs: Date.now(),
        },
      ),
      false,
    );
  });

  it("live hand-offs only when includeLive", () => {
    const job = {
      data: { callbackUrl: "https://climate" },
      timestamp: 1,
    };
    assert.equal(
      shouldRemoveCallbackHandOffJob(job, "active", {
        completedMaxAgeMs: 0,
        failedMaxAgeMs: 0,
        includeLive: false,
        nowMs: Date.now(),
      }),
      false,
    );
    assert.equal(
      shouldRemoveCallbackHandOffJob(job, "waiting", {
        completedMaxAgeMs: 0,
        failedMaxAgeMs: 0,
        includeLive: true,
        nowMs: Date.now(),
      }),
      true,
    );
  });

  it("isPastAgeCutoff is true only for jobs younger than the window", () => {
    const nowMs = 1_000_000;
    const maxAgeMs = 1000;
    assert.equal(
      isPastAgeCutoff({ finishedOn: nowMs - 500 }, maxAgeMs, nowMs),
      true,
    );
    assert.equal(
      isPastAgeCutoff({ finishedOn: nowMs - 2000 }, maxAgeMs, nowMs),
      false,
    );
    assert.equal(isPastAgeCutoff({ finishedOn: 1 }, 0, nowMs), false);
  });
});

describe("trimCallbackHandOffStatus", () => {
  /** Simulate Redis shifting after remove — stay-at-start pagination relies on it. */
  function shiftingQueue(initial: Array<Record<string, unknown>>, name: string) {
    const jobs = [...initial];
    for (const job of jobs) {
      job.remove = mock.fn(async () => {
        const idx = jobs.findIndex((j) => j.id === job.id);
        if (idx >= 0) jobs.splice(idx, 1);
      });
    }
    return {
      name,
      getJobCounts: mock.fn(async () => ({ completed: jobs.length })),
      getJobs: mock.fn(async (_statuses: string[], start: number, end: number) =>
        jobs.slice(start, end + 1),
      ),
      client: Promise.resolve({
        del: mock.fn(async () => 1),
        smembers: mock.fn(async () => []),
      }),
      toKey: (id: string) => `bull:${name}:${id}`,
    } as unknown as Queue;
  }

  it("removes matching oldest completed hand-offs and skips others", async () => {
    const keep = {
      id: "keep",
      data: { threadId: "company" },
      finishedOn: 1,
    };
    const drop = {
      id: "drop",
      data: { callbackUrl: "https://climate" },
      finishedOn: 1,
    };
    const queue = shiftingQueue([keep, drop], "doclingParsePDF");

    const removed = await trimCallbackHandOffStatus(queue, "completed", {
      completedMaxAgeMs: 0,
      failedMaxAgeMs: 0,
      includeLive: false,
      forceRemoveLocked: false,
      nowMs: Date.now(),
      batchSize: 10,
      pageSize: 50,
      dryRun: false,
    });

    assert.equal(removed, 1);
    assert.equal(
      (keep.remove as { mock: { callCount: () => number } }).mock.callCount(),
      0,
    );
    assert.equal(
      (drop.remove as { mock: { callCount: () => number } }).mock.callCount(),
      1,
    );
  });

  it("pages past a non-matching company prefix larger than one page", async () => {
    const nowMs = 10_000;
    const companyPage = Array.from({ length: 50 }, (_, i) => ({
      id: `company-${i}`,
      data: { threadId: "t" },
      finishedOn: 100,
    }));
    const handOff = {
      id: "hand-off",
      data: { callbackUrl: "https://climate" },
      finishedOn: 100,
    };
    const queue = shiftingQueue([...companyPage, handOff], "parsePdf");
    const getJobs = queue.getJobs as unknown as {
      mock: { callCount: () => number };
    };

    const removed = await trimCallbackHandOffStatus(queue, "completed", {
      completedMaxAgeMs: 0,
      failedMaxAgeMs: 0,
      includeLive: false,
      forceRemoveLocked: false,
      nowMs,
      batchSize: 10,
      pageSize: 50,
      dryRun: false,
    });

    assert.equal(removed, 1);
    assert.equal(
      (handOff.remove as { mock: { callCount: () => number } }).mock.callCount(),
      1,
    );
    assert.ok(getJobs.mock.callCount() >= 2);
  });

  it("stops age trim once jobs are newer than the cutoff", async () => {
    const nowMs = 10_000;
    const youngCompany = {
      id: "young",
      data: { threadId: "t" },
      finishedOn: nowMs - 100,
      remove: mock.fn(async () => undefined),
    };
    const laterHandOff = {
      id: "later-hand-off",
      data: { callbackUrl: "https://climate" },
      finishedOn: nowMs - 50,
      remove: mock.fn(async () => undefined),
    };
    const getJobs = mock.fn(async () => [youngCompany, laterHandOff]);
    const queue = {
      name: "parsePdf",
      getJobCounts: mock.fn(async () => ({ completed: 2 })),
      getJobs,
    } as unknown as Queue;

    const removed = await trimCallbackHandOffStatus(queue, "completed", {
      completedMaxAgeMs: 1000,
      failedMaxAgeMs: 1000,
      includeLive: false,
      forceRemoveLocked: false,
      nowMs,
      batchSize: 10,
      pageSize: 50,
      dryRun: false,
    });

    assert.equal(removed, 0);
    assert.equal(laterHandOff.remove.mock.callCount(), 0);
    assert.equal(getJobs.mock.callCount(), 1);
  });

  it("dry-run counts without calling remove", async () => {
    const drop = {
      id: "drop",
      data: { callbackUrl: "https://climate" },
      finishedOn: 1,
      remove: mock.fn(async () => undefined),
    } as unknown as Job;
    const queue = {
      name: "parsePdf",
      getJobCounts: mock.fn(async () => ({ completed: 1 })),
      getJobs: mock.fn(async () => [drop]),
    } as unknown as Queue;

    const removed = await trimCallbackHandOffStatus(queue, "completed", {
      completedMaxAgeMs: 0,
      failedMaxAgeMs: 0,
      includeLive: false,
      forceRemoveLocked: false,
      nowMs: Date.now(),
      batchSize: 10,
      pageSize: 50,
      dryRun: true,
    });

    assert.equal(removed, 1);
    assert.equal(
      (drop as unknown as { remove: { mock: { callCount: () => number } } })
        .remove.mock.callCount(),
      0,
    );
  });
});
