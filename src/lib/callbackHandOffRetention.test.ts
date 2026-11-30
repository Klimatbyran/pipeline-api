import assert from "node:assert/strict";
import { describe, it, mock } from "node:test";
import type { Job, Queue } from "bullmq";
import {
  CALLBACK_HAND_OFF_QUEUES,
  DEFAULT_CALLBACK_HAND_OFF_COMPLETED_MAX_AGE_MS,
  DEFAULT_CALLBACK_HAND_OFF_FAILED_MAX_AGE_MS,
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
});

describe("trimCallbackHandOffStatus", () => {
  it("removes matching oldest completed hand-offs and skips others", async () => {
    const keep = {
      id: "keep",
      data: { threadId: "company" },
      finishedOn: 1,
      remove: mock.fn(async () => undefined),
    };
    const drop = {
      id: "drop",
      data: { callbackUrl: "https://climate" },
      finishedOn: 1,
      remove: mock.fn(async () => undefined),
    };
    const queue = {
      name: "doclingParsePDF",
      getJobCounts: mock.fn(async () => ({ completed: 2 })),
      getJobs: mock.fn(async () => [keep, drop]),
      client: Promise.resolve({
        del: mock.fn(async () => 1),
        smembers: mock.fn(async () => []),
      }),
      toKey: (id: string) => `bull:doclingParsePDF:${id}`,
    } as unknown as Queue;

    const removed = await trimCallbackHandOffStatus(queue, "completed", {
      completedMaxAgeMs: 0,
      failedMaxAgeMs: 0,
      includeLive: false,
      forceRemoveLocked: false,
      nowMs: Date.now(),
      batchSize: 10,
      dryRun: false,
    });

    assert.equal(removed, 1);
    assert.equal(keep.remove.mock.callCount(), 0);
    assert.equal(drop.remove.mock.callCount(), 1);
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
