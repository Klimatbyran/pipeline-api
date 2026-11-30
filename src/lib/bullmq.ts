import { JobType, Queue } from "bullmq";
import redis from "../config/redis";

export type STATUS =
  | "active"
  | "waiting"
  | "waiting-children"
  | "prioritized"
  | "completed"
  | "failed"
  | "delayed"
  | "paused";
export const JOB_STATUS = [
  "active",
  "waiting",
  "waiting-children",
  "prioritized",
  "completed",
  "failed",
  "delayed",
  "paused",
];

export const QUEUE_NAMES = {
  NLM_PARSE_PDF: "nlmParsePDF",
  DOCLING_PARSE_PDF: "doclingParsePDF",
  PARSE_PDF: "parsePdf",
  NLM_EXTRACT_TABLES: "nlmExtractTables",
  INDEX_MARKDOWN: "indexMarkdown",
  CHECK_EMISSIONS_PRESENCE: "checkEmissionsPresence",
  PRECHECK: "precheck",
  GUESS_WIKIDATA: "guessWikidata",
  // Legacy combined scope queue (kept for backwards compatibility)
  FOLLOW_UP_SCOPE_12: "followUpScope12",
  // New split scope queues
  FOLLOW_UP_SCOPE_1: "followUpScope1",
  FOLLOW_UP_SCOPE_2: "followUpScope2",
  FOLLOW_UP_SCOPE_3: "followUpScope3",
  FOLLOW_UP_BIOGENIC: "followUpBiogenic",
  FOLLOW_UP_ECONOMY: "followUpEconomy",
  FOLLOW_UP_GOALS: "followUpGoals",
  FOLLOW_UP_INITIATIVES: "followUpInitiatives",
  FOLLOW_UP_FISCAL_YEAR: "followUpFiscalYear",
  FOLLOW_UP_COMPANY_TAGS: "followUpCompanyTags",
  FOLLOW_UP_REPORT_TYPE: "followUpReportType",
  FOLLOW_UP_REPORTING_QUALITY: "followUpReportingQuality",
  FOLLOW_UP_REPORTING_CHANGES: "followUpReportingChanges",
  FOLLOW_UP_BASE_YEAR: "followUpBaseYear",
  FOLLOW_UP_INDUSTRY_GICS: "followUpIndustryGics",
  EXTRACT_DESCRIPTIONS: "extractDescriptions",
  EXTRACT_EMISSIONS: "extractEmissions",
  CHECK_DB: "checkDB",
  DIFF_BASE_YEAR: "diffBaseYear",
  DIFF_GOALS: "diffGoals",
  DIFF_INDUSTRY: "diffIndustry",
  DIFF_INITIATIVES: "diffInitiatives",
  DIFF_REPORTING_PERIODS: "diffReportingPeriods",
  DIFF_TAGS: "diffTags",
  DIFF_REPORT_TYPE: "diffReportType",
  DIFF_REPORTING_QUALITY: "diffReportingQuality",
  DIFF_REPORTING_CHANGES: "diffReportingChanges",
  DIFF_DESCRIPTIONS: "diffDescriptions",
  EXTRACT_LEI: "extractLEI",
  DIFF_LEI: "diffLEI",
  EXTRACT_GLEIF_IDS: "extractGleifIds",
  DIFF_GLEIF_IDS: "diffGleifIds",
  SAVE_TO_API: "saveToAPI",
  SEND_COMPANY_LINK: "sendCompanyLink",
  WIKIPEDIA_UPLOAD: "wikipediaUpload",
};

/** Failed jobs on these queues must not mark the overall run as failed. */
export const NON_BLOCKING_FAILURE_QUEUES = new Set<string>([
  QUEUE_NAMES.EXTRACT_LEI,
  QUEUE_NAMES.EXTRACT_GLEIF_IDS,
]);

export const DEFAULT_PIPELINE_JOB_OPTIONS = {
  // Eviction is run-level (RunRetentionService / prune-runs), not per-queue.
  removeOnComplete: false,
  removeOnFail: {
    age: 1_209_600, // 2 weeks in seconds
  },
};

/**
 * Jobs with `callbackUrl` (climate-plans PDF hand-off, etc.) are excluded from
 * run-level prune. Cap them here at enqueue time; cron trim is the safety net
 * for older jobs that still have removeOnComplete:false.
 * Ages in seconds (BullMQ KeepJobs). Keep in sync with
 * DEFAULT_CALLBACK_HAND_OFF_*_MAX_AGE_MS in callbackHandOffRetention.ts.
 */
export const CALLBACK_HAND_OFF_JOB_OPTIONS = {
  removeOnComplete: {
    age: 24 * 60 * 60,
  },
  removeOnFail: {
    age: 24 * 60 * 60,
  },
};

async function startQueues() {
  const queues = Object.values(QUEUE_NAMES).map(
    (name) =>
      new Queue(name, {
        connection: redis,
        defaultJobOptions: DEFAULT_PIPELINE_JOB_OPTIONS,
      }),
  );
  await Promise.all(queues.map((queue) => queue.waitUntilReady()));
  return queues;
}

export default startQueues;
