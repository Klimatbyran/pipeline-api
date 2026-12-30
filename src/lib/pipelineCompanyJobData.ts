import type { AddJobBody } from '../schemas/types'

export type PipelineCompanyContext = {
  companyId?: string
  companyName?: string
  wikidataId?: string
}

/** Per-URL company identity passed from Validate into parsePdf job data. */
export function companyJobDataForUrl(
  url: string,
  body: Pick<AddJobBody, 'urlContexts' | 'pipelineCompany'>
): Record<string, unknown> {
  const perUrl = body.urlContexts?.find((ctx) => ctx.url === url)
  // A URL context that only carries a registry report id says nothing about
  // the company: keep the shared pipelineCompany for those fields.
  const perUrlHasCompany = Boolean(
    perUrl?.companyId?.trim() ||
      perUrl?.companyName?.trim() ||
      perUrl?.wikidataId?.trim()
  )
  const ctx = perUrlHasCompany ? perUrl : body.pipelineCompany
  if (!ctx && !perUrl) return {}

  const data: Record<string, unknown> = {}
  // Per report, so only from the URL's own context, never the shared one.
  if (perUrl?.registryReportId?.trim()) {
    data.registryReportId = perUrl.registryReportId.trim()
  }
  if (ctx?.companyId?.trim()) {
    data.companyId = ctx.companyId.trim()
  }
  if (ctx?.companyName?.trim()) {
    data.companyName = ctx.companyName.trim()
  }
  if (ctx?.wikidataId?.trim()) {
    data.wikidata = { node: ctx.wikidataId.trim() }
  }
  return data
}

export function mergeJobDataWithCompanyContext(
  base: Record<string, unknown>,
  url: string,
  body: Pick<AddJobBody, 'urlContexts' | 'pipelineCompany'>
): Record<string, unknown> {
  return { ...base, ...companyJobDataForUrl(url, body) }
}
