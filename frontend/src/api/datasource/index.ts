import { get, post, put, del } from '../../utils/request'

// --- Types ---

export interface DataSource {
  id: string
  tenant_id: number
  knowledge_base_id: string
  name: string
  type: string
  config: any
  sync_schedule: string
  sync_mode: 'incremental' | 'full'
  status: 'active' | 'paused' | 'error'
  conflict_strategy: 'overwrite' | 'skip'
  sync_deletions: boolean
  last_sync_at: string | null
  last_sync_result: any
  error_message: string
  // Single-field "credentials" map from the main response — DataSource
  // credentials are a per-connector atomic set.
  credentials?: { credentials: { configured: boolean } }
  created_at: string
  updated_at: string
  latest_sync_log?: SyncLog
}

/**
 * One user-facing failure sample. The backend sends a stable i18n `code`
 * (+ interpolation `params`) so the UI localises it to the viewer's language;
 * `message` is a fallback when no i18n key exists (old logs decode into it).
 */
export interface SyncItemError {
  title?: string
  code?: string
  params?: Record<string, string>
  message?: string
}

export interface SyncDeletedItem {
  external_id?: string
  source_resource_id?: string
  title?: string
}

export interface SyncResultDetail {
  total?: number
  created?: number
  updated?: number
  deleted?: number
  skipped?: number
  failed?: number
  /** Per-item failure samples (capped); localised in the sync-log drawer. */
  errors?: SyncItemError[]
  /** Per-item source-deletion samples (capped); shown in the sync-log drawer. */
  deleted_items?: SyncDeletedItem[]
}

export interface SyncLog {
  id: string
  data_source_id: string
  status: 'running' | 'success' | 'partial' | 'failed' | 'canceled'
  started_at: string
  finished_at: string | null
  items_total: number
  items_created: number
  items_updated: number
  items_deleted: number
  items_skipped: number
  items_failed: number
  error_message: string
  result?: SyncResultDetail
}

export interface ConnectorMeta {
  type: string
  name: string
  description: string
  icon: string
  priority: number
  auth_type: string
  capabilities: string[]
}

export interface Resource {
  external_id: string
  name: string
  type: string
  description: string
  url: string
  parent_id?: string
  has_children?: boolean
  /** Connector-specific hints, e.g. Confluence Cloud's top-level-container limitation. */
  metadata?: Record<string, any>
}

// --- API calls ---

export function getConnectorTypes() {
  return get('/api/v1/datasource/types')
}

export function listDataSources(kbId: string) {
  return get(`/api/v1/datasource?kb_id=${encodeURIComponent(kbId)}`)
}

export function getDataSource(id: string) {
  return get(`/api/v1/datasource/${id}`)
}

export function createDataSource(data: Partial<DataSource>) {
  return post('/api/v1/datasource', data)
}

export function updateDataSource(id: string, data: Partial<DataSource>) {
  return put(`/api/v1/datasource/${id}`, data)
}

export function deleteDataSource(id: string) {
  return del(`/api/v1/datasource/${id}`)
}

export function validateConnection(id: string) {
  return post(`/api/v1/datasource/${id}/validate`, {})
}

// Validate credentials without persisting (during creation or credential replacement).
export function validateCredentials(type: string, credentials: Record<string, any>) {
  return post('/api/v1/datasource/validate-credentials', { type, credentials })
}

// listResources lists selectable resources for a data source. Pass parentId to
// lazily load the direct children of a resource (e.g. expanding a Feishu wiki
// space/node), which avoids traversing the whole tree up front.
export function listResources(id: string, parentId?: string) {
  const query = parentId ? `?parent_id=${encodeURIComponent(parentId)}` : ''
  return get(`/api/v1/datasource/${id}/resources${query}`, { timeout: 120000 })
}

// resolveResourceAncestors returns the ExternalIDs of every parent that must be
// expanded to reveal the given (possibly deeply nested) selections in a lazily
// loaded picker. Used when editing a data source to restore an existing selection.
export function resolveResourceAncestors(id: string, resourceIds: string[]) {
  return post(`/api/v1/datasource/${id}/resource-ancestors`, { resource_ids: resourceIds }, { timeout: 120000 })
}

export function triggerSync(id: string) {
  return post(`/api/v1/datasource/${id}/sync`, {})
}

export function pauseDataSource(id: string) {
  return post(`/api/v1/datasource/${id}/pause`, {})
}

export function resumeDataSource(id: string) {
  return post(`/api/v1/datasource/${id}/resume`, {})
}

export function getSyncLogs(id: string, limit = 20, offset = 0) {
  return get(`/api/v1/datasource/${id}/logs?limit=${limit}&offset=${offset}`)
}

export interface NextcloudFailedCandidate {
  file_id: string
  state: string
  attempt_count: number
  next_attempt_at?: string
  last_error_code: string
}

export interface NextcloudFailedCandidatePage {
  operation_id: string
  candidates: NextcloudFailedCandidate[]
  next_cursor: string
}

export interface NextcloudFailedCandidateRetryStatus extends NextcloudFailedCandidate {
  source_etag: string
  candidate_id: string
  first_staged_at: string
  next_attempt_at: string
}

export function listNextcloudFailedCandidates(dataSourceId: string, cursor = '') {
  const query = cursor ? `?limit=25&cursor=${encodeURIComponent(cursor)}` : '?limit=25'
  return get<NextcloudFailedCandidatePage>(
    `/api/v1/datasource/nextcloud-source-pairings/by-datasource/${encodeURIComponent(dataSourceId)}/failed-candidates${query}`,
  )
}

export function getNextcloudFailedCandidateRetry(operationId: string, fileId: string) {
  return get<{ retry: NextcloudFailedCandidateRetryStatus }>(
    `/api/v1/datasource/nextcloud-source-pairings/${encodeURIComponent(operationId)}/candidates/${encodeURIComponent(fileId)}/retry`,
  )
}

export function retryNextcloudFailedCandidate(operationId: string, fileId: string,
  status: Pick<NextcloudFailedCandidateRetryStatus, 'source_etag' | 'candidate_id'>) {
  return post(
    `/api/v1/datasource/nextcloud-source-pairings/${encodeURIComponent(operationId)}/candidates/${encodeURIComponent(fileId)}/retry`,
    { source_etag: status.source_etag, candidate_id: status.candidate_id },
  )
}

// ----------------------------------------------------------------------------
// Data source credential subresource. Unlike the other three resources,
// DataSource exposes a single logical field "credentials" because connector
// auth is a per-connector atomic map. See internal/handler/dto/datasource.go.
// ----------------------------------------------------------------------------

export interface DataSourceCredentialsResponse {
  fields: {
    credentials: { configured: boolean }
  }
}

export async function putDataSourceCredentials(
  id: string,
  credentials: Record<string, unknown>,
): Promise<DataSourceCredentialsResponse> {
  const response: any = await put(`/api/v1/datasource/${id}/credentials`, { credentials })
  return (response.data ?? response) as DataSourceCredentialsResponse
}

export async function deleteDataSourceCredentials(id: string): Promise<void> {
  await del(`/api/v1/datasource/${id}/credentials/credentials`)
}

export interface NextcloudCapacityStatus {
  policy: { TenantID: number; KnowledgeBaseID: string; RetentionQuotaBytes: number; WarningPercent: number; PausePercent: number }
  physical_total_bytes: number
  physical_available_bytes: number
  logical_retained_bytes: number
  reserved_bytes: number
  state: 'normal' | 'warning' | 'paused'
  measured_at_ms: number
}
export async function getNextcloudCapacity(kbId: string): Promise<NextcloudCapacityStatus> {
  const response = await get(`/api/v1/knowledge-bases/${encodeURIComponent(kbId)}/nextcloud-capacity`)
  return response.capacity
}
export async function setNextcloudCapacity(kbId: string, input: {retention_quota_bytes: number; warning_percent: number; pause_percent: number}) {
  return put(`/api/v1/knowledge-bases/${encodeURIComponent(kbId)}/nextcloud-capacity`, input)
}

export interface NextcloudGCStatus {
  id: string; knowledge_base_id: string; knowledge_id: string; reason: string; state: string
  not_before: string; original_not_before: string; next_attempt_at: string; attempts: number
  last_error_code: string; pending_items: number; estimated_bytes: number; confirmed_released_bytes: number
}
export interface NextcloudGCPreview {
  status: NextcloudGCStatus
  items: {kind: string; state: string; count: number; estimated_bytes: number; confirmed_released_bytes: number}[]
  earliest_collect_at: string; can_request_collection: boolean; collection_checks_repeated: boolean
}
export async function listNextcloudGC(kbId: string, cursor = ''): Promise<{jobs: NextcloudGCStatus[]; next_cursor: string}> {
  const result = await get(`/api/v1/datasource/nextcloud-gc-jobs?knowledge_base_id=${encodeURIComponent(kbId)}&cursor=${encodeURIComponent(cursor)}`)
  return result
}
export async function previewNextcloudGC(id: string): Promise<NextcloudGCPreview> {
  const result = await get(`/api/v1/datasource/nextcloud-gc-jobs/${encodeURIComponent(id)}/preview`)
  return result.preview
}
export async function collectNextcloudGC(id: string): Promise<NextcloudGCPreview> {
  const result = await post(`/api/v1/datasource/nextcloud-gc-jobs/${encodeURIComponent(id)}/collect`, {})
  return result.preview
}
export async function retryNextcloudGC(id: string) {
  return post(`/api/v1/datasource/nextcloud-gc-jobs/${encodeURIComponent(id)}/retry`, {})
}

export type DingTalkMediaStatus = 'authorized' | 'reauthorize' | 'unconfigured'

function mediaAuthorizationPath(id: string) {
  return `/api/v1/datasource/${encodeURIComponent(id)}/media-authorization`
}

export async function getDingTalkMediaStatus(id: string) {
  const response = await get<{ data: { status: DingTalkMediaStatus } }>(mediaAuthorizationPath(id))
  return response.data.status
}

export async function startDingTalkMediaAuthorization(id: string, redirectURI: string) {
  const response = await post<{ data: { authorization_url: string; state: string } }>(
    mediaAuthorizationPath(id) + '/start', { redirect_uri: redirectURI },
  )
  return response.data
}

export async function completeDingTalkMediaAuthorization(id: string, code: string, state: string) {
  const response = await post<{ data: { status: DingTalkMediaStatus } }>(
    mediaAuthorizationPath(id) + '/complete', { code, state },
  )
  return response.data.status
}
