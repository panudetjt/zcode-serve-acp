/**
 * Daemon conversation frames → ACP `session/update` notifications.
 *
 * Ported behavior-identical from the pre-rewrite FrameTranslator; the parity
 * gate is test/golden-replay.test.ts against fixtures captured from a real
 * daemon (runtime 3.18.2, wireVersion 3, captured 19 พ.ย. 2026).
 *
 * Frame shape (ground-truthed):
 *   payload: { kind: "deltas", deltas: [
 *     { op: "state.updated", patch: {...} },
 *     { op: "row.appended" | "row.upserted" | "row.updated",
 *       row: { rowId, kind, text, state, … } },
 *     { op: "row.delta", rowId, path, append } ] }
 * plus up to three envelope nestings the daemon has been observed to use
 * ({frame:{payload}}, {payload}, bare {deltas}) and snapshots carrying
 * pendingInteractions.
 *
 * `assistant`/`reasoning` rows carry the ACCUMULATED text on every upsert —
 * the translator diffs per rowId so ACP receives only the new suffix.
 *
 * NOTE: unlike the stable RPC/status/ACP boundaries (which go through
 * `Schema`), row/delta shapes are probed with typed guards here ON PURPOSE —
 * the daemon overloads these shapes and the pre-rewrite per-field `typeof`
 * guards are the working spec; the golden fixtures encode the outcomes.
 */
import { classifyToolKind, normalizeStatus } from "./toolKind.ts"
import { envDebug } from "../config.ts"
import type { SubagentsSnapshot } from "../serve/session.ts"

/** Cap for the per-child activity text folded into a subagent card — a live tail, not an archive. */
const CHILD_OUTPUT_CAP = 16_000

/**
 * Completed non-delivering foreground turns an undelivered-subagent marker may
 * survive before expiry. Wake turns that deliver another subagent in the queue
 * do not advance this counter, so sequential multi-subagent chains keep draining
 * while truly orphaned markers expire instead of holding a wake grace forever.
 */
const UNDELIVERED_MARKER_TTL_TURNS = 3

export interface ToolCallContentItem {
  type: "content" | "diff" | "terminal"
  content?: { type: string; text?: string }
  path?: string
  oldText?: string | null
  newText?: string
  terminalId?: string
  _meta?: unknown
}

export interface AcpUpdate {
  sessionUpdate: string
  /** ACP message identity — attached at the ACP boundary (`messageIdFor`), not emitted by `fold`. */
  messageId?: string
  content?: { type: string; text?: string } | ToolCallContentItem[]
  toolCallId?: string
  title?: string
  name?: string
  kind?: string
  status?: string
  rawInput?: unknown
  rawOutput?: unknown
  locations?: Array<{ path: string }>
  used?: number
  size?: number
  cost?: { amount: number; currency: string } | null
  compactionId?: string
  summary?: Array<{ type: string; text?: string }>
  error?: string | null
  _meta?: unknown
}

export interface TurnUsage {
  totalTokens: number
  inputTokens: number
  outputTokens: number
  cachedReadTokens?: number | null
  cachedWriteTokens?: number | null
}

export interface PendingInteractionOption {
  optionId?: string
  value?: string
  label?: string
  name?: string
  description?: string
  kind?: string
}

export interface PendingInteractionQuestion {
  question?: string
  header?: string
  title?: string
  prompt?: string
  options?: PendingInteractionOption[]
  multiSelect?: boolean
  freeText?: boolean
}

export interface PendingInteraction {
  interactionId: string
  kind: string
  anchorRowId?: number | null
  payload?: {
    kind?: string
    prompt?: string
    summary?: string
    freeText?: boolean
    sensitive?: boolean
    questions?: PendingInteractionQuestion[]
    options?: PendingInteractionOption[]
    toolCallId?: string
    toolName?: string
    detail?: unknown
    input?: unknown
    schema?: unknown
  }
}

/**
 * Structured error metadata extracted from a daemon turn/lifecycle error,
 * forwarded as `state_update(idle).error.data` for ACP v2 clients (e.g.
 * upstream T3 Code usage-limit classification and auto-resume scheduling).
 */
export interface TurnErrorData {
  class?: "usage_limit"
  code?: string
  type?: string
  reason?: string
  statusCode?: number
  providerErrorCode?: string
  retryable?: boolean
  /** ISO-8601 UTC timestamp parsed from a quota error message when plausible. */
  resetAt?: string
}

export interface FoldResult {
  updates: AcpUpdate[]
  turnComplete: boolean
  assistantSettled: boolean
  hasActiveWork: boolean
  turnFailed: boolean
  turnCancelled?: boolean
  errorMessage?: string
  errorData?: TurnErrorData
  usage?: TurnUsage
  pendingInteractions?: PendingInteraction[]
  /** Child session ids newly seen on subagent rows — the caller subscribes `conversation/<id>`. */
  newChildren?: string[]
  /** Child session ids whose subagent row reached a terminal status — the caller unsubscribes. */
  settledChildren?: string[]
}

// ---------- typed unknown access (replaces `as Record<string, unknown>`) ----------

type Rec = Record<string, unknown>

const rec = (value: unknown): Rec | undefined =>
  typeof value === "object" && value !== null && !Array.isArray(value) ? (value as Rec) : undefined

const str = (r: Rec | undefined, key: string): string | undefined => {
  const v = r?.[key]
  return typeof v === "string" ? v : undefined
}

const num = (r: Rec | undefined, key: string): number | undefined => {
  const v = r?.[key]
  return typeof v === "number" ? v : undefined
}

const bool = (r: Rec | undefined, key: string): boolean | undefined => {
  const v = r?.[key]
  return typeof v === "boolean" ? v : undefined
}

const arr = (r: Rec | undefined, key: string): unknown[] | undefined => {
  const v = r?.[key]
  return Array.isArray(v) ? v : undefined
}

const recAt = (r: Rec | undefined, key: string): Rec | undefined => rec(r?.[key])

interface Row {
  readonly rowId: number
  readonly kind: string
  readonly raw: Rec
}

const readRow = (value: unknown): Row | undefined => {
  const r = rec(value)
  if (r === undefined) return undefined
  const rowId = num(r, "rowId")
  const kind = str(r, "kind")
  if (rowId === undefined || kind === undefined) return undefined
  return { rowId, kind, raw: r }
}

interface DeltaEnvelope {
  readonly deltas: unknown[]
  readonly snapshot: Rec | undefined
  readonly rawError: unknown
}

/**
 * Unwrap the daemon's observed envelope nestings, preserving the exact
 * precedence of the pre-rewrite translator:
 *   error  ← frame.payload.error ?? frame.payload.failure ?? payload.error ??
 *            payload.failure ?? envelope.error ?? envelope.failure
 *   inner  ← frame.payload ?? payload ?? (bare deltas)
 *   snap   ← inner.snapshot ?? envelope.snapshot ?? frame.payload.snapshot ??
 *            payload.snapshot
 */
function unwrapEnvelope(payload: unknown): DeltaEnvelope | undefined {
  const envelope = rec(payload)
  if (envelope === undefined) return undefined
  const frame = recAt(envelope, "frame")
  const framePayload = recAt(frame, "payload")
  const payloadPayload = recAt(envelope, "payload")
  const bareDeltas = arr(envelope, "deltas")

  const rawError =
    framePayload?.["error"] ??
    framePayload?.["failure"] ??
    payloadPayload?.["error"] ??
    payloadPayload?.["failure"] ??
    envelope["error"] ??
    envelope["failure"]

  const inner: Rec | undefined =
    framePayload ?? payloadPayload ?? (bareDeltas !== undefined ? { deltas: bareDeltas } : undefined)
  if (inner === undefined) return { deltas: [], snapshot: undefined, rawError }

  const innerSnapshot = recAt(inner, "snapshot")
  const snapshot =
    innerSnapshot ?? recAt(envelope, "snapshot") ?? recAt(framePayload, "snapshot") ?? recAt(payloadPayload, "snapshot")

  const innerKind = str(inner, "kind")
  const deltas = innerKind === "deltas" ? (arr(inner, "deltas") ?? []) : []
  return { deltas, snapshot, rawError }
}

/**
 * Quota provider business codes from ZCode source
 * `apps/zcode-cli/packages/adapters/src/model/workflow-model-failure-policy.ts`
 * (`WORKFLOW_QUOTA_PROVIDER_CODES`).
 */
const QUOTA_PROVIDER_CODES: ReadonlySet<string> = new Set([
  "1005",
  "1308",
  "1310",
  "1313",
  "1316",
  "1317",
  "1318",
  "1319",
  "1320",
  "1321",
  "2056",
  "20097",
  "insufficient_quota",
  "credit_balance_exhausted",
  "organization_spend_limit_exceeded",
  "project_spend_limit_exceeded",
  "organization_usage_limit_exceeded",
  "exceeded_current_quota_error"
])

// Provenance: ZCode `workflow-model-failure-policy.ts` (lines 187-223).
// BigModel/z.ai reset timestamps omit a timezone and are Beijing time (UTC+8);
// confirmed live against request ID prefix `20261219052813` at 2026-12-18T21:28:14Z.
const QUOTA_RESET_PAST_TOLERANCE_MS = 24 * 60 * 60 * 1000
const QUOTA_RESET_MAX_AHEAD_MS = 35 * 24 * 60 * 60 * 1000
const QUOTA_RESET_WORD_PATTERN = /重置|reset/iu
const QUOTA_RESET_TIME_PATTERN = /(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})/u
const QUOTA_RESET_TIME_UTC_OFFSET = "+08:00"

/** Parse a ZCode/BigModel quota reset timestamp as ISO-8601 UTC when plausible. */
export const parseQuotaResetAt = (message: string, nowMs = Date.now()): string | undefined => {
  if (!QUOTA_RESET_WORD_PATTERN.test(message)) return undefined
  const match = QUOTA_RESET_TIME_PATTERN.exec(message)
  if (match === null) return undefined
  const at = Date.parse(`${match[1]}T${match[2]}${QUOTA_RESET_TIME_UTC_OFFSET}`)
  if (!Number.isFinite(at)) return undefined
  if (at < nowMs - QUOTA_RESET_PAST_TOLERANCE_MS || at > nowMs + QUOTA_RESET_MAX_AHEAD_MS) return undefined
  return new Date(at).toISOString()
}

/**
 * Extract safe, structured metadata from a daemon error object (e.g.
 * `control.lastError` or `row.error`). Returns `undefined` when no structured
 * fields are present, keeping non-structured failures wire-identical.
 */
export const extractTurnErrorData = (raw: unknown, message?: string, nowMs = Date.now()): TurnErrorData | undefined => {
  const r = rec(raw)
  if (r === undefined) return undefined
  const attr = recAt(r, "attribution")
  const code = str(r, "code")
  const type = str(r, "type")
  const reason = str(attr, "reason")
  const statusCode = num(attr, "statusCode")
  const providerErrorCode = str(attr, "providerErrorCode") ?? str(attr, "providerCode")
  const retryable = bool(attr, "retryable")

  const isQuotaCode =
    (providerErrorCode !== undefined && QUOTA_PROVIDER_CODES.has(providerErrorCode)) ||
    (code !== undefined && QUOTA_PROVIDER_CODES.has(code))
  const isTerminalRateLimit = (code === "model_rate_limited" || reason === "rate_limited") && retryable !== true
  const isUsageLimit = isQuotaCode || isTerminalRateLimit

  const effectiveMessage = message ?? str(r, "message")
  const resetAt =
    isUsageLimit && effectiveMessage !== undefined ? parseQuotaResetAt(effectiveMessage, nowMs) : undefined

  const data: TurnErrorData = {
    ...(isUsageLimit ? { class: "usage_limit" as const } : {}),
    ...(code !== undefined ? { code } : {}),
    ...(type !== undefined ? { type } : {}),
    ...(reason !== undefined ? { reason } : {}),
    ...(statusCode !== undefined ? { statusCode } : {}),
    ...(providerErrorCode !== undefined ? { providerErrorCode } : {}),
    ...(retryable !== undefined ? { retryable } : {}),
    ...(resetAt !== undefined ? { resetAt } : {})
  }
  return Object.keys(data).length > 0 ? data : undefined
}

const readErrorMessage = (raw: unknown): string => {
  if (typeof raw === "string") return raw
  const r = rec(raw)
  const message = str(r, "message")
  if (message !== undefined) return message
  try {
    return JSON.stringify(raw)
  } catch {
    return "unknown daemon error"
  }
}

interface StatePatch {
  readonly control: Rec | undefined
  readonly pendingInteractions: unknown[] | undefined
  readonly usage: Rec | undefined
  readonly backgroundWorks: unknown[] | undefined
}

const readPatch = (delta: unknown): StatePatch | undefined => {
  const r = rec(delta)
  const patch = recAt(r, "patch")
  if (patch === undefined) return undefined
  return {
    control: recAt(patch, "control"),
    pendingInteractions: arr(patch, "pendingInteractions"),
    usage: recAt(patch, "usage"),
    backgroundWorks: arr(patch, "backgroundWorks")
  }
}

interface ToolRow {
  status: string | undefined
  state: string | undefined
  title: string | undefined
  toolName: string | undefined
  name: string | undefined
  toolCallId: string | undefined
  inputText: string | undefined
  input: unknown
  rawOutput: unknown
  output: Rec | undefined
  outputPreview: Rec | undefined
  error: Rec | undefined
  backgrounded: boolean | undefined
  workId: string | undefined
  approvalInteractionId: string | undefined
  progressPreviewLine: string | undefined
}

const extractFallbackOutputText = (output: Rec | undefined): string | undefined => {
  if (output === undefined || output["text"] !== undefined) return undefined
  if (typeof output["result"] === "string") return output["result"]
  if (typeof output["value"] === "string") return output["value"]
  return JSON.stringify(output)
}

const readToolRow = (row: Row): ToolRow => ({
  status: str(row.raw, "status"),
  state: str(row.raw, "state"),
  title: str(row.raw, "title"),
  toolName: str(row.raw, "toolName") ?? str(row.raw, "name"),
  name: str(row.raw, "name"),
  toolCallId: str(row.raw, "toolCallId"),
  inputText: str(row.raw, "inputText"),
  input: row.raw["input"],
  rawOutput: row.raw["output"],
  output: recAt(row.raw, "output"),
  outputPreview: recAt(row.raw, "outputPreview"),
  error: recAt(row.raw, "error"),
  backgrounded: bool(row.raw, "backgrounded"),
  workId: str(row.raw, "workId"),
  approvalInteractionId: str(row.raw, "approvalInteractionId"),
  progressPreviewLine: str(recAt(row.raw, "progress"), "previewLine")
})

export function classifyRowKind(toolName?: string): string {
  return classifyToolKind(toolName)
}

interface ToolInfo {
  toolCallId: string
  title: string
  name?: string
  kind?: string
  meta?: { backgrounded: boolean; workId?: string }
}

// DEBUG is read per instance (below), not at module load, so tests can flip
// ZCODE_SERVE_ACP_DEBUG between translator constructions.

export class FrameTranslator {
  private rowText = new Map<number, string>()
  private rowKind = new Map<number, string>()
  /** rowId → zcode persistent entity id (`entityId`, e.g. `msg_…`), the ACP message identity. */
  private rowEntityId = new Map<number, string>()
  /** chunk update object → ACP messageId (WeakMap so the FoldResult shape stays unchanged). */
  private chunkMessageIds = new WeakMap<object, string>()
  private rowTool = new Map<number, ToolInfo>()
  private toolOutput = new Map<number, string>()
  private terminalRowStates = new Map<number, string>()
  private unknownOps = new Map<string, number>()
  private unknownKinds = new Map<string, number>()
  private turnHeaderState?: string
  private turnPhase?: string
  private activeItemIds = new Set<number>()
  private readonly debug = envDebug()
  private activeWorksCount = 0
  private pendingInteractionsCount = 0

  // Reasoning deltas interleaved mid-text shred the Client's assistant
  // message: its adapter closes the streaming assistant segment on every
  // `agent_thought_chunk` (appendText cross-kind close, unguarded — the
  // tool-call close has an ends-inside-code guard, this one has none), so a
  // GLM answer that thinks between sentences arrived as dozens of one-line
  // fragments (live: thread 50c34098, 30 พ.ย. 2026 — an 845-char step became
  // ~60 client items). While an assistant row is actively streaming, thought
  // suffixes are therefore deferred here (per reasoning rowId) and flushed at
  // the next assistant boundary — settle, a new assistant row, turn end, or
  // when a burst exceeds THOUGHT_DEFER_CAP.
  private static readonly THOUGHT_DEFER_CAP = 4_000
  private assistantStreamRowId?: number
  private pendingThought = new Map<number, string>()

  // Child-session drill-down (feature: live subagent cards). The daemon does
  // NOT inline child rows — subagentRowSchema.childSessionId documents the
  // contract: "存在 → UI 可下钻订阅 conversation/<childSessionId>（不内嵌
  // child rows）" (server-core.js 3.19.0). This bridge subscribes the child
  // topic itself and folds child frames via foldChild into the parent card.
  private childTool = new Map<string, string>() // childSessionId → parent card toolCallId
  private toolChild = new Map<string, string>() // parent card toolCallId → childSessionId
  private childTitle = new Map<string, string>() // childSessionId → parent card title
  private childSettled = new Set<string>()
  private childOutput = new Map<string, string>() // childSessionId → accumulated activity text
  private childRowKind = new Map<string, string>() // `${childId}#${rowId}` → kind
  private childRowText = new Map<string, string>() // `${childId}#${rowId}` → accumulated text
  private childToolLineDrawn = new Set<string>() // `${childId}#${rowId}` tool rows already rendered
  private childFailLineDrawn = new Set<string>() // `${childId}#${rowId}` tool rows whose failure line was rendered

  // Background subagent lifecycle tracking (ZCode 4.x runs Agent subagents in
  // the background by default: the Agent toolCall returns an immediate async
  // launch ACK while the paired subagent row and backgroundWorks entry stay
  // running until the child finishes and wakes a follow-up Turn).
  private runningSubagentRows = new Map<number, { toolCallId: string; backgrounded: boolean; workId?: string }>()
  private runningBackgroundSubagentWorks = new Set<string>()
  private runningBackgroundOtherWorks = new Set<string>()
  private runningOtherWorkInfo = new Map<string, { title: string; kind: string; name: string }>()
  private runningOtherWorkCards = new Map<string, { toolCallId: string; title: string; kind: string; name: string }>()
  private workToTool = new Map<string, string>() // workId / childSessionId → toolCallId
  private backgroundedSubagentKeys = new Set<string>()
  private deliveredSubagentTools = new Set<string>()
  // Subagents whose finished result no Turn has delivered yet. Keys mix id
  // namespaces by necessity: the toolCallId once a row/RPC bound one, else the
  // raw workId / childSessionId — the subagent-row path re-keys entries onto
  // the toolCallId when it arrives. (deliveredSubagentTools is toolCallIds only.)
  // Values store the stalled-turn epoch when armed so orphaned markers expire
  // after UNDELIVERED_MARKER_TTL_TURNS non-delivering foreground turn completions.
  private undeliveredSubagentKeys = new Map<string, number>()
  private undeliveredOtherWorks = new Map<string, number>()
  private foregroundTurnActive = false
  /** Row id of the active foreground turnHeader, used to ignore mid-turn upserts of the same turn. */
  private activeTurnHeaderRowId?: number
  /** Prompt commandId (`inputId`) for the active Turn — fallback match on snapshot resync if the opening turnHeader delta was lost. */
  private expectedSourceCommandId?: string
  /** Count of completed foreground turns with no subagent delivery; reset by startTurn. */
  private stalledTurnCompletions = 0
  /** Whether the current foreground turn has already delivered at least one background subagent result. */
  private deliveredInCurrentTurn = false
  /**
   * True while a daemon-initiated wake Turn (opened without userInput when no
   * foreground turn was active) is open. Persists across split frames until the
   * turn completes or a user prompt supersedes it.
   */
  private wakeTurnOpen = false

  constructor(private readonly log: (...parts: unknown[]) => void) {}

  startTurn(): void {
    this.turnPhase = "running"
    this.turnHeaderState = "running"
    this.activeWorksCount = 1
    this.pendingInteractionsCount = 0
    this.activeItemIds.clear()
    this.toolOutput.clear()
    this.assistantStreamRowId = undefined
    this.pendingThought.clear()
    this.childRowKind.clear()
    this.childRowText.clear()
    this.childToolLineDrawn.clear()
    this.childFailLineDrawn.clear()
    this.runningSubagentRows.clear()
    this.runningBackgroundSubagentWorks.clear()
    this.runningBackgroundOtherWorks.clear()
    this.runningOtherWorkInfo.clear()
    this.runningOtherWorkCards.clear()
    this.workToTool.clear()
    this.backgroundedSubagentKeys.clear()
    this.deliveredSubagentTools.clear()
    this.undeliveredSubagentKeys.clear()
    this.undeliveredOtherWorks.clear()
    this.foregroundTurnActive = true
    this.activeTurnHeaderRowId = undefined
    this.expectedSourceCommandId = undefined
    this.stalledTurnCompletions = 0
    this.deliveredInCurrentTurn = false
    this.wakeTurnOpen = false
  }

  setExpectedSourceCommandId(commandId: string): void {
    this.expectedSourceCommandId = commandId
  }

  hasActiveTurnHeader(): boolean {
    return this.activeTurnHeaderRowId !== undefined
  }

  /**
   * Apply one turnHeader row to the translator's lifecycle state — the shared
   * machine for live `row.upserted` deltas and the resync snapshot's replayed
   * rows window (see fold). Mutates the translator like the delta path always
   * has; the fold-local flags come back as the return value for the call site
   * to merge. `sawUserInput` feeds the wake-turn latch exactly like the delta
   * path.
   */
  private foldTurnHeader(
    row: Row,
    updates: AcpUpdate[],
    sawUserInput: boolean
  ): {
    running: boolean
    complete: boolean
    failed: boolean
    cancelled: boolean
    errorMessage?: string
    errorData?: TurnErrorData
  } {
    const state = (str(row.raw, "state") ?? "").toLowerCase()
    this.turnHeaderState = state
    if (state.includes("fail") || state.includes("error")) {
      this.assistantStreamRowId = undefined
      this.flushPendingThought(updates)
      this.turnPhase = undefined
      this.pendingInteractionsCount = 0
      this.completeForegroundTurn()
      const err = recAt(row.raw, "error")
      const errorMessage = str(err, "message") ?? "Turn execution failed"
      const errorData = extractTurnErrorData(err, errorMessage)
      return {
        running: false,
        complete: true,
        failed: true,
        cancelled: false,
        errorMessage,
        ...(errorData !== undefined ? { errorData } : {})
      }
    }
    if (state.includes("interrupt") || state.includes("cancel")) {
      this.assistantStreamRowId = undefined
      this.flushPendingThought(updates)
      this.turnPhase = undefined
      this.pendingInteractionsCount = 0
      this.completeForegroundTurn()
      return { running: false, complete: true, failed: false, cancelled: true }
    }
    if (state.includes("complete") || state.includes("success") || state.includes("done")) {
      this.assistantStreamRowId = undefined
      this.flushPendingThought(updates)
      this.turnPhase = undefined
      this.pendingInteractionsCount = 0
      this.completeForegroundTurn()
      return { running: false, complete: true, failed: false, cancelled: false }
    }
    if (state.includes("running") || state.includes("start")) {
      const wasActive = this.foregroundTurnActive
      const prevHeaderId = this.activeTurnHeaderRowId
      this.turnHeaderState = "running"
      this.foregroundTurnActive = true
      this.activeTurnHeaderRowId = row.rowId
      if (!sawUserInput && (!wasActive || (prevHeaderId !== undefined && row.rowId !== prevHeaderId))) {
        this.wakeTurnOpen = true
      }
      return { running: true, complete: false, failed: false, cancelled: false }
    }
    return { running: false, complete: false, failed: false, cancelled: false }
  }

  /**
   * Record foreground turn completion at most once per active turn, clearing
   * the wake latch and expiring orphaned undelivered markers when the turn made
   * no background-subagent delivery.
   */
  private completeForegroundTurn(): void {
    if (!this.foregroundTurnActive) return
    this.foregroundTurnActive = false
    this.wakeTurnOpen = false
    this.activeTurnHeaderRowId = undefined
    this.expectedSourceCommandId = undefined
    const delivered = this.deliveredInCurrentTurn
    this.deliveredInCurrentTurn = false
    if (delivered) return
    this.stalledTurnCompletions += 1
    for (const [key, armedAt] of this.undeliveredSubagentKeys) {
      if (this.stalledTurnCompletions - armedAt >= UNDELIVERED_MARKER_TTL_TURNS) {
        this.undeliveredSubagentKeys.delete(key)
        this.log(
          `[translate] expired undelivered subagent marker ${key} after ${UNDELIVERED_MARKER_TTL_TURNS} completed foreground turns without a delivery`
        )
      }
    }
    for (const [workId, armedAt] of this.undeliveredOtherWorks) {
      if (this.stalledTurnCompletions - armedAt >= UNDELIVERED_MARKER_TTL_TURNS) {
        this.undeliveredOtherWorks.delete(workId)
        this.log(
          `[translate] expired undelivered background work marker ${workId} after ${UNDELIVERED_MARKER_TTL_TURNS} completed foreground turns without a delivery`
        )
      }
    }
  }

  /** Emit every deferred reasoning suffix as one thought chunk per row, in arrival order. */
  private flushPendingThought(updates: AcpUpdate[]): void {
    if (this.pendingThought.size === 0) return
    for (const [rowId, text] of this.pendingThought) {
      if (text.length > 0) {
        this.pushTextChunk(updates, "agent_thought_chunk", text, rowId)
      }
      this.pendingThought.delete(rowId)
    }
  }

  /** Remember a row's persistent `entityId` (when the frame carries one). */
  private rememberRowEntity(row: Row): void {
    const entityId = str(row.raw, "entityId")
    if (entityId !== undefined && entityId !== "") this.rowEntityId.set(row.rowId, entityId)
  }

  /** ACP message identity for a row: its `entityId`, else a stable rowId-derived id. */
  private messageIdForRow(rowId: number): string {
    return this.rowEntityId.get(rowId) ?? `row-${rowId}`
  }

  private pushTextChunk(
    updates: AcpUpdate[],
    sessionUpdate: "agent_message_chunk" | "agent_thought_chunk",
    text: string,
    rowId: number
  ): void {
    const update: AcpUpdate = { sessionUpdate, content: { type: "text", text } }
    this.chunkMessageIds.set(update, this.messageIdForRow(rowId))
    updates.push(update)
  }

  /**
   * The ACP `messageId` a chunk update belongs to (the zcode row's persistent
   * `entityId`). The ACP boundary attaches it to the emitted `session/update`
   * notification: ACP v2 requires `messageId` on `agent_message_chunk` /
   * `agent_thought_chunk`, and T3 splits its reasoning/assistant text stream
   * whenever the id changes (provider-acp `adapter.ts` `appendText`). Without
   * it a fresh row — e.g. the new model response after a dead-stream retry —
   * is concatenated onto the previous reasoning item with no boundary.
   * Deliberately kept out of the returned updates so the golden-replay
   * oracle's exact update shape stays unchanged.
   */
  messageIdFor(update: object): string | undefined {
    return this.chunkMessageIds.get(update)
  }

  getLatestActiveToolCallId(): string | undefined {
    const lastId = Array.from(this.activeItemIds).pop()
    if (lastId !== undefined) {
      return this.rowTool.get(lastId)?.toolCallId
    }
    const allTools = Array.from(this.rowTool.values())
    return allTools.pop()?.toolCallId
  }

  hasActiveWork(): boolean {
    return (
      this.activeItemIds.size > 0 ||
      this.turnPhase === "running" ||
      this.turnPhase === "prewarming" ||
      this.turnHeaderState === "running" ||
      this.activeWorksCount > 0 ||
      this.pendingInteractionsCount > 0
    )
  }

  /** Whether an assistant text row is actively streaming (unsettled). */
  isAssistantStreaming(): boolean {
    return this.assistantStreamRowId !== undefined
  }

  /** Whether the daemon's foreground Turn (excluding background subagents) is running. */
  hasForegroundTurn(): boolean {
    return this.foregroundTurnActive || this.pendingInteractionsCount > 0
  }

  /** Whether any background subagent spawned during this Turn is still running. */
  hasRunningBackgroundSubagents(): boolean {
    if (this.runningBackgroundSubagentWorks.size > 0) return true
    for (const entry of this.runningSubagentRows.values()) {
      if (entry.backgrounded) return true
    }
    return false
  }

  /** Whether any background work (subagent, bash, or workflow) is still running. */
  hasRunningBackgroundWork(): boolean {
    return this.hasRunningBackgroundSubagents() || this.runningBackgroundOtherWorks.size > 0
  }

  /**
   * Whether any background subagent finished before its wake Turn started (e.g. a
   * fast subagent settled mid-launch-Turn, or a second subagent finished while
   * the first subagent's wake Turn was running). Cleared per tool as the daemon
   * opens wake Turns delivering `<task-notification>`.
   */
  hasUndeliveredBackgroundSubagentResult(): boolean {
    return this.undeliveredSubagentKeys.size > 0
  }

  /** Whether any background work (subagent, bash, or workflow) finished and awaits its wake Turn. */
  hasUndeliveredBackgroundResult(): boolean {
    return this.hasUndeliveredBackgroundSubagentResult() || this.undeliveredOtherWorks.size > 0
  }

  private hasRunningSubagentForTool(toolCallId: string): boolean {
    for (const entry of this.runningSubagentRows.values()) {
      if (entry.toolCallId === toolCallId) return true
    }
    return false
  }

  /**
   * The stable key for a background subagent: its toolCallId when a row or RPC
   * binding exists, else the raw workId / childSessionId (re-keyed onto the
   * toolCallId once the row arrives — see undeliveredSubagentKeys).
   */
  private resolveSubagentKey(workId: string | undefined, childSessionId: string | undefined): string | undefined {
    if (childSessionId !== undefined && childSessionId !== "") {
      const byChild = this.childTool.get(childSessionId) ?? this.workToTool.get(childSessionId)
      if (byChild !== undefined) return byChild
    }
    if (workId !== undefined && workId !== "") {
      const byWork = this.workToTool.get(workId)
      if (byWork !== undefined) return byWork
      return workId
    }
    return childSessionId !== undefined && childSessionId !== "" ? childSessionId : undefined
  }

  private formatOtherWorkInfo(
    kind: string | undefined,
    rawTitle: string | undefined
  ): { title: string; kind: string; name: string } {
    const name = kind ?? "bash"
    const toolKind = name === "bash" ? "execute" : "other"
    const trimmed = rawTitle?.trim()
    const title =
      trimmed !== undefined && trimmed !== ""
        ? trimmed.startsWith("[Background]")
          ? trimmed
          : `[Background] ${trimmed}`
        : name === "bash"
          ? "[Background] command"
          : "[Background] workflow"
    return { title, kind: toolKind, name }
  }

  private emitOtherWorkCardStart(
    workId: string,
    info: { title: string; kind: string; name: string },
    updates: AcpUpdate[]
  ): void {
    if (this.runningOtherWorkCards.has(workId)) return
    const toolCallId = `bg_${workId}`
    this.runningOtherWorkCards.set(workId, { toolCallId, ...info })
    this.assistantStreamRowId = undefined
    this.flushPendingThought(updates)
    updates.push({
      sessionUpdate: "tool_call",
      toolCallId,
      title: info.title,
      name: info.name,
      kind: info.kind,
      status: "in_progress",
      _meta: { backgrounded: true, workId }
    })
  }

  private emitOtherWorkCardEnd(
    workId: string,
    rawStatus: string | undefined,
    rawTitle: string | undefined,
    updates: AcpUpdate[]
  ): void {
    const card = this.runningOtherWorkCards.get(workId)
    if (card === undefined) return
    this.runningOtherWorkCards.delete(workId)
    const status = rawStatus === "failed" ? "failed" : rawStatus === "cancelled" ? "cancelled" : "completed"
    const title =
      rawTitle !== undefined && rawTitle.trim() !== ""
        ? this.formatOtherWorkInfo(card.name, rawTitle).title
        : card.title
    updates.push({
      sessionUpdate: "tool_call_update",
      toolCallId: card.toolCallId,
      title,
      name: card.name,
      kind: card.kind,
      status,
      _meta: { backgrounded: true, workId }
    })
  }

  private emitPendingOtherWorkCards(updates: AcpUpdate[]): void {
    // Surface an in_progress companion tool card when holding the prompt open
    // on background bash/workflow tasks (the launching Bash toolCall completed
    // immediately at launch ACK), closing any preceding text stream cleanly so
    // the UI shows what the Turn is still waiting for.
    for (const workId of this.runningBackgroundOtherWorks) {
      const info = this.runningOtherWorkInfo.get(workId)
      if (info !== undefined) {
        this.emitOtherWorkCardStart(workId, info, updates)
      }
    }
  }

  private updateBackgroundWorks(
    list: unknown[] | undefined,
    batchStartsTurn: boolean,
    deliveredInBatch?: Set<string>,
    updates?: AcpUpdate[],
    fromSnapshot = false
  ): void {
    if (list === undefined) return
    const prevRunningSubagents = new Set(this.runningBackgroundSubagentWorks)
    const prevRunningOther = new Set(this.runningBackgroundOtherWorks)
    this.runningBackgroundSubagentWorks.clear()
    this.runningBackgroundOtherWorks.clear()
    for (const item of list) {
      const work = rec(item)
      const kind = str(work, "kind")
      const workId = str(work, "workId") ?? str(work, "childSessionId")
      if (workId === undefined || workId === "") continue
      const childSessionId = str(work, "childSessionId")
      const status = str(work, "status")
      if (kind !== "subagent") {
        // Track background bash/workflow tasks too so the Bridge keeps the
        // prompt open instead of letting idle session/close kill them before
        // their completion wake Turn arrives.
        const rawTitle = str(work, "title")
        if (status === "running") {
          this.runningBackgroundOtherWorks.add(workId)
          const info = this.formatOtherWorkInfo(kind, rawTitle)
          this.runningOtherWorkInfo.set(workId, info)
          if (updates !== undefined && !fromSnapshot) {
            const existingCard = this.runningOtherWorkCards.get(workId)
            if (existingCard !== undefined && existingCard.title !== info.title) {
              existingCard.title = info.title
              updates.push({
                sessionUpdate: "tool_call_update",
                toolCallId: existingCard.toolCallId,
                title: info.title,
                name: existingCard.name,
                kind: existingCard.kind,
                status: "in_progress",
                _meta: { backgrounded: true, workId }
              })
            } else if (existingCard === undefined && !this.foregroundTurnActive) {
              this.emitOtherWorkCardStart(workId, info, updates)
            }
          }
        } else {
          if (status === "resultPending" && prevRunningOther.has(workId) && !batchStartsTurn) {
            this.undeliveredOtherWorks.set(workId, this.stalledTurnCompletions)
          }
          this.runningOtherWorkInfo.delete(workId)
          if (updates !== undefined) {
            this.emitOtherWorkCardEnd(workId, status, rawTitle, updates)
          }
        }
        continue
      }
      // Only `status === "running"` keeps the prompt open indefinitely.
      // `resultPending` stays in snapshot.backgroundWorks after delivery
      // (product-projection.ts:5176), so treating it as running would hang.
      if (status === "running") {
        this.runningBackgroundSubagentWorks.add(workId)
        const key = this.resolveSubagentKey(workId, childSessionId)
        if (key !== undefined) this.backgroundedSubagentKeys.add(key)
      } else if (status === "resultPending" && prevRunningSubagents.has(workId) && !batchStartsTurn) {
        const key = this.resolveSubagentKey(workId, childSessionId)
        if (
          key !== undefined &&
          !this.deliveredSubagentTools.has(key) &&
          (deliveredInBatch === undefined || !deliveredInBatch.has(key))
        ) {
          this.undeliveredSubagentKeys.set(key, this.stalledTurnCompletions)
        }
      }
    }
    for (const workId of Array.from(this.runningOtherWorkInfo.keys())) {
      if (!this.runningBackgroundOtherWorks.has(workId)) {
        this.runningOtherWorkInfo.delete(workId)
      }
    }
    if (updates !== undefined) {
      for (const workId of Array.from(this.runningOtherWorkCards.keys())) {
        if (!this.runningBackgroundOtherWorks.has(workId)) {
          this.emitOtherWorkCardEnd(workId, undefined, undefined, updates)
        }
      }
    }
  }

  /**
   * Prunes stale `runningSubagentRows` entries when an authoritative snapshot
   * reports they are no longer running in `backgroundWorks`, `subagents.running`,
   * or `rows.window` (e.g. after a missed SubagentStopped frame or runtime reset).
   */
  private pruneStaleRunningSubagents(
    snapBgWorks: unknown[],
    snapRunningSubagents: unknown[] | undefined,
    windowRows: readonly Row[]
  ): void {
    if (this.runningSubagentRows.size === 0) return
    const liveIds = new Set<string>()
    for (const item of snapBgWorks) {
      const work = rec(item)
      if (str(work, "status") !== "running") continue
      const workId = str(work, "workId")
      if (workId !== undefined && workId !== "") liveIds.add(workId)
      const childId = str(work, "childSessionId")
      if (childId !== undefined && childId !== "") liveIds.add(childId)
    }
    for (const item of snapRunningSubagents ?? []) {
      const sub = rec(item)
      const childId = str(sub, "childSessionId")
      if (childId !== undefined && childId !== "") liveIds.add(childId)
      const toolCallId = str(sub, "toolCallId")
      if (toolCallId !== undefined && toolCallId !== "") liveIds.add(toolCallId)
    }
    const liveRowIds = new Set<number>()
    for (const row of windowRows) {
      if (row.kind !== "subagent") continue
      const status = normalizeStatus(str(row.raw, "status"))
      if (status === "in_progress" || status === "pending") {
        liveRowIds.add(row.rowId)
      }
    }
    for (const [rowId, entry] of this.runningSubagentRows) {
      if (!entry.backgrounded) continue
      if (liveRowIds.has(rowId)) continue
      const childId = this.toolChild.get(entry.toolCallId)
      const isLive =
        liveIds.has(entry.toolCallId) ||
        (entry.workId !== undefined && liveIds.has(entry.workId)) ||
        (childId !== undefined && liveIds.has(childId))
      if (!isLive) {
        this.runningSubagentRows.delete(rowId)
        this.activeItemIds.delete(rowId)
      }
    }
  }

  debugSummary(): string {
    return `ops=${[...this.unknownOps.entries()].map(([k, v]) => `${k}×${v}`).join(",") || "-"} kinds=${
      [...this.unknownKinds.entries()].map(([k, v]) => `${k}×${v}`).join(",") || "-"
    }`
  }

  /**
   * Fold one CHILD conversation frame (topic `conversation/<childSessionId>`)
   * into the parent's subagent card. The daemon does not inline child rows —
   * subagentRowSchema.childSessionId documents the drill-down contract ("UI
   * 可下钻订阅 conversation/<childSessionId>", server-core.js 3.19.0) — so the
   * bridge subscribes the child topic itself and streams the child's activity
   * into the card's rawOutput/content, the same way parent tool rows stream
   * `output.text` deltas.
   *
   * Child rows live in the child conversation's own rowId space; all state is
   * keyed `${childSessionId}#${rowId}` so it can never collide with parent
   * rows. Frames for unbound (never seen on a subagent row / RPC) or settled
   * children are ignored, and this method never touches turn lifecycle state —
   * the parent conversation owns the turn.
   */
  foldChild(childSessionId: string, payload: unknown): { updates: AcpUpdate[] } {
    const updates: AcpUpdate[] = []
    const toolCallId = this.childTool.get(childSessionId)
    if (toolCallId === undefined || this.childSettled.has(childSessionId)) return { updates }

    const envelope = unwrapEnvelope(payload)
    const deltas = envelope?.deltas ?? []
    if (deltas.length === 0) return { updates }

    let appended = false
    for (const delta of deltas) {
      const op = str(rec(delta), "op")

      if (op === "row.delta") {
        const d = rec(delta)
        const rowId = num(d, "rowId") ?? -1
        const appendText = str(d, "append") ?? ""
        const path = str(d, "path") ?? "text"
        const key = `${childSessionId}#${rowId}`
        const rowKind = this.childRowKind.get(key) ?? ""
        const isTool = rowKind === "toolCall" || rowKind.includes("tool")
        if (appendText.length === 0 || isTool || path.includes("output")) continue
        const prev = this.childRowText.get(key) ?? ""
        this.childRowText.set(key, prev + appendText)
        this.appendChildText(childSessionId, appendText)
        appended = true
        continue
      }

      if (op !== "row.appended" && op !== "row.upserted" && op !== "row.updated") continue
      const row = readRow(recAt(rec(delta), "row"))
      if (row === undefined) continue
      const key = `${childSessionId}#${row.rowId}`
      this.childRowKind.set(key, row.kind)
      const lower = row.kind.toLowerCase()

      if (lower.includes("assistant") || lower.includes("reasoning") || lower.includes("thought")) {
        const text = str(row.raw, "text") ?? ""
        const prev = this.childRowText.get(key) ?? ""
        if (text.length > prev.length) {
          this.childRowText.set(key, text)
          this.appendChildText(childSessionId, text.slice(prev.length))
          appended = true
        }
        continue
      }

      if (lower.includes("tool")) {
        if (!this.childToolLineDrawn.has(key)) {
          this.childToolLineDrawn.add(key)
          const toolName = str(row.raw, "toolName") ?? str(row.raw, "name")
          const rowTitle = str(row.raw, "title")
          const label =
            toolName !== undefined
              ? `${toolName}${rowTitle !== undefined ? `: ${rowTitle}` : ""}`
              : (rowTitle ?? row.kind)
          this.appendChildText(childSessionId, `⏺ ${label}`, { asLine: true })
          appended = true
        }
        const status = normalizeStatus(str(row.raw, "status") ?? str(row.raw, "state"))
        if (status === "failed" && !this.childFailLineDrawn.has(key)) {
          this.childFailLineDrawn.add(key)
          const message = str(recAt(row.raw, "error"), "message") ?? "failed"
          this.appendChildText(childSessionId, `  ⎿ ${message}`, { asLine: true })
          appended = true
        }
        continue
      }
      // turnHeader / userInput / meta / usage / error rows — not card activity.
    }

    if (appended) {
      const text = this.childOutput.get(childSessionId)
      const title = this.childTitle.get(childSessionId)
      if (text !== undefined && text.length > 0) {
        updates.push({
          sessionUpdate: "tool_call_update",
          toolCallId,
          ...(title !== undefined ? { title } : {}),
          name: "subagent",
          kind: "other",
          status: "in_progress",
          rawOutput: { text },
          content: [{ type: "content", content: { type: "text", text } }]
        })
      }
    }
    return { updates }
  }

  private appendChildText(childSessionId: string, text: string, opts?: { asLine?: boolean }): void {
    const prev = this.childOutput.get(childSessionId) ?? ""
    const boundary = opts?.asLine === true && prev.length > 0 && !prev.endsWith("\n") ? "\n" : ""
    let next = prev + boundary + text
    if (next.length > CHILD_OUTPUT_CAP) {
      next = `…[truncated]\n${next.slice(next.length - CHILD_OUTPUT_CAP)}`
    }
    this.childOutput.set(childSessionId, next)
  }

  /**
   * Bind a child session id onto an existing card from the `session/subagents`
   * result (sessionSubagents, server-core.js 3.19.0:64180, whose entries carry
   * childSessionId + the parent toolCallId) — used when subagent rows arrived
   * without childSessionId. Returns true only when a NEW bindable mapping was
   * made (the caller then subscribes `conversation/<childSessionId>`).
   */
  bindChildSession(childSessionId: string, toolCallId: string | undefined): boolean {
    if (childSessionId === "" || toolCallId === undefined || toolCallId === "") return false
    if (this.childTool.has(childSessionId) || this.childSettled.has(childSessionId)) return false
    for (const info of this.rowTool.values()) {
      if (info.toolCallId === toolCallId) {
        this.childTool.set(childSessionId, toolCallId)
        this.toolChild.set(toolCallId, childSessionId)
        this.childTitle.set(childSessionId, info.title)
        return true
      }
    }
    return false
  }

  /**
   * Mark a child session settled (e.g. from session/subagents ended list) and
   * clean up its output buffer. Returns true if the child was known and not
   * previously settled.
   */
  settleChild(childSessionId: string): boolean {
    if (childSessionId === "" || this.childSettled.has(childSessionId)) return false
    const toolCallId = this.childTool.get(childSessionId)
    if (toolCallId === undefined) return false
    this.childSettled.add(childSessionId)
    this.childOutput.delete(childSessionId)
    let settledBackground = this.runningBackgroundSubagentWorks.delete(childSessionId)
    for (const [rowId, entry] of this.runningSubagentRows) {
      if (entry.toolCallId === toolCallId) {
        this.runningSubagentRows.delete(rowId)
        this.activeItemIds.delete(rowId)
        if (entry.backgrounded) settledBackground = true
        if (entry.workId !== undefined && this.runningBackgroundSubagentWorks.delete(entry.workId)) {
          settledBackground = true
        }
      }
    }
    if (settledBackground && !this.deliveredSubagentTools.has(toolCallId)) {
      this.undeliveredSubagentKeys.set(toolCallId, this.stalledTurnCompletions)
    }
    return true
  }

  /**
   * Render a `session/subagents` snapshot as a compact batch overview, emitted
   * as agent text while the turn runs so the client sees the whole batch even
   * before any card goes live. Returns undefined when the session has no
   * subagents at all (nothing worth a content line).
   */
  formatSubagentsSummary(snapshot: SubagentsSnapshot): string | undefined {
    if (snapshot.running.length === 0 && snapshot.ended.total === 0) return undefined
    const line = (text: string): string => text.replace(/\s+/g, " ").trim().slice(0, 120)
    const rows: string[] = []
    for (const entry of snapshot.running) {
      const title = line(entry.title !== undefined && entry.title !== "" ? entry.title : entry.subagentType)
      rows.push(`▸ ${entry.subagentType}: ${title}${entry.status === "running" ? "" : ` (${entry.status})`}`)
    }
    for (const entry of snapshot.ended.items) {
      const mark = entry.status === "success" ? "✓" : "✗"
      rows.push(
        `${mark} ${entry.subagentType}: ${line(entry.title !== undefined && entry.title !== "" ? entry.title : entry.subagentType)}`
      )
    }
    const shown = rows.slice(0, 12)
    const overflow = rows.length - shown.length
    const header = `Subagents — ${snapshot.running.length} running, ${snapshot.ended.total} done`
    return [header, ...shown, ...(overflow > 0 ? [`… and ${overflow} more`] : [])].join("  \n")
  }

  /** Fold one daemon frame payload; returns ACP updates + turn lifecycle flags. */
  fold(payload: unknown): FoldResult {
    let turnComplete = false
    let assistantSettled = false
    let turnFailed = false
    let turnCancelled = false
    let errorMessage: string | undefined
    let errorData: TurnErrorData | undefined
    let usage: TurnUsage | undefined
    const updates: AcpUpdate[] = []
    const pendingInteractions: PendingInteraction[] = []
    const newChildren: string[] = []
    const settledChildren: string[] = []
    // A wake Turn starting in the same delta batch as the previous Turn's
    // completion supersedes the earlier terminal flags — from here the running
    // phase (control patch or turnHeader row) owns the lifecycle again.
    const supersedeTerminalFlags = (): void => {
      turnComplete = false
      turnFailed = false
      turnCancelled = false
      errorMessage = undefined
      errorData = undefined
    }

    const envelope = unwrapEnvelope(payload)
    if (envelope !== undefined) {
      if (envelope.rawError !== undefined && envelope.rawError !== null) {
        turnComplete = true
        turnFailed = true
        errorMessage = readErrorMessage(envelope.rawError)
        errorData = extractTurnErrorData(envelope.rawError, errorMessage)
      }
      const snapshotPending = arr(envelope.snapshot, "pendingInteractions")
      if (snapshotPending !== undefined) {
        this.pendingInteractionsCount = snapshotPending.length
        for (const item of snapshotPending) {
          const interaction = readPendingInteraction(item)
          if (interaction !== undefined) pendingInteractions.push(interaction)
        }
      }
      const snapBgWorks = arr(envelope.snapshot, "backgroundWorks")
      this.updateBackgroundWorks(snapBgWorks, false, undefined, updates, true)
      const windowRows: Row[] = []
      for (const item of arr(recAt(envelope.snapshot, "rows"), "window") ?? []) {
        const row = readRow(item)
        if (row !== undefined) {
          this.rememberRowEntity(row)
          windowRows.push(row)
        }
      }
      if (snapBgWorks !== undefined) {
        this.pruneStaleRunningSubagents(snapBgWorks, arr(recAt(envelope.snapshot, "subagents"), "running"), windowRows)
      }
      // A subscription's first frame is the topic snapshot (`kind: "snapshot"`,
      // payload.snapshot.rows.window — zcode-protocol-v4 transport.ts; snapshot
      // frames open at fromSeq 0). The replayed turnHeader state is the ground
      // truth a lost completion frame no longer carries: the ACP layer's
      // silence watchdog re-subscribes after long frame silence, and this fold
      // turns the replayed header into the same flags the live deltas would
      // have set. Guarded to the header row this turn is tracking — history
      // rows (older turns' own rowIds, and every row seen before startTurn
      // cleared the tracker) must not end the current turn.
      let matchedHeader: Row | undefined
      const nonTrackedTurnIds = new Set<string>()
      for (const row of windowRows) {
        if (row.kind !== "turnHeader") continue
        const matchesTrackedHeader =
          this.activeTurnHeaderRowId !== undefined
            ? this.activeTurnHeaderRowId === row.rowId
            : this.expectedSourceCommandId !== undefined &&
              str(row.raw, "sourceCommandId") === this.expectedSourceCommandId
        if (matchesTrackedHeader) {
          matchedHeader = row
        } else {
          const turnId = str(row.raw, "turnId")
          if (turnId !== undefined) nonTrackedTurnIds.add(turnId)
        }
      }
      if (matchedHeader !== undefined) {
        const outcome = this.foldTurnHeader(matchedHeader, updates, false)
        if (outcome.complete) {
          turnComplete = true
          this.activeWorksCount = 0
          this.activeItemIds.clear()
          if (outcome.failed) {
            turnFailed = true
            errorMessage = outcome.errorMessage
            errorData = outcome.errorData
          }
          if (outcome.cancelled) turnCancelled = true
        }
      }
      // Seed historical assistant/reasoning text from snapshot.rows.window so
      // a subsequent row.upserted on an older row (e.g. actions.canRetry
      // cleared when a new turn starts) does not re-emit the entire old text.
      const matchedTurnId = matchedHeader !== undefined ? str(matchedHeader.raw, "turnId") : undefined
      for (const row of windowRows) {
        const rowTurnId = str(row.raw, "turnId")
        const isHistorical =
          !this.foregroundTurnActive ||
          (matchedHeader !== undefined
            ? row.rowId < matchedHeader.rowId ||
              (rowTurnId !== undefined && matchedTurnId !== undefined && rowTurnId !== matchedTurnId)
            : this.activeTurnHeaderRowId !== undefined
              ? row.rowId < this.activeTurnHeaderRowId
              : (rowTurnId !== undefined && nonTrackedTurnIds.has(rowTurnId)) ||
                this.expectedSourceCommandId !== undefined)
        const lowerKind = row.kind.toLowerCase()
        if (isHistorical) {
          this.rowKind.set(row.rowId, row.kind)
          if (lowerKind.includes("assistant") || lowerKind.includes("reasoning") || lowerKind.includes("thought")) {
            const text = str(row.raw, "text") ?? ""
            const prev = this.rowText.get(row.rowId) ?? ""
            if (text.length > prev.length) {
              this.rowText.set(row.rowId, text)
            }
            const state = (str(row.raw, "state") ?? "").toLowerCase()
            if (
              state.includes("complete") ||
              state.includes("fail") ||
              state.includes("error") ||
              state.includes("interrupt") ||
              state.includes("cancel")
            ) {
              this.terminalRowStates.set(row.rowId, state)
            }
          }
        }
        // Reconcile stale active items if the snapshot shows them terminal.
        if (lowerKind === "subagent" || lowerKind === "toolcall" || lowerKind.includes("tool")) {
          const status = normalizeStatus(str(row.raw, "status") ?? str(row.raw, "state"))
          if (status === "completed" || status === "failed" || status === "cancelled") {
            this.activeItemIds.delete(row.rowId)
            this.runningSubagentRows.delete(row.rowId)
          }
        }
      }
      // Reconcile snapshot.control when an observed turn already settled in the
      // daemon (e.g. resync after a lost completion frame or runtime stop).
      const snapControl = recAt(envelope.snapshot, "control")
      if (snapControl !== undefined) {
        const snapPhase = str(snapControl, "phase")
        const snapLastError =
          snapControl["lastError"] !== undefined && snapControl["lastError"] !== null
            ? rec(snapControl["lastError"])
            : undefined
        const snapActiveWorks = arr(snapControl, "activeWorks")
        const snapSessionEnded = bool(snapControl, "sessionEnded")
        if (snapActiveWorks !== undefined) {
          this.activeWorksCount = snapActiveWorks.length
        }
        const hadObservedTurn = this.activeTurnHeaderRowId !== undefined || this.wakeTurnOpen
        if (snapLastError !== undefined && hadObservedTurn) {
          this.assistantStreamRowId = undefined
          this.flushPendingThought(updates)
          this.turnPhase = undefined
          this.turnHeaderState = undefined
          this.activeWorksCount = 0
          this.activeItemIds.clear()
          this.completeForegroundTurn()
          turnComplete = true
          turnFailed = true
          errorMessage = str(snapLastError, "message") ?? `Daemon error: ${str(snapLastError, "code") ?? "?"}`
          errorData = extractTurnErrorData(snapLastError, errorMessage)
        } else if (
          (snapPhase === "completedSuccess" ||
            snapPhase === "completedInterrupted" ||
            snapPhase === "error" ||
            snapPhase === "idle" ||
            snapSessionEnded === true) &&
          (snapActiveWorks === undefined || snapActiveWorks.length === 0) &&
          (snapshotPending === undefined || snapshotPending.length === 0)
        ) {
          this.turnPhase = undefined
          if (hadObservedTurn) {
            this.assistantStreamRowId = undefined
            this.flushPendingThought(updates)
            this.turnHeaderState = undefined
            this.activeWorksCount = 0
            this.activeItemIds.clear()
            this.completeForegroundTurn()
            turnComplete = true
            if (snapPhase === "error") {
              turnFailed = true
              errorMessage = "Turn execution failed in daemon"
            } else if (snapPhase === "completedInterrupted") {
              turnCancelled = true
            }
          }
        }
      }
    }

    const deltas = envelope?.deltas ?? []
    if (deltas.length === 0) {
      if (turnComplete && !turnFailed && !turnCancelled && this.runningBackgroundOtherWorks.size > 0) {
        this.emitPendingOtherWorkCards(updates)
      }

      return this.result(updates, {
        turnComplete,
        assistantSettled,
        turnFailed,
        turnCancelled,
        errorMessage,
        usage,
        pendingInteractions,
        newChildren,
        settledChildren
      })
    }

    // Pre-register row kinds across the batch and detect whether a new
    // foreground turn (and specifically a daemon-initiated wake turn, without
    // userInput) opens here. Simulating foreground activity across the batch
    // avoids treating mid-turn upserts of the active turnHeader as a wake turn.
    let batchStartsTurn = false
    let batchOpensWakeTurn = false
    let sawUserInput = false
    let simActive = this.foregroundTurnActive
    let simHeaderRowId = this.activeTurnHeaderRowId
    const deliveredInBatch = new Set<string>()
    for (const delta of deltas) {
      const d = rec(delta)
      if (str(d, "op") === "state.updated") {
        const control = readPatch(delta)?.control
        const phase = str(control, "phase")
        const stopState = str(control, "stopState")
        const sessionEnded = bool(control, "sessionEnded")
        const activeWorks = control?.["activeWorks"]
        const activeCount = Array.isArray(activeWorks) ? activeWorks.length : undefined
        if (activeCount !== undefined && activeCount > 0) {
          simActive = true
        }
        if (
          (control !== undefined && control["lastError"] !== undefined && control["lastError"] !== null) ||
          phase === "completedSuccess" ||
          phase === "completedInterrupted" ||
          phase === "error" ||
          stopState === "stopping" ||
          (sessionEnded === true && (activeCount ?? this.activeWorksCount) === 0)
        ) {
          simActive = false
          simHeaderRowId = undefined
        } else if (phase === "running" || phase === "prewarming") {
          batchStartsTurn = true
          if (!simActive) batchOpensWakeTurn = true
          simActive = true
        }
      }
      const row = readRow(recAt(d, "row"))
      if (row !== undefined) {
        this.rowKind.set(row.rowId, row.kind)
        this.rememberRowEntity(row)
        if (row.kind === "turnHeader") {
          const state = (str(row.raw, "state") ?? "").toLowerCase()
          if (
            state.includes("fail") ||
            state.includes("error") ||
            state.includes("interrupt") ||
            state.includes("cancel") ||
            state.includes("complete") ||
            state.includes("success") ||
            state.includes("done")
          ) {
            simActive = false
            simHeaderRowId = undefined
          } else if (state.includes("running") || state.includes("start")) {
            batchStartsTurn = true
            if (!simActive || (simHeaderRowId !== undefined && row.rowId !== simHeaderRowId)) {
              batchOpensWakeTurn = true
            }
            simActive = true
            simHeaderRowId = row.rowId
          }
        }
        if (row.kind === "userInput" && str(row.raw, "origin") !== "backgroundResult") {
          sawUserInput = true
        }
      }
    }
    if (sawUserInput) {
      this.wakeTurnOpen = false
    }
    const wakeDeliveryBatch = batchOpensWakeTurn && !sawUserInput

    for (const delta of deltas) {
      const op = str(rec(delta), "op")

      if (op === "state.updated") {
        const patch = readPatch(delta)
        if (patch === undefined) continue
        this.updateBackgroundWorks(patch.backgroundWorks, wakeDeliveryBatch, deliveredInBatch, updates, false)
        const control = patch.control

        const lastError =
          control !== undefined && control["lastError"] !== undefined && control["lastError"] !== null
            ? rec(control["lastError"])
            : undefined
        if (lastError !== undefined) {
          this.assistantStreamRowId = undefined
          this.flushPendingThought(updates)
          turnComplete = true
          turnFailed = true
          this.turnPhase = undefined
          this.activeWorksCount = 0
          this.pendingInteractionsCount = 0
          this.completeForegroundTurn()
          errorMessage = str(lastError, "message") ?? `Daemon error: ${str(lastError, "code") ?? "?"}`
          errorData = extractTurnErrorData(lastError, errorMessage)
        }

        const activeWorks = control?.["activeWorks"]
        if (activeWorks !== undefined) {
          this.activeWorksCount = Array.isArray(activeWorks) ? activeWorks.length : 0
          if (this.activeWorksCount > 0) this.foregroundTurnActive = true
        }

        const patchPending = patch.pendingInteractions
        if (patchPending !== undefined) {
          this.pendingInteractionsCount = patchPending.length
          for (const item of patchPending) {
            const interaction = readPendingInteraction(item)
            if (interaction !== undefined) pendingInteractions.push(interaction)
          }
        }

        const phase = control !== undefined ? str(control, "phase") : undefined
        if (phase !== undefined) {
          this.turnPhase = phase
          if (phase === "completedSuccess") {
            this.assistantStreamRowId = undefined
            this.flushPendingThought(updates)
            turnComplete = true
            this.turnPhase = undefined
            this.turnHeaderState = undefined
            this.activeWorksCount = 0
            this.pendingInteractionsCount = 0
            this.completeForegroundTurn()
          } else if (phase === "completedInterrupted") {
            this.assistantStreamRowId = undefined
            this.flushPendingThought(updates)
            turnComplete = true
            turnCancelled = true
            this.turnPhase = undefined
            this.turnHeaderState = undefined
            this.activeWorksCount = 0
            this.pendingInteractionsCount = 0
            this.completeForegroundTurn()
          } else if (phase === "error") {
            this.assistantStreamRowId = undefined
            this.flushPendingThought(updates)
            turnComplete = true
            turnFailed = true
            this.turnPhase = undefined
            this.turnHeaderState = undefined
            this.activeWorksCount = 0
            this.pendingInteractionsCount = 0
            this.completeForegroundTurn()
            const phaseLastError = control !== undefined ? recAt(control, "lastError") : undefined
            errorMessage = str(phaseLastError, "message") ?? "Turn execution failed in daemon"
            errorData = extractTurnErrorData(phaseLastError, errorMessage) ?? errorData
          } else if (phase === "running" || phase === "prewarming") {
            supersedeTerminalFlags()
            const wasActive = this.foregroundTurnActive
            this.turnPhase = "running"
            this.foregroundTurnActive = true
            if (!sawUserInput && !wasActive) {
              this.wakeTurnOpen = true
            }
          }
        }

        const stopState = control !== undefined ? str(control, "stopState") : undefined
        const sessionEnded = control !== undefined ? bool(control, "sessionEnded") : undefined
        if (stopState === "stopping" || (sessionEnded === true && this.activeWorksCount === 0)) {
          turnComplete = true
          this.turnPhase = undefined
          this.turnHeaderState = undefined
          this.activeWorksCount = 0
          this.completeForegroundTurn()
        }

        if (patch.usage !== undefined) {
          const contextWindow = recAt(patch.usage, "contextWindow")
          const used = num(contextWindow, "usedTokens")
          const size = num(contextWindow, "maxTokens")
          if (used !== undefined && size !== undefined && size > 0) {
            updates.push({ sessionUpdate: "usage_update", used, size })
          }
          const cum = recAt(patch.usage, "cumulative")
          if (cum !== undefined) {
            const inTok = num(cum, "inputTokens") ?? 0
            const outTok = num(cum, "outputTokens") ?? 0
            usage = {
              totalTokens: inTok + outTok,
              inputTokens: inTok,
              outputTokens: outTok,
              cachedReadTokens: num(cum, "cacheReadTokens") ?? 0,
              cachedWriteTokens: num(cum, "cacheWriteTokens") ?? 0
            }
          }
        }
        continue
      }

      if (op === "row.delta") {
        const d = rec(delta)
        const rowId = num(d, "rowId") ?? -1
        const appendText = str(d, "append") ?? ""
        const path = str(d, "path") ?? "text"
        if (appendText.length > 0) {
          const kind = (this.rowKind.get(rowId) ?? "").toLowerCase()
          const isTool = kind === "toolcall" || kind.includes("tool")
          if (isTool) {
            if (path === "output.text" || path.includes("output")) {
              const prev = this.toolOutput.get(rowId) ?? ""
              const accumulated = prev + appendText
              this.toolOutput.set(rowId, accumulated)
              const toolInfo = this.rowTool.get(rowId)
              if (toolInfo !== undefined) {
                updates.push({
                  sessionUpdate: "tool_call_update",
                  toolCallId: toolInfo.toolCallId,
                  title: toolInfo.title,
                  name: toolInfo.name,
                  kind: toolInfo.kind,
                  status: "in_progress",
                  rawOutput: { text: accumulated },
                  content: [{ type: "content", content: { type: "text", text: accumulated } }],
                  ...(toolInfo.meta !== undefined ? { _meta: toolInfo.meta } : {})
                })
              }
            }
          } else {
            const prev = this.rowText.get(rowId) ?? ""
            this.rowText.set(rowId, prev + appendText)
            const isThought = kind.includes("reasoning") || kind.includes("thought")
            const isSubagent = kind === "subagent"
            if (!isSubagent) {
              if (isThought && this.assistantStreamRowId !== undefined) {
                // Assistant text is streaming — hold the suffix back so the
                // Client's assistant segment stays unbroken (see the class
                // comment). Flush early when a burst grows past the cap so a
                // long mid-answer thinking stretch still surfaces promptly.
                const buffered = (this.pendingThought.get(rowId) ?? "") + appendText
                this.pendingThought.set(rowId, buffered)
                if (buffered.length >= FrameTranslator.THOUGHT_DEFER_CAP) {
                  this.flushPendingThought(updates)
                }
              } else {
                if (!isThought && kind.includes("assistant") && this.assistantStreamRowId !== rowId) {
                  // Same boundary rule as the upsert path: a new assistant
                  // row releases the previous step's deferred reasoning.
                  this.flushPendingThought(updates)
                  this.assistantStreamRowId = rowId
                }
                this.pushTextChunk(
                  updates,
                  isThought ? "agent_thought_chunk" : "agent_message_chunk",
                  appendText,
                  rowId
                )
              }
            } else if (path === "summaryText") {
              // summaryText streams as a row path (streamablePathSchema,
              // server-core.js 3.19.0:4377) — surface it on the card as it
              // arrives instead of waiting for the next full row upsert.
              const toolInfo = this.rowTool.get(rowId)
              if (toolInfo !== undefined) {
                updates.push({
                  sessionUpdate: "tool_call_update",
                  toolCallId: toolInfo.toolCallId,
                  title: toolInfo.title,
                  name: "subagent",
                  kind: "other",
                  status: "in_progress",
                  content: [{ type: "content", content: { type: "text", text: prev + appendText } }]
                })
              }
            }
          }
        }
        continue
      }

      if (op !== "row.appended" && op !== "row.upserted" && op !== "row.updated") {
        const key = String(op ?? "unknown")
        this.unknownOps.set(key, (this.unknownOps.get(key) ?? 0) + 1)
        continue
      }

      const row = readRow(recAt(rec(delta), "row"))
      if (row === undefined) continue
      const rowId = row.rowId
      const kind = row.kind
      this.rowKind.set(rowId, kind)
      this.rememberRowEntity(row)

      if (kind === "turnHeader") {
        const outcome = this.foldTurnHeader(row, updates, sawUserInput)
        if (outcome.running) supersedeTerminalFlags()
        if (outcome.complete) {
          turnComplete = true
          if (outcome.failed) {
            turnFailed = true
            errorMessage = outcome.errorMessage
            errorData = outcome.errorData
          }
          if (outcome.cancelled) turnCancelled = true
        }
        continue
      }
      if (kind === "userInput") {
        if (str(row.raw, "origin") === "backgroundResult") {
          const originMeta = recAt(row.raw, "originMeta")
          const workId = str(originMeta, "workId")
          if (workId !== undefined && this.undeliveredOtherWorks.delete(workId)) {
            this.deliveredInCurrentTurn = true
          } else if (this.undeliveredOtherWorks.size > 0) {
            this.undeliveredOtherWorks.clear()
            this.deliveredInCurrentTurn = true
          }
        }
        continue
      }
      if (kind === "meta") continue

      if (kind === "timelineMarker") {
        const marker = recAt(row.raw, "marker")
        if (marker !== undefined && str(marker, "type") === "compact") {
          const compactionId = str(row.raw, "entityId") ?? `compact_${rowId}`
          const rawStatus = (str(marker, "status") ?? "running").toLowerCase()
          const status =
            rawStatus === "success" || rawStatus === "completed" || rawStatus === "noop"
              ? "completed"
              : rawStatus === "failed" || rawStatus === "error"
                ? "failed"
                : rawStatus === "cancelled" || rawStatus === "canceled" || rawStatus === "interrupted"
                  ? "cancelled"
                  : "in_progress"
          const origin = str(marker, "origin")
          const tokensBefore = num(marker, "tokensBefore")
          const tokensAfter = num(marker, "tokensAfter")
          const zcodeMeta: Record<string, unknown> = {
            ...(origin !== undefined ? { origin } : {}),
            ...(tokensBefore !== undefined ? { tokensBefore } : {}),
            ...(tokensAfter !== undefined ? { tokensAfter } : {}),
            ...(rawStatus === "noop" ? { noop: true } : {})
          }
          const meta = Object.keys(zcodeMeta).length > 0 ? { zcode: zcodeMeta } : undefined
          const error = status === "failed" ? (str(marker, "error") ?? "Context compaction failed") : undefined
          const summary =
            status === "completed"
              ? [
                  {
                    type: "text",
                    text:
                      rawStatus === "noop"
                        ? "Context is already compact."
                        : tokensBefore !== undefined && tokensAfter !== undefined
                          ? `Compacted context from ${tokensBefore.toLocaleString("en-US")} to ${tokensAfter.toLocaleString("en-US")} tokens.`
                          : "Context compacted."
                  }
                ]
              : undefined
          updates.push({
            sessionUpdate: "compaction_update",
            compactionId,
            status,
            ...(summary !== undefined ? { summary } : {}),
            ...(error !== undefined ? { error } : {}),
            ...(meta !== undefined ? { _meta: meta } : {})
          })
        }
        continue
      }

      if (kind === "usage") {
        const used = num(row.raw, "contextUsed")
        const size = num(row.raw, "contextWindow")
        if (used !== undefined && size !== undefined && size > 0) {
          updates.push({ sessionUpdate: "usage_update", used, size })
        }
        const totalTokens = num(row.raw, "totalTokens")
        const inputTokens = num(row.raw, "inputTokens")
        if (totalTokens !== undefined || inputTokens !== undefined) {
          const inTok = inputTokens ?? 0
          const outTok = num(row.raw, "outputTokens") ?? 0
          usage = {
            totalTokens: totalTokens ?? inTok + outTok,
            inputTokens: inTok,
            outputTokens: outTok,
            cachedReadTokens: num(row.raw, "cacheReadTokens") ?? 0,
            cachedWriteTokens: num(row.raw, "cacheWriteTokens") ?? 0
          }
        }
        continue
      }

      if (kind.includes("assistant") || kind.includes("reasoning") || kind.includes("thought")) {
        const text = str(row.raw, "text") ?? ""
        const prev = this.rowText.get(rowId) ?? ""
        const isAssistant = kind.includes("assistant")
        const grew = text.length > prev.length
        if (grew) {
          const suffix = text.slice(prev.length)
          this.rowText.set(rowId, text)
          this.terminalRowStates.delete(rowId)
          if (isAssistant) {
            // A new assistant rowId means the previous step is done — flush
            // its deferred reasoning before the new step's first chunk so
            // thought/text order stays readable.
            if (this.assistantStreamRowId !== rowId) {
              this.flushPendingThought(updates)
              this.assistantStreamRowId = rowId
            }
            this.pushTextChunk(updates, "agent_message_chunk", suffix, rowId)
          } else if (this.assistantStreamRowId !== undefined) {
            // Mid-text reasoning: defer (see the class comment).
            const buffered = (this.pendingThought.get(rowId) ?? "") + suffix
            this.pendingThought.set(rowId, buffered)
            if (buffered.length >= FrameTranslator.THOUGHT_DEFER_CAP) {
              this.flushPendingThought(updates)
            }
          } else {
            this.pushTextChunk(updates, "agent_thought_chunk", suffix, rowId)
          }
        }
        const state = (str(row.raw, "state") ?? "").toLowerCase()
        if (grew || this.terminalRowStates.get(rowId) !== state) {
          if (state.includes("fail") || state.includes("error")) {
            if (isAssistant) this.assistantStreamRowId = undefined
            this.flushPendingThought(updates)
            turnComplete = true
            turnFailed = true
            const err = recAt(row.raw, "error")
            errorMessage = str(err, "message") ?? "Assistant generation failed"
            errorData = extractTurnErrorData(err, errorMessage)
          } else if (state.includes("complete") && isAssistant) {
            assistantSettled = true
            // The step's text is done — let any mid-text thinking surface now.
            this.assistantStreamRowId = undefined
            this.flushPendingThought(updates)
          }
        }
        continue
      }

      if (kind.toLowerCase().includes("error") || kind.toLowerCase().includes("fail")) {
        turnComplete = true
        turnFailed = true
        const err = recAt(row.raw, "error")
        errorMessage = str(err, "message") ?? str(row.raw, "message") ?? str(row.raw, "text") ?? "Turn error"
        errorData = extractTurnErrorData(err, errorMessage)
        continue
      }

      if (kind === "subagent") {
        const status = normalizeStatus(str(row.raw, "status"))
        const existing = this.rowTool.get(rowId)
        const subType = str(row.raw, "subagentType") ?? "general"
        const title = str(row.raw, "title") ?? `Subagent: ${subType}`
        const summary = str(row.raw, "summaryText")?.trim()
        // Seed the summary buffer so streaming summaryText deltas (see the
        // row.delta handler) append onto the latest known summary instead of
        // starting from an empty string.
        const rawSummary = str(row.raw, "summaryText")
        if (rawSummary !== undefined) this.rowText.set(rowId, rawSummary)
        const content: ToolCallContentItem[] | undefined = summary
          ? [{ type: "content", content: { type: "text", text: summary } }]
          : undefined
        const workId = str(row.raw, "workId")
        const isBackgrounded = bool(row.raw, "backgrounded") === true
        const meta = isBackgrounded ? { backgrounded: true, ...(workId !== undefined ? { workId } : {}) } : undefined

        const parentToolCallId = str(row.raw, "parentToolCallId")
        const toolCallId =
          existing?.toolCallId ?? parentToolCallId ?? (workId !== undefined ? `sub_${workId}` : `sub_${rowId}`)
        const rawChildSessionId = str(row.raw, "childSessionId")
        for (const key of [workId, rawChildSessionId]) {
          if (key === undefined || key === "") continue
          this.workToTool.set(key, toolCallId)
          // Re-key a pending undelivered marker onto the now-known toolCallId so
          // delivery matching can see it, preserving its original armed epoch.
          const armedAt = this.undeliveredSubagentKeys.get(key)
          if (armedAt !== undefined) {
            this.undeliveredSubagentKeys.delete(key)
            if (!this.deliveredSubagentTools.has(toolCallId)) {
              this.undeliveredSubagentKeys.set(toolCallId, armedAt)
            }
          }
        }

        const prevRunningEntry = this.runningSubagentRows.get(rowId)
        const backgrounded = isBackgrounded || prevRunningEntry?.backgrounded === true
        if (backgrounded) {
          this.backgroundedSubagentKeys.add(toolCallId)
        }
        if (status === "in_progress" || status === "pending") {
          this.activeItemIds.add(rowId)
          this.runningSubagentRows.set(rowId, {
            toolCallId,
            backgrounded,
            ...(workId !== undefined
              ? { workId }
              : prevRunningEntry?.workId !== undefined
                ? { workId: prevRunningEntry.workId }
                : {})
          })
        } else {
          this.activeItemIds.delete(rowId)
          this.runningSubagentRows.delete(rowId)
          const settledWorkId = workId ?? prevRunningEntry?.workId
          if (settledWorkId !== undefined) this.runningBackgroundSubagentWorks.delete(settledWorkId)
          if (backgrounded && prevRunningEntry !== undefined) {
            if (
              !this.deliveredSubagentTools.has(toolCallId) &&
              !deliveredInBatch.has(toolCallId) &&
              !wakeDeliveryBatch
            ) {
              this.undeliveredSubagentKeys.set(toolCallId, this.stalledTurnCompletions)
            } else {
              this.undeliveredSubagentKeys.delete(toolCallId)
            }
            this.deliveredSubagentTools.delete(toolCallId)
          }
        }

        // Drill-down contract (see child fields above): the row carries the
        // child conversation id once the daemon knows it — surface it so the
        // caller subscribes conversation/<childSessionId> and folds child
        // frames into this card. Fall back to toolChild for cross-filled bindings.
        const childSessionId =
          rawChildSessionId !== undefined && rawChildSessionId !== ""
            ? rawChildSessionId
            : this.toolChild.get(toolCallId)
        if (childSessionId !== undefined && childSessionId !== "") {
          if ((status === "in_progress" || status === "pending") && this.childSettled.has(childSessionId)) {
            // A previously settled subagent was resumed (SendMessage) — reopen
            // its child subscription so resumed child frames stream onto the card.
            this.childSettled.delete(childSessionId)
            this.childTool.set(childSessionId, toolCallId)
            this.toolChild.set(toolCallId, childSessionId)
            this.childTitle.set(childSessionId, title)
            newChildren.push(childSessionId)
          } else if (!this.childTool.has(childSessionId)) {
            this.childTool.set(childSessionId, toolCallId)
            this.toolChild.set(toolCallId, childSessionId)
            this.childTitle.set(childSessionId, title)
            if (!this.childSettled.has(childSessionId)) newChildren.push(childSessionId)
          }
        }
        let settlingChildOutput: string | undefined
        if (
          (status === "completed" || status === "failed") &&
          childSessionId !== undefined &&
          this.childTool.has(childSessionId) &&
          !this.childSettled.has(childSessionId)
        ) {
          this.childSettled.add(childSessionId)
          // Carry the streamed child activity through the completing update —
          // otherwise the live transcript vanishes from the card on settle and
          // only the summary remains (seen live in probe-subagents.mjs).
          settlingChildOutput = this.childOutput.get(childSessionId)
          this.childOutput.delete(childSessionId)
          settledChildren.push(childSessionId)
        }
        const childRawOutput =
          settlingChildOutput !== undefined && settlingChildOutput.length > 0
            ? { rawOutput: { text: settlingChildOutput } }
            : {}

        if (existing === undefined) {
          this.rowTool.set(rowId, {
            toolCallId,
            title,
            name: "subagent",
            kind: "other",
            ...(meta !== undefined ? { meta } : {})
          })
          updates.push({
            sessionUpdate: "tool_call",
            toolCallId,
            title,
            name: "subagent",
            kind: "other",
            status,
            ...(content !== undefined ? { content } : {}),
            ...childRawOutput,
            ...(meta !== undefined ? { _meta: meta } : {})
          })
        } else {
          if (meta !== undefined) existing.meta = meta
          updates.push({
            sessionUpdate: "tool_call_update",
            toolCallId: existing.toolCallId,
            title,
            name: "subagent",
            kind: "other",
            status,
            ...(content !== undefined ? { content } : {}),
            ...childRawOutput,
            ...(meta !== undefined ? { _meta: meta } : {})
          })
        }
        continue
      }

      if (kind === "toolCall" || kind.includes("tool") || kind.includes("Tool")) {
        const tool = readToolRow(row)
        const rawStatus = tool.status ?? tool.state
        const isApproval = rawStatus === "pendingApproval" || tool.approvalInteractionId !== undefined
        const status = isApproval ? "pending" : normalizeStatus(rawStatus)
        if (status === "in_progress" || status === "pending") {
          this.activeItemIds.add(rowId)
        } else {
          this.activeItemIds.delete(rowId)
        }
        const kindCls = classifyToolKind(tool.toolName)

        let rawInput: unknown = tool.input
        if (rawInput === undefined && typeof tool.inputText === "string" && tool.inputText.trim() !== "") {
          try {
            rawInput = JSON.parse(tool.inputText)
          } catch {
            if (kindCls === "execute") {
              rawInput = { command: tool.inputText }
            }
          }
        }

        if (tool.approvalInteractionId !== undefined) {
          const toolNameStr = tool.toolName ?? tool.name ?? ""
          const isAskUserQuestion = toolNameStr === "AskUserQuestion" || toolNameStr === "ExitPlanMode"
          const inputRecord = rec(rawInput)
          const questionsFromInput = arr(inputRecord, "questions") as PendingInteractionQuestion[] | undefined

          const interactionItem: PendingInteraction = {
            interactionId: tool.approvalInteractionId,
            kind: isAskUserQuestion ? "userInput" : "permission",
            anchorRowId: rowId >= 0 ? rowId : null,
            payload: {
              kind: isAskUserQuestion ? "userInput" : "permission",
              toolCallId: tool.toolCallId ?? (rowId >= 0 ? `tool_${rowId}` : undefined),
              toolName: toolNameStr,
              summary: tool.title,
              input: rawInput,
              ...(questionsFromInput !== undefined ? { questions: questionsFromInput } : {})
            }
          }
          const existingIdx = pendingInteractions.findIndex((p) => p.interactionId === tool.approvalInteractionId)
          const existingInteraction = existingIdx >= 0 ? pendingInteractions[existingIdx] : undefined
          if (existingInteraction !== undefined) {
            pendingInteractions[existingIdx] = {
              ...interactionItem,
              ...existingInteraction,
              payload: {
                ...interactionItem.payload,
                ...existingInteraction.payload,
                ...(questionsFromInput !== undefined && existingInteraction.payload?.questions === undefined
                  ? { questions: questionsFromInput }
                  : {})
              }
            }
          } else {
            pendingInteractions.push(interactionItem)
          }
          this.pendingInteractionsCount = Math.max(this.pendingInteractionsCount, pendingInteractions.length)
        }

        const inputRecord = rec(rawInput)
        const commandVal =
          typeof inputRecord?.["command"] === "string"
            ? (inputRecord["command"] as string)
            : typeof inputRecord?.["cmd"] === "string"
              ? (inputRecord["cmd"] as string)
              : undefined

        const pathVal =
          typeof inputRecord?.["path"] === "string"
            ? (inputRecord["path"] as string)
            : typeof inputRecord?.["filePath"] === "string"
              ? (inputRecord["filePath"] as string)
              : typeof inputRecord?.["file"] === "string"
                ? (inputRecord["file"] as string)
                : undefined

        let title: string
        if (commandVal !== undefined) {
          title = tool.backgrounded === true ? `[Background] ${commandVal}` : commandVal
        } else if (pathVal !== undefined) {
          title = `${tool.toolName ?? "File"}: ${pathVal}`
        } else if (typeof tool.title === "string" && tool.title.trim() !== "") {
          title = tool.title
        } else if (typeof inputRecord?.["description"] === "string") {
          title = inputRecord["description"] as string
        } else {
          title = tool.toolName ?? tool.name ?? kind
        }

        const name = tool.toolName ?? tool.name ?? (kindCls === "execute" ? "bash" : undefined)
        const streamedOutput = this.toolOutput.get(rowId)
        const rawOutput =
          tool.rawOutput ??
          (streamedOutput !== undefined ? { text: streamedOutput } : undefined) ??
          tool.outputPreview ??
          (tool.error !== undefined ? { error: tool.error } : undefined)
        const outputText =
          (typeof tool.rawOutput === "string" ? tool.rawOutput : undefined) ??
          tool.output?.["text"] ??
          streamedOutput ??
          str(tool.outputPreview, "fullText") ??
          str(tool.outputPreview, "text") ??
          tool.progressPreviewLine ??
          tool.error?.["message"] ??
          extractFallbackOutputText(tool.output)
        const content: ToolCallContentItem[] | undefined =
          typeof outputText === "string" && outputText.length > 0
            ? [{ type: "content", content: { type: "text", text: outputText } }]
            : undefined
        const locations = pathVal !== undefined ? [{ path: pathVal }] : undefined
        const meta =
          tool.backgrounded === true
            ? { backgrounded: true, ...(tool.workId !== undefined ? { workId: tool.workId } : {}) }
            : undefined

        let toolInfo = this.rowTool.get(rowId)
        const resolvedToolCallId = toolInfo?.toolCallId ?? tool.toolCallId
        const isTrackedBackgroundSubagent =
          resolvedToolCallId !== undefined &&
          (this.hasRunningSubagentForTool(resolvedToolCallId) ||
            this.undeliveredSubagentKeys.has(resolvedToolCallId) ||
            this.backgroundedSubagentKeys.has(resolvedToolCallId))
        if (
          (this.wakeTurnOpen || wakeDeliveryBatch) &&
          !isTrackedBackgroundSubagent &&
          this.undeliveredOtherWorks.size > 0
        ) {
          // A wake Turn for a background bash/workflow task updates its toolCall row
          // via applyBackgroundTaskNotificationBlock without carrying workId.
          this.undeliveredOtherWorks.clear()
          this.deliveredInCurrentTurn = true
        }
        if (resolvedToolCallId !== undefined && isTrackedBackgroundSubagent) {
          if (this.wakeTurnOpen || wakeDeliveryBatch) {
            // Wake turn delivery: mark this subagent delivered so its
            // SubagentStopped row does not re-arm it, while keeping any other
            // queued subagents in undeliveredSubagentKeys.
            deliveredInBatch.add(resolvedToolCallId)
            this.deliveredInCurrentTurn = true
            this.deliveredSubagentTools.add(resolvedToolCallId)
            this.undeliveredSubagentKeys.delete(resolvedToolCallId)
          }
          if (status === "completed" && this.hasRunningSubagentForTool(resolvedToolCallId)) {
            // A background Agent/Task toolCall finishes immediately with an
            // async launch ACK ("Async agent launched successfully…") while its
            // paired subagent row stays running on the same toolCallId. Do not
            // overwrite the live card with completed + internal launch metadata;
            // the subagent row owns completion when the child finishes.
            continue
          }
        }
        if (toolInfo === undefined) {
          const toolCallId =
            tool.toolCallId ?? (rowId >= 0 ? `tool_${rowId}` : `tool_${crypto.randomUUID().slice(0, 8)}`)
          toolInfo = { toolCallId, title, name, kind: kindCls, ...(meta !== undefined ? { meta } : {}) }
          this.rowTool.set(rowId, toolInfo)
          updates.push({
            sessionUpdate: "tool_call",
            toolCallId,
            title,
            ...(name !== undefined ? { name } : {}),
            kind: kindCls,
            status,
            ...(rawInput !== undefined ? { rawInput } : {}),
            ...(rawOutput !== undefined ? { rawOutput } : {}),
            ...(content !== undefined ? { content } : {}),
            ...(locations !== undefined ? { locations } : {}),
            ...(meta !== undefined ? { _meta: meta } : {})
          })
        } else {
          if (title) toolInfo.title = title
          if (name) toolInfo.name = name
          if (meta !== undefined) toolInfo.meta = meta
          updates.push({
            sessionUpdate: "tool_call_update",
            toolCallId: toolInfo.toolCallId,
            title,
            ...(name !== undefined ? { name } : {}),
            kind: kindCls,
            status,
            ...(rawInput !== undefined ? { rawInput } : {}),
            ...(rawOutput !== undefined ? { rawOutput } : {}),
            ...(content !== undefined ? { content } : {}),
            ...(locations !== undefined ? { locations } : {}),
            ...(meta !== undefined ? { _meta: meta } : {})
          })
        }
        continue
      }

      const key = kind
      this.unknownKinds.set(key, (this.unknownKinds.get(key) ?? 0) + 1)
      if (this.debug) {
        this.log(`[translate] unknown row kind=${key} op=${op}:`, JSON.stringify(row.raw).slice(0, 300))
      }
    }

    if (batchStartsTurn && sawUserInput && deliveredInBatch.size === 0) {
      // A fresh user-prompt Turn opened without per-tool
      // applyBackgroundTaskNotification rows: anything still queued undelivered
      // is stale (the bridge's own startTurn clears; foreign prompts clear
      // here). A wake Turn without upserts must not clear — its markers are
      // what keep the prompt open for the subagent still owed a delivery.
      this.undeliveredSubagentKeys.clear()
      this.undeliveredOtherWorks.clear()
    }

    if (turnComplete && !turnFailed && !turnCancelled && this.runningBackgroundOtherWorks.size > 0) {
      this.emitPendingOtherWorkCards(updates)
    }

    return this.result(updates, {
      turnComplete,
      assistantSettled,
      turnFailed,
      turnCancelled,
      errorMessage,
      errorData,
      usage,
      pendingInteractions,
      newChildren,
      settledChildren
    })
  }

  private result(
    updates: AcpUpdate[],
    parts: {
      turnComplete: boolean
      assistantSettled: boolean
      turnFailed: boolean
      turnCancelled: boolean
      errorMessage?: string
      errorData?: TurnErrorData
      usage?: TurnUsage
      pendingInteractions: PendingInteraction[]
      newChildren?: string[]
      settledChildren?: string[]
    }
  ): FoldResult {
    return {
      updates,
      turnComplete: parts.turnComplete,
      assistantSettled: parts.assistantSettled,
      hasActiveWork: this.hasActiveWork(),
      turnFailed: parts.turnFailed,
      turnCancelled: parts.turnCancelled,
      ...(parts.errorMessage !== undefined ? { errorMessage: parts.errorMessage } : {}),
      ...(parts.errorData !== undefined ? { errorData: parts.errorData } : {}),
      ...(parts.usage !== undefined ? { usage: parts.usage } : {}),
      ...(parts.pendingInteractions.length > 0 ? { pendingInteractions: parts.pendingInteractions } : {}),
      ...((parts.newChildren?.length ?? 0) > 0 ? { newChildren: parts.newChildren } : {}),
      ...((parts.settledChildren?.length ?? 0) > 0 ? { settledChildren: parts.settledChildren } : {})
    }
  }
}

const readPendingInteraction = (value: unknown): PendingInteraction | undefined => {
  const r = rec(value)
  if (str(r, "interactionId") === undefined) return undefined
  // Raw passthrough (parity): snapshot interactions flow through verbatim —
  // downstream consumers re-read optional fields off the original payload.
  return value as PendingInteraction
}
