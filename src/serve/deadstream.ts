/**
 * Dead-stream probe — reads the daemon's conversation store to detect a Turn
 * whose final model response was cut mid-generation and yet persisted as a
 * success.
 *
 * The failure this catches (live incident, 30 พ.ย. 2026, daemon session
 * sess_ef2a9eb8 turn at 06:53:09Z, and again on 25/28 พ.ย.): the provider
 * stream dies after partial content and the AI SDK ends it with
 * `finishReason: "other"` — no finish part, no usage (all token counts 0),
 * `rawFinishReason: null`. The daemon's own recovery
 * (zcode source `runtime/methods/turn-output-token-continuation.ts`) only
 * continues on `finishReason === "length"` or a raw `max_tokens`-family
 * reason, so a dead stream falls through every guard — `suspicious_empty`
 * only fires for EMPTY responses — and the truncated text is persisted as a
 * completed step. Turn ends cleanly; the Client shows a cut-off answer.
 *
 * The wire cannot tell the Bridge anything: an `assistantText` row carries
 * only `state` (`streaming|complete|interrupted|failed`, zcode-protocol-v4
 * `rows.ts`) and a dead stream lands on `complete` like a healthy one. The
 * store is the only witness: the persisted message carries `finish`
 * (`"stop"`, `"tool-calls"`, `"length"`, `"other"`, …).
 *
 * Provenance — daemon storage protocol, observed in the live
 * `cli/db/db.sqlite` (runtime 4.0.0, journal_mode = wal) on 2026-11-30:
 *
 *   CREATE TABLE message (
 *     id text primary key, session_id text not null,
 *     time_created integer not null, time_updated integer not null,
 *     data text not null,   -- compact JSON
 *     sequence integer)
 *
 *   An assistant message's `data` is `{role:"assistant", time:{created,
 *   completed}, finish, tokens:{…}, …}`. A dead stream's row has
 *   `finish: "other"` and `time.completed` set — the daemon did finalize it.
 *
 * Scope note: this probes only the LAST completed assistant message of the
 * session. A stream cut mid-turn (an earlier step of several, followed by
 * more steps) persists the same `finish: "other"` on that earlier message,
 * but the turn kept going, and continuing after the fact would duplicate
 * work the later steps already did — so those are deliberately left alone.
 */
import { Context, Effect, Exit, Layer, Option, Schema } from "effect"
import { FileSystem } from "effect/FileSystem"
import path from "node:path"
import { RecoveryError } from "../errors.ts"
import { dataRoot } from "./daemon.ts"
import { Sqlite, type SqliteConnection } from "./sqlite.ts"

/** A Turn whose final assistant message was persisted with `finish: "other"`. */
export interface DeadStreamCut {
  readonly messageId: string
  readonly finish: string
  /** Characters of the last persisted text part — for the log line only. */
  readonly textLength: number
}

export const defaultDbPath = (): string => path.join(dataRoot(), ".zcode", "cli", "db", "db.sqlite")

/** Identical contention bound to the orphan-part heal (see serve/recovery.ts). */
export const PROBE_BUSY_TIMEOUT_MS = 100

/** The fields of a stored assistant message this probe reads. */
const StoredAssistantMessage = Schema.Struct({
  role: Schema.Literal("assistant"),
  finish: Schema.String,
  time: Schema.Struct({ completed: Schema.Finite })
})
type StoredAssistantMessage = typeof StoredAssistantMessage.Type
const decodeStoredAssistantMessage = Schema.decodeUnknownOption(StoredAssistantMessage)

/**
 * The session's last completed assistant message, newest first. `json_valid`
 * keeps `json_extract` off malformed documents (whole-query rejection — same
 * guard as the heal's candidate query); `rowid` breaks time_created ties by
 * insertion order.
 */
const selectLastAssistant = (sessionId: string): { sql: string; params: Array<string | number> } => ({
  sql: `
    SELECT id, data FROM message
    WHERE session_id = ?
      AND CASE WHEN json_valid(data) THEN json_extract(data, '$.role') END = 'assistant'
      AND CASE WHEN json_valid(data) THEN json_extract(data, '$.time.completed') END IS NOT NULL
    ORDER BY time_created DESC, rowid DESC
    LIMIT 1
  `,
  params: [sessionId]
})

/** Length of the message's last persisted text part (0 when none — tool-only steps). */
const selectLastTextLength = (messageId: string): { sql: string; params: Array<string | number> } => ({
  sql: `
    SELECT data FROM part
    WHERE message_id = ?
      AND CASE WHEN json_valid(data) THEN json_extract(data, '$.type') END = 'text'
    ORDER BY sequence DESC, rowid DESC
    LIMIT 1
  `,
  params: [messageId]
})

const probe = (db: SqliteConnection, sessionId: string): DeadStreamCut | undefined => {
  const last = selectLastAssistant(sessionId)
  const rows = db.all<{ id: string; data: string }>(last.sql, ...last.params)
  if (rows.length === 0) return undefined
  const decoded = decodeStoredAssistantMessage(JSON.parse(rows[0]!.data))
  if (Option.isNone(decoded)) return undefined
  // finish "other" is the AI SDK's "stream ended without a finish part" — the
  // dead-stream signature. "stop"/"length"/"tool-calls" are all real endings.
  if (decoded.value.finish !== "other") return undefined
  const textPart = selectLastTextLength(rows[0]!.id)
  const parts = db.all<{ data: string }>(textPart.sql, ...textPart.params)
  let textLength = 0
  if (parts.length > 0) {
    const doc: unknown = JSON.parse(parts[0]!.data)
    if (typeof doc === "object" && doc !== null && typeof (doc as { text?: unknown }).text === "string") {
      textLength = (doc as { text: string }).text.length
    }
  }
  return { messageId: rows[0]!.id, finish: decoded.value.finish, textLength }
}

export class DeadStreamProbe extends Context.Service<
  DeadStreamProbe,
  {
    /**
     * Whether the session's last completed Turn ended with a cut model
     * response. The caller knows the Turn state and must not call this while
     * a Turn of that session may still be running — an in-flight Turn has no
     * final assistant row yet.
     */
    readonly probeTurn: (sessionId: string) => Effect.Effect<DeadStreamCut | undefined, RecoveryError>
  }
>()("zcode-serve-acp/DeadStreamProbe") {
  static readonly make = (options?: {
    readonly dbPath?: () => string
    readonly busyTimeoutMs?: number
  }): Layer.Layer<DeadStreamProbe, never, FileSystem | Sqlite> =>
    Layer.effect(
      DeadStreamProbe,
      Effect.gen(function* () {
        const fs = yield* FileSystem
        const sqlite = yield* Sqlite
        const dbPath = options?.dbPath ?? defaultDbPath
        const busyTimeoutMs = options?.busyTimeoutMs ?? PROBE_BUSY_TIMEOUT_MS
        return DeadStreamProbe.of({
          probeTurn: Effect.fn("DeadStreamProbe.probeTurn")(function* (sessionId) {
            if (sessionId.trim() === "") return undefined
            const target = dbPath()
            // exit, not result: an exists failure (near-impossible, but typed)
            // lands in the same "store not found" recovery path.
            const checked = yield* Effect.exit(fs.exists(target))
            const exists = Exit.isSuccess(checked) && checked.value
            if (!exists) {
              return yield* new RecoveryError({ sessionId, message: `daemon store not found at ${target}` })
            }
            return yield* sqlite
              .withConnection(target, busyTimeoutMs, (db) => probe(db, sessionId))
              .pipe(
                Effect.mapError(
                  (cause) => new RecoveryError({ sessionId, message: `daemon store ${target}: ${cause.message}` })
                )
              )
          })
        })
      })
    )

  static readonly layerNoDeps: Layer.Layer<DeadStreamProbe, never, FileSystem | Sqlite> = DeadStreamProbe.make()
}
