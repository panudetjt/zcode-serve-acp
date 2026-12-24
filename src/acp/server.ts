/**
 * ACP server (Agent Client Protocol, newline-delimited JSON-RPC over stdio).
 *
 * Surface (drop-in contract): initialize · auth/authenticate · session/new ·
 * session/load · session/resume · session/prompt · session/set_model ·
 * session/set_config_option · session/set_mode · session/cancel ·
 * session/unload (new — prunes the session registry, the pre-rewrite leak).
 *
 * The pre-rewrite deferred-promise/timer bookkeeping (pendingTurn +
 * quietTimer + initial-response timer + endTurn/failTurn near-duplicates) is
 * now one `TurnState` in a Ref: a Deferred the prompt awaits, a sawUpdate
 * flag feeding the 180s initial-response guard, and a quiet-window fiber —
 * interrupt on take, exactly the old clear-timers-then-resolve order.
 */
import path from "node:path"
import { Cause, Clock, Context, Deferred, Effect, Exit, Fiber, Layer, Option, Ref, Result, Schema } from "effect"
import { FileSystem } from "effect/FileSystem"
import type { PlatformError } from "effect/PlatformError"
import { serverRoot } from "../serve/daemon.ts"
import type { DiscoveredSkill } from "../serve/session.ts"
import type { SessionRecovery } from "../serve/recovery.ts"
import type { DeadStreamCut, DeadStreamProbe } from "../serve/deadstream.ts"
import { envDump, envWsl, envWslDistro } from "../config.ts"
import { ServeSessionFactory, type AvailableModel, type PromptAttachment, type ServeSession } from "../serve/session.ts"
import { AcpMethodError, ClientRequestError, renderError, tolerate } from "../errors.ts"
import { errorPayload, type JsonRpcErrorObject } from "../jsonrpc.ts"
import { Log } from "../log.ts"
import { fallbackModels, modelsToAcp } from "../models.ts"
import {
  buildConfigOptions,
  buildInitializeResult,
  buildAvailableCommands,
  decodeMcpServers,
  decodePrompt,
  ensureCompactCommand,
  parseClientCapabilities,
  parseCompactCommand,
  rewriteSkillMention,
  type ClientCapabilities,
  type McpServer,
  type ModelSelection
} from "./protocol.ts"
import { sessionPath } from "./paths.ts"
import {
  buildElicitationParams,
  buildElicitationResolve,
  buildPermissionParams,
  DEFAULT_ALLOW_OPTION_ID,
  extractElicitationQuestions,
  extractPermissionOptionId,
  isElicitation,
  isSoftGate,
  mapPermissionOptions,
  readPermissionServerRequest
} from "./interactions.ts"
import {
  extractTurnErrorData,
  FrameTranslator,
  type AcpUpdate,
  type PendingInteraction,
  type TurnErrorData,
  type TurnUsage
} from "../translate/translator.ts"
import { SubagentCardThrottle } from "./card-throttle.ts"

interface BridgeSession {
  id: string
  serve: ServeSession
  readonly translator: FrameTranslator
  /** Coalesces live subagent-card in-progress updates (full-state — dropping intermediates is safe). */
  readonly cardThrottle: SubagentCardThrottle
  /**
   * Latest subagent-card / background-launch-card updates (new cards and
   * full-state updates) deferred while an assistant text row is actively
   * streaming — emitting a tool_call / tool_call_update mid-sentence closes
   * the Client's assistant segment and splits words across blocks (see
   * shouldDeferWhileStreaming for the exact family).
   */
  readonly pendingChildUpdates: Map<string, AcpUpdate>
  /** Batch summary deferred while an assistant text row is actively streaming. */
  pendingSummaryText?: string
  models: AvailableModel[]
  skills: DiscoveredSkill[]
  slashCommands?: Array<{ name: string; description?: string }>
  modelSelection?: ModelSelection
  thoughtLevel?: string
  currentMode?: string
  lastUsage?: TurnUsage
  readonly handledInteractions: Set<string>
  readonly emittedCompactions: Set<string>
  readonly turn: Ref.Ref<Option.Option<TurnState>>
  readonly quietFiber: Ref.Ref<Option.Option<Fiber.Fiber<void, never>>>
  /** Debounced subagent batch-summary emission — armed on child sightings (see armSubagentsSummary). */
  readonly summaryFiber: Ref.Ref<Option.Option<Fiber.Fiber<void, never>>>
  readonly dumpRef: Ref.Ref<boolean>
  /** A Turn the daemon started on its own (e.g. on a background task's completion) is in flight — its open tool parts are not orphans. */
  readonly foreignTurn: Ref.Ref<boolean>
  /**
   * Assistant text accumulated from a foreign Turn (one the daemon started
   * with no `session/prompt` of ours in flight). The Client gates chunk
   * updates to an in-flight prompt — its live-view rule drops
   * `agent_message_chunk`/`agent_thought_chunk` once the last prompt settled
   * (T3 AcpSessionRuntime: assistantUpdatesOpen closes on settle-drain) — so
   * a daemon-initiated Turn streamed as chunks renders nothing: the daemon
   * runs it, the Bridge forwards every frame, and the user still sees no
   * trace (the watcher-wake report). flushForeignText turns the buffered text
   * into one completed `tool_call` card at Turn end — the update surface the
   * Client renders any time.
   */
  foreignText: string
  /** Card sequence for flushForeignText toolCallIds — unique per session. */
  foreignSeq: number
  /** A runtime restart this Bridge asked for is in progress: the lifecycle events it causes are expected. */
  readonly recovering: Ref.Ref<boolean>
  /**
   * Clock time of the last frame this session saw from the daemon — any
   * conversation frame, child frame, or lifecycle event. The turn's silence
   * watchdog reads it: a long idle stretch with the turn still open is the
   * signature of a lost completion frame (the daemon stops emitting the
   * moment its turn ends), and triggers the conversation resync whose
   * replayed snapshot rows carry the authoritative turnHeader state.
   */
  lastFrameAt: number
}

/** What one attempt of a `session/prompt` sends to the daemon. */
interface PromptAttempt {
  readonly prompt: string
  readonly modelSelection: ModelSelection | undefined
  readonly attachments: PromptAttachment[] | undefined
  readonly isCompact?: boolean
  readonly compactInstructions?: string
}

interface TurnState {
  readonly deferred: Deferred.Deferred<string, AcpMethodError>
  sawUpdate: boolean
  initialGuard?: Fiber.Fiber<void, never>
  /**
   * The silence watchdog (lost-completion heal) — see the fork in
   * `session/prompt`. Interrupted by stopFibers with every other end path.
   */
  liveness?: Fiber.Fiber<void, never>
  /** The prompt of this Turn — what a transparent retry re-sends. */
  readonly attempt: PromptAttempt
  /** The assistant showed something (text, thought, tool call): a retry would repeat it. */
  emittedContent: boolean
  /** The single transparent retry of issue #21 has been used. */
  retried: boolean
  /** Dead-stream continuations already reserved under this `session/prompt`. */
  continuations: number
  /**
   * A dead-stream continuation was forked and its daemon Turn has not shown
   * its first frame yet. Set synchronously at fork time (like `retried`) so a
   * duplicate turn-complete frame can neither re-fork nor end the turn early.
   */
  continuationPending: boolean
  /**
   * The daemon's foreground Turn finished while one or more background
   * subagents spawned under this `session/prompt` were still running (or had a
   * result queued for a wake Turn). Keeping the prompt open lets live child
   * frames, settling subagent cards, and the daemon's wake Turn(s) stream to
   * the Client instead of being dropped after `session/prompt` settles.
   */
  awaitingSubagents: boolean
}

export interface AcpServerDeps {
  readonly sessions: ServeSessionFactory["Service"]
  readonly log: Log["Service"]
  readonly recovery?: SessionRecovery["Service"]
  /**
   * Detects a Turn whose model response was cut by a dead provider stream
   * (persisted `finish: "other"`) so the Bridge can continue it — optional;
   * without it a dead stream ends the Turn cut off, as before.
   */
  readonly deadStreamProbe?: DeadStreamProbe["Service"]
  /** JSON-RPC notification to the client over stdout — the only genuine failure escape. */
  readonly emitNotification: (method: string, params: unknown) => Effect.Effect<void, PlatformError>
  /** request TO the ACP client (elicitation/create, session/request_permission) */
  readonly clientRequest: (
    method: string,
    params: unknown
  ) => Effect.Effect<unknown, ClientRequestError | PlatformError>
  /** R-closed fallback model discovery (daemon advertised none) */
  readonly fallbackModels: Effect.Effect<AvailableModel[]>
  /**
   * Initial-response guard budget in ms — fail the turn if no daemon frame
   * arrived within it. Injectable so tests don't wait out the real 180s.
   */
  readonly turnTimeoutMs?: number
  /**
   * Frame-silence bound in ms — when a turn has been open this long with no
   * daemon frame at all, the Bridge resyncs the conversation (the daemon
   * replays its current rows; the turnHeader state ends the turn if the
   * daemon's turn already finished and the completion frame was lost in
   * transit). Injectable so tests don't wait out the real 90s.
   */
  readonly staleFrameMs?: number
  /**
   * Grace window in ms after the last background subagent settles while no
   * wake Turn has started yet. Injectable so tests don't wait out the real 5s.
   */
  readonly subagentWakeGraceMs?: number
  /** True when the Bridge runs inside WSL — Windows session paths are mapped to /mnt. */
  readonly wsl?: () => boolean
  /** The running WSL distro, when known — UNC paths for another distro are left alone. */
  readonly wslDistro?: () => string | undefined
  /** Optional platform FileSystem for persisting legacy/recovered session aliases across Bridge restarts. */
  readonly fs?: FileSystem
  /** Override path for the session alias file (defaults to `<serverRoot>/acp-session-aliases.json`). */
  readonly sessionAliasesPath?: string
}

export class AcpServer extends Context.Service<
  AcpServer,
  {
    handle(method: string, params: Record<string, unknown>): Effect.Effect<unknown, AcpMethodError>
    /** Best-effort teardown of every remaining session on process exit (EOF / signal). */
    readonly disposeAll: Effect.Effect<void>
  }
>()("zcode-serve-acp/AcpServer") {
  /** Direct construction for tests — same wiring bin.ts gets from the layer. */
  static readonly make = (deps: AcpServerDeps): AcpServer["Service"] => makeServer(deps)

  static readonly layerNoDeps: Layer.Layer<AcpServer, never, ServeSessionFactory | Log | FileSystem> = Layer.effect(
    AcpServer,
    Effect.gen(function* () {
      const sessions = yield* ServeSessionFactory
      const log = yield* Log
      const fs = yield* FileSystem
      return AcpServer.make({
        sessions,
        log,
        emitNotification: () => Effect.void, // replaced by the host at runtime
        clientRequest: () => Effect.fail(new ClientRequestError({ message: "client request channel not wired" })),
        fallbackModels: fallbackModels.pipe(Effect.provideService(FileSystem, fs)),
        fs
      })
    })
  )
}

const makeServer = (deps: AcpServerDeps): AcpServer["Service"] => {
  const bridgeSessions = new Map<string, BridgeSession>()
  const { log, emitNotification, clientRequest } = deps
  // Default to ACP v2 until `initialize` negotiates an explicit client capability set.
  let clientCaps: ClientCapabilities = { protocolVersion: 2, supportsCompactionUpdates: true }
  // Read at construction (not import) time so tests can flip the env per server.
  const dumpFrames = envDump()
  const wsl = deps.wsl ?? envWsl
  const wslDistro = deps.wslDistro ?? envWslDistro
  const memoryAliases = new Map<string, string>()
  const aliasFilePath = deps.sessionAliasesPath ?? path.join(serverRoot(), "acp-session-aliases.json")
  const decodeAliasMap = Schema.decodeUnknownOption(Schema.Record(Schema.String, Schema.String))

  const isDaemonSessionId = (id: string): boolean => id.startsWith("sess_") || id.startsWith("session_")

  const isUnresumableSessionMessage = (message: string, method: string): boolean =>
    /project\.(?:remote-project-required|session-lineage-invalid)/i.test(message) ||
    (method === "session/resume" && /not found|unavailable/i.test(message))

  const readPersistedAliases = (fs: FileSystem): Effect.Effect<Record<string, string>> =>
    Effect.gen(function* () {
      const text = yield* tolerate(fs.readFileString(aliasFilePath), (cause) =>
        log.debug(`[session] read aliases skipped: ${renderError(cause)}`)
      )
      if (text === undefined) return {}
      const parsed = yield* Effect.sync(() => {
        try {
          return JSON.parse(text) as unknown
        } catch {
          return undefined
        }
      })
      const decoded = decodeAliasMap(parsed)
      return Option.isSome(decoded) ? decoded.value : {}
    })

  const readSessionAlias = (clientSessionId: string): Effect.Effect<string | undefined> =>
    Effect.gen(function* () {
      const mem = memoryAliases.get(clientSessionId)
      if (mem !== undefined) return mem
      if (deps.fs === undefined) return undefined
      const map = yield* readPersistedAliases(deps.fs)
      const hit = map[clientSessionId]
      if (hit !== undefined) memoryAliases.set(clientSessionId, hit)
      return hit
    })

  const writeSessionAlias = (clientSessionId: string, daemonSessionId: string): Effect.Effect<void> =>
    Effect.gen(function* () {
      memoryAliases.set(clientSessionId, daemonSessionId)
      const fs = deps.fs
      if (fs === undefined) return
      const current = yield* readPersistedAliases(fs)
      const nextEntries = Object.entries({ ...current, [clientSessionId]: daemonSessionId }).slice(-500)
      const body = JSON.stringify(Object.fromEntries(nextEntries), null, 2)
      const tmpPath = `${aliasFilePath}.tmp.${crypto.randomUUID()}`
      yield* tolerate(
        Effect.gen(function* () {
          yield* fs.makeDirectory(path.dirname(aliasFilePath), { recursive: true })
          yield* fs.writeFileString(tmpPath, body)
          yield* fs.rename(tmpPath, aliasFilePath)
        }),
        (cause) =>
          fs
            .remove(tmpPath)
            .pipe(Effect.ignore, Effect.andThen(log.debug(`[session] write aliases failed: ${renderError(cause)}`)))
      )
    })
  const turnTimeoutMs = deps.turnTimeoutMs ?? 180_000
  const subagentWakeGraceMs = deps.subagentWakeGraceMs ?? 5_000
  const staleFrameMs = deps.staleFrameMs ?? 90_000

  const getSession = (sessionId: string): Effect.Effect<BridgeSession, AcpMethodError> =>
    Effect.gen(function* () {
      const bridge = bridgeSessions.get(sessionId)
      if (bridge === undefined) {
        return yield* new AcpMethodError({
          method: "session",
          message: `unknown session ${sessionId}`,
          code: -32002
        })
      }
      return bridge
    })

  // ---- turn lifecycle ----

  const takeTurn = (bridge: BridgeSession): Effect.Effect<Option.Option<TurnState>> =>
    Ref.modify(bridge.turn, (current) => [current, Option.none()])

  const stopFibers = (state: TurnState, bridge: BridgeSession): Effect.Effect<void> =>
    Effect.gen(function* () {
      const quiet = yield* Ref.getAndSet(bridge.quietFiber, Option.none())
      if (Option.isSome(quiet)) {
        // Fiber.interrupt never fails typed (Effect<void>) — no fallback needed.
        yield* Fiber.interrupt(quiet.value)
      }
      const summary = yield* Ref.getAndSet(bridge.summaryFiber, Option.none())
      if (Option.isSome(summary)) {
        yield* Fiber.interrupt(summary.value)
      }
      if (state.initialGuard !== undefined) {
        yield* Fiber.interrupt(state.initialGuard)
      }
      if (state.liveness !== undefined) {
        yield* Fiber.interrupt(state.liveness)
      }
      // The Turn is over: no runtime restart is pending any more and, whatever
      // was running, the session's active Turn was this one.
      yield* Ref.set(bridge.recovering, false)
      yield* Ref.set(bridge.foreignTurn, false)
    })

  const flushDeferredAssistantStream = (bridge: BridgeSession): Effect.Effect<void, PlatformError> =>
    Effect.gen(function* () {
      if (bridge.translator.isAssistantStreaming()) return
      if (bridge.pendingChildUpdates.size > 0) {
        const queued = Array.from(bridge.pendingChildUpdates.values())
        bridge.pendingChildUpdates.clear()
        const at = yield* Clock.currentTimeMillis
        for (const update of queued) {
          if (!bridge.cardThrottle.shouldEmit(update, at)) {
            yield* log.debug(`[child-frame] coalesced deferred ${update.sessionUpdate} (${update.toolCallId ?? "-"})`)
            continue
          }
          yield* log.debug(`[child-frame] emit deferred ${update.sessionUpdate} (${update.toolCallId ?? "-"})`)
          yield* emitNotification("session/update", {
            sessionId: bridge.id,
            update: withChunkMessageId(bridge, update)
          })
        }
      }
      if (bridge.pendingSummaryText !== undefined) {
        const text = bridge.pendingSummaryText
        bridge.pendingSummaryText = undefined
        if (Option.isSome(yield* Ref.get(bridge.turn))) {
          yield* emitNotification("session/update", {
            sessionId: bridge.id,
            update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text } }
          })
        }
      }
    })

  const flushDeferredSafe = (bridge: BridgeSession, phase: string): Effect.Effect<void> =>
    tolerate(flushDeferredAssistantStream(bridge), (cause) =>
      log.debug(`[acp] flush deferred updates on ${phase} failed: ${renderError(cause)}`)
    )

  const emitUpdateSafe = (bridge: BridgeSession, update: Record<string, unknown>, label: string): Effect.Effect<void> =>
    tolerate(emitNotification("session/update", { sessionId: bridge.id, update }), (cause) =>
      log.debug(`[acp] ${label} emit failed: ${renderError(cause)}`)
    )

  /**
   * Attach the ACP `messageId` to an agent text chunk from the translator's row
   * identity (the zcode row's persistent `entityId`). ACP v2 requires
   * `messageId` on `agent_message_chunk` / `agent_thought_chunk`, and T3 starts
   * a new reasoning/assistant segment when it changes (provider-acp `adapter.ts`
   * `appendText`) — so a fresh row, e.g. the new model response after a
   * dead-stream retry, is not concatenated onto the previous reasoning item.
   * Updates the translator did not originate (synthesized summaries) pass
   * through unchanged.
   */
  const withChunkMessageId = (bridge: BridgeSession, update: AcpUpdate): AcpUpdate => {
    if (update.sessionUpdate !== "agent_message_chunk" && update.sessionUpdate !== "agent_thought_chunk") {
      return update
    }
    const messageId = bridge.translator.messageIdFor(update)
    return messageId === undefined ? update : { ...update, messageId }
  }

  const emitRunningStateUpdate = (bridge: BridgeSession): Effect.Effect<void> =>
    clientCaps.protocolVersion === 2
      ? emitUpdateSafe(bridge, { sessionUpdate: "state_update", state: "running" }, "state_update(running)")
      : Effect.void

  const emitTurnAccepted = (bridge: BridgeSession, messageId: string): Effect.Effect<void> => {
    if (clientCaps.protocolVersion !== 2) return Effect.void
    const resolvedId = messageId || crypto.randomUUID()
    return Effect.gen(function* () {
      // ACP v2 (T3 Code `followAgentWorkState`): T3 treats `session/prompt`'s
      // response only as prompt acceptance and waits on `user_message`
      // (`workAccepted = true`) plus `state_update` (`running` -> `idle`) to
      // finalize the turn.
      yield* emitUpdateSafe(bridge, { sessionUpdate: "user_message", messageId: resolvedId }, "user_message")
      if (Option.isNone(yield* Ref.get(bridge.turn))) return
      yield* emitRunningStateUpdate(bridge)
    })
  }

  const emitIdleStateUpdate = (
    bridge: BridgeSession,
    stopReason: string,
    error?: JsonRpcErrorObject
  ): Effect.Effect<void> => {
    if (clientCaps.protocolVersion !== 2) return Effect.void
    return emitUpdateSafe(
      bridge,
      {
        sessionUpdate: "state_update",
        state: "idle",
        stopReason,
        ...(bridge.lastUsage !== undefined ? { usage: bridge.lastUsage } : {}),
        ...(error !== undefined ? { error } : {})
      },
      "state_update(idle)"
    )
  }

  const endTurn = (bridge: BridgeSession, stopReason: string): Effect.Effect<void> =>
    Effect.gen(function* () {
      const taken = yield* takeTurn(bridge)
      if (Option.isNone(taken)) return
      const state = taken.value
      yield* stopFibers(state, bridge)
      yield* flushDeferredSafe(bridge, "endTurn")
      yield* emitIdleStateUpdate(bridge, stopReason)
      yield* log.debug(`[acp] turn end (${stopReason}) — translator unknowns: ${bridge.translator.debugSummary()}`)
      Deferred.doneUnsafe(state.deferred, Effect.succeed(stopReason))
    })

  const failTurn = (bridge: BridgeSession, message: string, errorData?: TurnErrorData): Effect.Effect<void> =>
    Effect.gen(function* () {
      const taken = yield* takeTurn(bridge)
      if (Option.isNone(taken)) return
      const state = taken.value
      yield* stopFibers(state, bridge)
      bridge.pendingSummaryText = undefined
      yield* flushDeferredSafe(bridge, "failTurn")
      yield* emitIdleStateUpdate(bridge, "error", errorPayload(message, -32603, errorData))
      yield* log.debug(`[acp] failTurn: ${message}`)
      Deferred.doneUnsafe(state.deferred, Effect.fail(new AcpMethodError({ method: "session/prompt", message })))
    })

  /**
   * Flush a foreign Turn's buffered assistant text (bridge.foreignText) as one
   * completed `tool_call` card. This is the only assistant-content surface the
   * Client renders with no `session/prompt` in flight: chunk updates are
   * dropped by its live-view gate once the last prompt settled, so a
   * daemon-initiated Turn (background-task wake) streamed as chunks would be
   * invisible even though every frame reached the Client (see BridgeSession.
   * foreignText). Failures flush too — a partial report beats no report.
   */
  const flushForeignText = (bridge: BridgeSession): Effect.Effect<void, PlatformError> => {
    const text = bridge.foreignText
    bridge.foreignText = ""
    if (text.length === 0) return Effect.void
    bridge.foreignSeq += 1
    return emitNotification("session/update", {
      sessionId: bridge.id,
      update: {
        sessionUpdate: "tool_call",
        toolCallId: `foreign_${bridge.foreignSeq}`,
        title: "Background update",
        kind: "other",
        status: "completed",
        content: [{ type: "content", content: { type: "text", text } }]
      }
    })
  }

  /**
   * The continuation prompt sent when a Turn's model response was cut by a
   * dead provider stream (see serve/deadstream.ts). Wording mirrors the
   * daemon's own output-token continuation prompt (zcode source
   * `runtime/methods/turn-output-token-continuation.ts`,
   * OUTPUT_TOKEN_CONTINUE_PROMPT) so the model treats it the same way — resume
   * mid-thought, no recap.
   */
  const CONTINUATION_PROMPT =
    "Output token limit hit. Resume directly — no apology, no recap of what you were doing. Pick up mid-thought if that is where the cut happened. Break remaining work into smaller pieces."

  /**
   * Continuations per `session/prompt` — the daemon's own cap for the same
   * recovery (MAX_OUTPUT_TOKEN_CONTINUATIONS). A provider that keeps cutting
   * cannot loop the Bridge forever.
   */
  const AUTO_CONTINUE_CAP = 3

  /**
   * The dead-stream continuation: a daemon Turn finalized successfully, but
   * its last assistant message carries `finish: "other"` — the stream died
   * mid-generation and the daemon had no recovery for that shape. Send the
   * continuation prompt as one more daemon Turn under the SAME
   * `session/prompt` (the issue #21 retry pattern), so the Client's answer
   * continues instead of stopping cut off. Probe and send run detached from
   * the channel pump; the pending quiet window is disarmed first, or it would
   * end the Turn during the send→first-frame gap.
   */
  const holdIfSubagentsOrWakeActive = (bridge: BridgeSession): Effect.Effect<boolean> =>
    Effect.gen(function* () {
      const active = yield* Ref.get(bridge.turn)
      if (Option.isNone(active)) return false
      if (bridge.translator.hasForegroundTurn()) {
        active.value.awaitingSubagents = false
        yield* clearQuiet(bridge)
        yield* log.debug("[acp] foreground wake turn already active — keeping prompt open")
        return true
      }
      if (bridge.translator.hasRunningBackgroundWork()) {
        active.value.awaitingSubagents = true
        yield* clearQuiet(bridge)
        yield* log.debug("[acp] turn completed with background work still running — holding prompt open")
        return true
      }
      if (bridge.translator.hasUndeliveredBackgroundResult()) {
        active.value.awaitingSubagents = true
        yield* clearQuiet(bridge)
        yield* log.debug("[acp] turn completed with undelivered background result — awaiting wake turn")
        yield* armSubagentWakeGrace(bridge)
        return true
      }
      return false
    })

  const onTurnComplete = (bridge: BridgeSession): Effect.Effect<void> =>
    Effect.gen(function* () {
      if (yield* holdIfSubagentsOrWakeActive(bridge)) return
      const probe = deps.deadStreamProbe
      const active = yield* Ref.get(bridge.turn)
      if (
        probe === undefined ||
        Option.isNone(active) ||
        active.value.attempt.isCompact === true ||
        active.value.continuationPending ||
        active.value.continuations >= AUTO_CONTINUE_CAP
      ) {
        return yield* endTurn(bridge, "end_turn")
      }
      const state = active.value
      const daemonSessionId = yield* bridge.serve.getDaemonSessionId
      if (daemonSessionId === undefined) return yield* endTurn(bridge, "end_turn")
      const probed = yield* Effect.exit(probe.probeTurn(daemonSessionId))
      // A wake Turn or subagent frame may arrive while probeTurn awaits SQLite.
      if (yield* holdIfSubagentsOrWakeActive(bridge)) return
      if (Exit.isFailure(probed)) {
        yield* log.debug(`[dead-stream] probe failed — ending turn: ${renderError(Cause.squash(probed.cause))}`)
        return yield* endTurn(bridge, "end_turn")
      }
      const cut = probed.value
      if (cut === undefined) return yield* endTurn(bridge, "end_turn")
      // Reserved synchronously (cap + duplicate guard) before the fork, like
      // issue #21's `retried`.
      state.continuations += 1
      state.continuationPending = true
      yield* clearQuiet(bridge)
      yield* Effect.forkDetach(autoContinueTurn(bridge, state, cut))
    })

  const autoContinueTurn = (bridge: BridgeSession, state: TurnState, cut: DeadStreamCut): Effect.Effect<void> =>
    Effect.gen(function* () {
      bridge.handledInteractions.clear()
      bridge.pendingChildUpdates.clear()
      bridge.pendingSummaryText = undefined
      bridge.translator.startTurn()
      state.sawUpdate = false
      state.awaitingSubagents = false
      yield* log.warn(
        `[dead-stream] daemon turn ended mid-response (finish=${cut.finish}, ${cut.textLength} chars persisted, message ${cut.messageId}) — auto-continuing (${state.continuations}/${AUTO_CONTINUE_CAP})`
      )
      const sent = yield* Effect.exit(
        bridge.serve.sendPrompt(CONTINUATION_PROMPT, state.attempt.modelSelection, undefined)
      )
      if (Exit.isFailure(sent)) {
        return yield* failTurn(bridge, `Auto-continuation failed: ${renderError(Cause.squash(sent.cause))}`)
      }
      bridge.lastFrameAt = yield* Clock.currentTimeMillis
      bridge.translator.setExpectedSourceCommandId(sent.value.inputId)
      yield* log.debug(`[dead-stream] continuation sent (inputId=${sent.value.inputId})`)
    }).pipe(
      // Detached (like recoverAndRetry): nothing else observes a defect here,
      // and the prompt must not be left waiting on a Turn that will never end.
      Effect.catchCause((cause) =>
        Effect.gen(function* () {
          yield* log.warn(`[dead-stream] continuation defect: ${renderError(cause)}`)
          yield* failTurn(bridge, `Auto-continuation failed: ${renderError(cause)}`)
        })
      )
    )

  /**
   * `session/update` kinds through which the assistant did visible work. A Turn
   * that emitted any of them is never retried: what it showed and the tools it
   * ran must not be repeated under one prompt.
   */
  const CONTENT_UPDATES: ReadonlySet<string> = new Set([
    "agent_message_chunk",
    "agent_thought_chunk",
    "tool_call",
    "tool_call_update",
    "compaction_update"
  ])

  /**
   * Turn-failure texts a heal can act on. "Model request failed." is the
   * wrapper the runtime puts on `AI_MissingToolResultsError` — a tool call
   * without a result in the history, which is what a crashed Turn leaves
   * behind; the next two name that error as the daemon logs it; and
   * "database is locked" is the contention that leaves open tool parts behind
   * in the first place.
   */
  const RECOVERABLE_TURN_FAILURES: readonly string[] = [
    "Model request failed",
    "MissingToolResults",
    "Tool result is missing",
    "database is locked"
  ]

  /**
   * Whether a Turn of this session may still be running: one this Bridge
   * started, or one the daemon started on its own. Open tool parts of a
   * running Turn are not orphans, so a heal must not run until this is false
   * (issue #21: "the turn has already concluded").
   */
  const turnMayBeInFlight = (bridge: BridgeSession): Effect.Effect<boolean> =>
    Effect.gen(function* () {
      if (Option.isSome(yield* Ref.get(bridge.turn))) return true
      return yield* Ref.get(bridge.foreignTurn)
    })

  /**
   * Closes the session's open tool parts in the daemon's store and, when that
   * closed anything, restarts the session's runtime so the daemon rebuilds its
   * history from the healed rows (a live Turn never re-reads the store — see
   * serve/recovery.ts). Never fails; every step is logged. Resolves to true
   * only when both happened.
   */
  const recoverSession = (bridge: BridgeSession, cause: string): Effect.Effect<boolean> =>
    Effect.gen(function* () {
      if (deps.recovery === undefined) return false
      const daemonSessionId = yield* bridge.serve.getDaemonSessionId
      if (daemonSessionId === undefined) return false
      // exit, not result: a defect in the heal must not escape into a Turn either.
      const healed = yield* Effect.exit(deps.recovery.healSession(daemonSessionId))
      if (Exit.isFailure(healed)) {
        yield* log.debug(`[orphan-heal] ${cause}: heal failed — ${renderError(Cause.squash(healed.cause))}`)
        return false
      }
      const parts = healed.value.healedParts
      if (parts.length === 0) return false
      const callIds = parts.map((part) => part.callId).join(", ")
      yield* Ref.set(bridge.recovering, true)
      const restarted = yield* Effect.exit(bridge.serve.restartRuntime)
      if (Exit.isFailure(restarted)) {
        yield* Ref.set(bridge.recovering, false)
        yield* log.warn(
          `[orphan-heal] ${cause}: closed ${parts.length} tool part(s) (${callIds}) but the runtime restart failed — ${renderError(Cause.squash(restarted.cause))}`
        )
        return false
      }
      yield* log.warn(
        `[orphan-heal] ${cause}: closed ${parts.length} open tool part(s) (${callIds}) in daemon session ${daemonSessionId} and restarted its runtime`
      )
      return true
    })

  /**
   * The transparent retry of issue #21: after a Turn failed before it showed
   * anything, recover the session and send the same prompt once more under the
   * same `session/prompt`. It awaits daemon RPCs, so it runs detached — the
   * channel's event pump that schedules it has to stay free to deliver their
   * responses. Whatever goes wrong here still ends the Turn.
   */
  const recoverAndRetry = (bridge: BridgeSession, state: TurnState, failure: string): Effect.Effect<void> =>
    Effect.gen(function* () {
      if (!(yield* recoverSession(bridge, `turn failed (${failure})`))) {
        return yield* failTurn(bridge, failure)
      }
      bridge.handledInteractions.clear()
      bridge.pendingChildUpdates.clear()
      bridge.pendingSummaryText = undefined
      bridge.translator.startTurn()
      state.sawUpdate = false
      state.awaitingSubagents = false
      const sent = yield* Effect.exit(
        state.attempt.isCompact
          ? bridge.serve.sendCompact(state.attempt.modelSelection, state.attempt.compactInstructions)
          : bridge.serve.sendPrompt(state.attempt.prompt, state.attempt.modelSelection, state.attempt.attachments)
      )
      if (Exit.isFailure(sent)) {
        return yield* failTurn(bridge, String(Cause.squash(sent.cause)))
      }
      bridge.lastFrameAt = yield* Clock.currentTimeMillis
      bridge.translator.setExpectedSourceCommandId(sent.value.inputId)
      yield* log.debug(`[orphan-heal] turn retried (inputId=${sent.value.inputId})`)
    }).pipe(
      // Detached: nothing else observes a defect here, and the prompt must not
      // be left waiting on a Turn that will never end.
      Effect.catchCause((cause) =>
        Effect.gen(function* () {
          yield* log.warn(`[orphan-heal] recovery defect: ${renderError(cause)}`)
          yield* failTurn(bridge, `Session recovery failed: ${renderError(cause)}`)
        })
      )
    )

  const clearQuiet = (bridge: BridgeSession): Effect.Effect<void> =>
    Effect.gen(function* () {
      const current = yield* Ref.getAndSet(bridge.quietFiber, Option.none())
      if (Option.isSome(current)) {
        yield* Fiber.interrupt(current.value) // never fails typed — see stopFibers
      }
    })

  const armQuietWindow = (bridge: BridgeSession): Effect.Effect<void> =>
    Effect.gen(function* () {
      yield* clearQuiet(bridge)
      const quiet = yield* Effect.forkDetach(
        Effect.sleep("5 seconds").pipe(
          Effect.flatMap(() =>
            Effect.gen(function* () {
              if (
                bridge.translator.hasForegroundTurn() ||
                bridge.translator.hasRunningBackgroundWork() ||
                bridge.translator.hasUndeliveredBackgroundResult()
              ) {
                return
              }
              yield* endTurn(bridge, "assistant settled + quiet")
            })
          )
        )
      )
      yield* Ref.set(bridge.quietFiber, Option.some(quiet))
    })

  /**
   * Grace window armed once all background subagents have settled while no
   * daemon wake Turn has started yet. Normally the daemon opens its
   * `<task-notification>` wake Turn within milliseconds (which clears this
   * fiber); if none arrives (e.g. an externally cancelled subagent), the prompt
   * still ends cleanly. Idempotent while armed so unrelated metadata frames
   * (`usage_update`) do not push out the deadline.
   */
  const armSubagentWakeGrace = Effect.fnUntraced(function* (bridge: BridgeSession) {
    const current = yield* Ref.get(bridge.quietFiber)
    if (Option.isSome(current)) return
    const grace = yield* Effect.forkDetach(
      Effect.sleep(subagentWakeGraceMs).pipe(
        Effect.flatMap(() =>
          Effect.gen(function* () {
            yield* Ref.set(bridge.quietFiber, Option.none())
            if (bridge.translator.hasRunningBackgroundWork() || bridge.translator.hasForegroundTurn()) {
              return
            }
            yield* endTurn(bridge, "end_turn")
          })
        )
      )
    )
    yield* Ref.set(bridge.quietFiber, Option.some(grace))
  })

  // ---- frame / lifecycle / channel handlers ----

  /**
   * Debounced `session/subagents` refresh → one `agent_message_chunk` with a
   * compact batch overview (running/finished children). Armed when a child is
   * sighted (subagent row or RPC cross-fill); the 1.5s delay coalesces the
   * spawn burst into one message. Skipped when the turn is already over — a
   * content chunk after turn end would only confuse the client.
   */
  const armSubagentsSummary = (bridge: BridgeSession): Effect.Effect<void> =>
    Effect.gen(function* () {
      const pending = yield* Ref.get(bridge.summaryFiber)
      if (Option.isSome(pending)) return
      const fiber = yield* Effect.forkDetach(
        Effect.gen(function* () {
          yield* Effect.sleep("1.5 seconds")
          yield* Ref.set(bridge.summaryFiber, Option.none())
          const turnNow = yield* Ref.get(bridge.turn)
          if (Option.isNone(turnNow)) return
          const snapshot = yield* tolerate(bridge.serve.listSubagents(20), (cause) =>
            log.debug(`[subagents] listSessionSubagents failed: ${renderError(cause)}`)
          )
          if (snapshot === undefined) return
          // Cross-fill: bind running children the subagent rows never told us
          // about (rows carry childSessionId only optionally) and bring them
          // live too; release any ended children reported by the snapshot.
          for (const entry of snapshot.running) {
            if (bridge.translator.bindChildSession(entry.childSessionId, entry.toolCallId)) {
              yield* Effect.forkDetach(
                tolerate(bridge.serve.subscribeChild(entry.childSessionId), (cause) =>
                  log.debug(`[subagents] subscribeChild ${entry.childSessionId} failed: ${renderError(cause)}`)
                )
              )
            }
          }
          for (const entry of snapshot.ended.items) {
            if (bridge.translator.settleChild(entry.childSessionId)) {
              yield* Effect.forkDetach(bridge.serve.unsubscribeChild(entry.childSessionId))
            }
          }
          if (
            turnNow.value.awaitingSubagents &&
            !bridge.translator.hasRunningBackgroundWork() &&
            !bridge.translator.hasForegroundTurn()
          ) {
            yield* armSubagentWakeGrace(bridge)
          }
          const text = bridge.translator.formatSubagentsSummary(snapshot)
          if (text === undefined) return
          if (bridge.translator.isAssistantStreaming()) {
            bridge.pendingSummaryText = text
            return
          }
          bridge.pendingSummaryText = undefined
          yield* emitNotification("session/update", {
            sessionId: bridge.id,
            update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text } }
          })
        }).pipe(Effect.catchCause((cause) => log.warn(`[subagents] summary refresh failed: ${renderError(cause)}`)))
      )
      yield* Ref.set(bridge.summaryFiber, Option.some(fiber))
    })

  /**
   * Whether an update should be deferred while an assistant text row is
   * streaming. Unkeyed emissions close the Client's assistant segment mid-word;
   * foreground tool cards (Read/Bash/…) stay live so progress remains visible,
   * while the background family (subagent cards, Agent/Task launch cards, and
   * any `_meta.backgrounded` tool card) defers until the assistant text settles.
   */
  const shouldDeferWhileStreaming = (update: AcpUpdate): boolean => {
    if (update.sessionUpdate !== "tool_call" && update.sessionUpdate !== "tool_call_update") return false
    if (update.toolCallId === undefined) return false
    if (update.name === "subagent" || update.name === "Agent" || update.name === "Task") return true
    const meta = update._meta
    return (
      typeof meta === "object" &&
      meta !== null &&
      !Array.isArray(meta) &&
      "backgrounded" in meta &&
      meta.backgrounded === true
    )
  }

  const normalizeCompactionForClient = (bridge: BridgeSession, update: AcpUpdate): AcpUpdate => {
    if (clientCaps.supportsCompactionUpdates || update.sessionUpdate !== "compaction_update") {
      return update
    }
    const compactionId = update.compactionId ?? "compact"
    const isFirst = !bridge.emittedCompactions.has(compactionId)
    bridge.emittedCompactions.add(compactionId)
    const status =
      update.status === "completed"
        ? "completed"
        : update.status === "failed" || update.status === "cancelled"
          ? "failed"
          : "in_progress"
    const text =
      update.error ??
      update.summary
        ?.map((block) => block.text ?? "")
        .filter((line) => line.length > 0)
        .join("\n")
    return {
      sessionUpdate: isFirst ? "tool_call" : "tool_call_update",
      toolCallId: `compact_${compactionId}`,
      title: "Compact context",
      kind: "think",
      status,
      ...(text ? { content: [{ type: "content", content: { type: "text", text } }] } : {}),
      ...(update._meta !== undefined ? { _meta: update._meta } : {})
    }
  }

  const isSnapshotOnlyFrame = (payload: unknown): boolean => {
    if (typeof payload !== "object" || payload === null) return false
    const top = payload as Record<string, unknown>
    const frame =
      typeof top.frame === "object" && top.frame !== null ? (top.frame as Record<string, unknown>) : undefined
    const inner =
      frame !== undefined && typeof frame.payload === "object" && frame.payload !== null
        ? (frame.payload as Record<string, unknown>)
        : typeof top.payload === "object" && top.payload !== null
          ? (top.payload as Record<string, unknown>)
          : undefined
    return inner?.kind === "snapshot"
  }

  const onConversationFrame =
    (bridge: BridgeSession) =>
    (payload: unknown): Effect.Effect<void, PlatformError> =>
      Effect.gen(function* () {
        bridge.lastFrameAt = yield* Clock.currentTimeMillis
        yield* log.debug(`[frame] in: ${JSON.stringify(payload).slice(0, 160)}`)
        if (dumpFrames) {
          const dumped = yield* Ref.get(bridge.dumpRef)
          if (!dumped) {
            yield* Ref.set(bridge.dumpRef, true)
            yield* deps.log.debug(`[dump] first frame: ${JSON.stringify(payload)}`)
          }
        }
        const result = bridge.translator.fold(payload)
        if (result.usage !== undefined) {
          bridge.lastUsage = result.usage
        }
        const turnNow = yield* Ref.get(bridge.turn)
        // Updates to forward verbatim; a foreign Turn's list is rewritten below
        // (its text is buffered for flushForeignText instead of streamed).
        let emitUpdates = result.updates
        let wasForeign = false
        let nowForeign = false
        let hadForeignText = false
        let foreignV2Opened = false
        const foreignEnded = result.turnFailed || result.turnCancelled === true || result.turnComplete
        if (Option.isSome(turnNow)) {
          // An idle/unmatched snapshot from an early resync (before our turn's
          // opening turnHeader delta or row arrived) carries no progress for
          // this turn — keep sawUpdate false so initialGuard still fires if
          // the daemon never responds.
          const snapshotUnmatched =
            isSnapshotOnlyFrame(payload) &&
            !bridge.translator.hasActiveTurnHeader() &&
            result.updates.length === 0 &&
            (result.pendingInteractions?.length ?? 0) === 0 &&
            !result.turnComplete &&
            !result.turnFailed &&
            result.turnCancelled !== true
          if (!snapshotUnmatched) {
            turnNow.value.sawUpdate = true
          }
          if (
            turnNow.value.continuationPending &&
            (result.updates.length > 0 || result.hasActiveWork || result.assistantSettled)
          ) {
            // The continuation Turn is streaming — completion frames of it may
            // be probed again; the guard above must stand down (see TurnState).
            turnNow.value.continuationPending = false
          }
        } else {
          // Outside a Turn this Bridge started, only the frames tell whether
          // the daemon is running one of its own.
          wasForeign = yield* Ref.get(bridge.foreignTurn)
          nowForeign = result.hasActiveWork && !foreignEnded
          yield* Ref.set(bridge.foreignTurn, nowForeign)
          // The Client renders chunk updates only under an in-flight prompt
          // (see BridgeSession.foreignText): hold the foreign Turn's text back
          // for the end-of-Turn flush and drop its reasoning — it has no
          // renderable surface of its own out here.
          emitUpdates = []
          for (const update of result.updates) {
            if (update.sessionUpdate === "agent_message_chunk") {
              const content = update.content
              if (
                content !== undefined &&
                !Array.isArray(content) &&
                content.type === "text" &&
                typeof content.text === "string"
              ) {
                bridge.foreignText += content.text
              }
              continue
            }
            if (update.sessionUpdate === "agent_thought_chunk") continue
            emitUpdates.push(update)
          }
          hadForeignText = foreignEnded && bridge.foreignText.length > 0
          // Hold ACP v2's single continuation run in `running` across the whole
          // foreign Turn instead of letting every tool update settle as its own
          // micro-turn ("Background activity updated" <-> "Worked for Xms" loop).
          if (!wasForeign && (nowForeign || hadForeignText)) {
            foreignV2Opened = true
            yield* emitRunningStateUpdate(bridge)
          }
        }
        const at = yield* Clock.currentTimeMillis
        const deferWhileStreaming = Option.isSome(turnNow) && bridge.translator.isAssistantStreaming()
        for (const rawUpdate of emitUpdates) {
          const update = normalizeCompactionForClient(bridge, rawUpdate)
          const deferKey = deferWhileStreaming && shouldDeferWhileStreaming(update) ? update.toolCallId : undefined
          if (deferKey !== undefined) {
            bridge.pendingChildUpdates.set(deferKey, update)
            continue
          }
          if (!bridge.cardThrottle.shouldEmit(update, at)) {
            yield* log.debug(`[frame] coalesced ${update.sessionUpdate} (${update.toolCallId ?? "-"})`)
            continue
          }
          if (Option.isNone(turnNow) && !wasForeign && !foreignV2Opened && update.sessionUpdate !== "usage_update") {
            foreignV2Opened = true
            yield* emitRunningStateUpdate(bridge)
          }
          yield* log.debug(`[frame] emit ${update.sessionUpdate}`)
          yield* emitNotification("session/update", {
            sessionId: bridge.id,
            update: withChunkMessageId(bridge, update)
          })
          if (Option.isSome(turnNow) && CONTENT_UPDATES.has(update.sessionUpdate)) {
            turnNow.value.emittedContent = true
          }
        }
        if (!bridge.translator.isAssistantStreaming()) {
          yield* flushDeferredAssistantStream(bridge)
        }
        // Live subagent drill-down: rows surfaced child sessions — subscribe
        // their conversations and refresh the batch overview; settled children
        // are released the same way.
        for (const childId of result.newChildren ?? []) {
          yield* Effect.forkDetach(
            tolerate(bridge.serve.subscribeChild(childId), (cause) =>
              log.debug(`[frame] subscribeChild ${childId} failed: ${renderError(cause)}`)
            )
          )
          yield* armSubagentsSummary(bridge)
        }
        for (const childId of result.settledChildren ?? []) {
          yield* Effect.forkDetach(bridge.serve.unsubscribeChild(childId))
          yield* armSubagentsSummary(bridge)
        }
        for (const interaction of result.pendingInteractions ?? []) {
          yield* Effect.forkDetach(
            handlePendingInteraction(bridge, interaction).pipe(
              // catchCause, not tolerate: a defect escaping an interaction's
              // fallback path must still land in the log, not vanish with the
              // detached fiber (pre-rewrite logged every fire-and-forget failure).
              Effect.catchCause((cause) => log.warn(`[interaction] failed: ${renderError(cause)}`))
            )
          )
        }
        // A foreign Turn's buffered text becomes its card exactly when the Turn
        // ends — complete, cancelled, or failed (a partial report beats none).
        if (Option.isNone(turnNow)) {
          if (foreignEnded) {
            yield* flushForeignText(bridge)
          }
          if ((wasForeign || foreignV2Opened) && !nowForeign) {
            const foreignStopReason = result.turnFailed
              ? "error"
              : result.turnCancelled === true
                ? "cancelled"
                : "end_turn"
            const foreignError = result.turnFailed
              ? errorPayload(result.errorMessage ?? "Turn execution failed in daemon", -32603, result.errorData)
              : undefined
            yield* emitIdleStateUpdate(bridge, foreignStopReason, foreignError)
          }
        }
        if (result.turnFailed) {
          const msg = result.errorMessage ?? "Turn execution failed in daemon"
          const active = yield* Ref.get(bridge.turn)
          if (
            Option.isSome(active) &&
            deps.recovery !== undefined &&
            !active.value.emittedContent &&
            !active.value.retried &&
            RECOVERABLE_TURN_FAILURES.some((signature) => msg.includes(signature))
          ) {
            // Transparent single retry (issue #21): a Turn that failed before
            // it showed anything gets one more attempt once the session is
            // recovered — or its failure, when recovery finds nothing to do.
            active.value.retried = true
            yield* Effect.forkDetach(recoverAndRetry(bridge, active.value, msg))
            return
          }
          yield* failTurn(bridge, msg, result.errorData)
          return
        }
        if (result.turnCancelled === true) {
          yield* endTurn(bridge, "cancelled")
          return
        }
        if (result.turnComplete) {
          if (yield* holdIfSubagentsOrWakeActive(bridge)) return
          yield* onTurnComplete(bridge)
          return
        }
        const active = yield* Ref.get(bridge.turn)
        if (Option.isSome(active) && active.value.awaitingSubagents) {
          if (bridge.translator.hasForegroundTurn()) {
            active.value.awaitingSubagents = false
            yield* clearQuiet(bridge)
            return
          }
          if (!bridge.translator.hasRunningBackgroundWork()) {
            yield* armSubagentWakeGrace(bridge)
            return
          }
          yield* clearQuiet(bridge)
          return
        }
        if (result.hasActiveWork) {
          yield* clearQuiet(bridge)
          return
        }
        if (result.assistantSettled) {
          if (bridge.translator.hasRunningBackgroundWork() || bridge.translator.hasUndeliveredBackgroundResult()) {
            yield* clearQuiet(bridge)
            return
          }
          yield* armQuietWindow(bridge)
          return
        }
        if (result.updates.length > 0) {
          yield* clearQuiet(bridge)
        }
      })

  /**
   * Frames of a subscribed child conversation → live activity on its parent
   * subagent card. Pure card updates: child frames never touch turn lifecycle
   * state (the parent conversation owns the turn) — they only mark sawUpdate
   * and clear the quiet window, exactly like any other visible activity.
   */
  const onChildFrame =
    (bridge: BridgeSession) =>
    (childSessionId: string, payload: unknown): Effect.Effect<void, PlatformError> =>
      Effect.gen(function* () {
        bridge.lastFrameAt = yield* Clock.currentTimeMillis
        yield* log.debug(`[child-frame] ${childSessionId}: ${JSON.stringify(payload).slice(0, 120)}`)
        const result = bridge.translator.foldChild(childSessionId, payload)
        if (result.updates.length === 0) return
        const turnNow = yield* Ref.get(bridge.turn)
        if (Option.isSome(turnNow)) {
          turnNow.value.sawUpdate = true
          if (bridge.translator.isAssistantStreaming()) {
            for (const update of result.updates) {
              if (update.toolCallId !== undefined) {
                bridge.pendingChildUpdates.set(update.toolCallId, update)
              }
            }
            yield* clearQuiet(bridge)
            return
          }
        }
        let emitted = 0
        const at = yield* Clock.currentTimeMillis
        for (const update of result.updates) {
          if (!bridge.cardThrottle.shouldEmit(update, at)) {
            yield* log.debug(`[child-frame] coalesced ${update.sessionUpdate} (${update.toolCallId ?? "-"})`)
            continue
          }
          emitted++
          yield* log.debug(`[child-frame] emit ${update.sessionUpdate} (${update.toolCallId ?? "-"})`)
          yield* emitNotification("session/update", {
            sessionId: bridge.id,
            update: withChunkMessageId(bridge, update)
          })
        }
        if (emitted > 0) {
          yield* clearQuiet(bridge)
        }
      })

  const onLifecycle =
    (bridge: BridgeSession) =>
    (payload: unknown): Effect.Effect<void> =>
      Effect.gen(function* () {
        bridge.lastFrameAt = yield* Clock.currentTimeMillis
        const raw = JSON.stringify(payload)
        yield* log.debug(`[lifecycle] ${raw.slice(0, 300)}`)
        // A runtime state change ends whatever Turn the daemon was running on
        // its own.
        const wasForeign = yield* Ref.getAndSet(bridge.foreignTurn, false)
        bridge.foreignText = ""
        const hasTurn = Option.isSome(yield* Ref.get(bridge.turn))
        const p = payload as { state?: string; lastError?: { message?: string; code?: string } | null; error?: string }
        if (p.state === "faulted" || p.lastError) {
          const msg = p.lastError?.message || p.error || "daemon session faulted"
          const fullMsg = `Daemon error: ${msg}`
          const errorData = extractTurnErrorData(p.lastError, msg)
          if (!hasTurn && wasForeign) {
            yield* emitIdleStateUpdate(bridge, "error", errorPayload(fullMsg, -32603, errorData))
          }
          yield* failTurn(bridge, fullMsg, errorData)
          return
        }
        if (p.state === "ready") {
          // The restart this Bridge asked for is done; lifecycle is the daemon's own again.
          yield* Ref.set(bridge.recovering, false)
          return
        }
        if (yield* Ref.get(bridge.recovering)) return
        if (p.state === "stopping" || p.state === "unloaded") {
          if (!hasTurn && wasForeign) yield* emitIdleStateUpdate(bridge, "end_turn")
          yield* endTurn(bridge, "end_turn")
        }
      })

  const onClosed =
    (bridge: BridgeSession) =>
    (reason: string): Effect.Effect<void> =>
      Effect.gen(function* () {
        const wasForeign = yield* Ref.getAndSet(bridge.foreignTurn, false)
        bridge.foreignText = ""
        const turnNow = yield* Ref.get(bridge.turn)
        if (Option.isSome(turnNow) && !turnNow.value.sawUpdate) {
          yield* failTurn(bridge, `Connection closed before response: ${reason}`)
        } else if (Option.isNone(turnNow) && wasForeign) {
          yield* emitIdleStateUpdate(bridge, "end_turn")
        } else {
          yield* endTurn(bridge, "end_turn")
        }
      })

  const onRequest =
    (bridge: BridgeSession) =>
    (channelName: string, name: string, arg: unknown): Effect.Effect<unknown> =>
      Effect.gen(function* () {
        yield* log.debug(`[server-request] ${channelName}.${name}: ${JSON.stringify(arg)?.slice(0, 500)}`)
        if (name.toLowerCase().includes("permission")) {
          const rawArg = readPermissionServerRequest(arg)
          const rawOptions = rawArg.options ?? []
          const mapped = mapPermissionOptions(rawOptions)
          const params = buildPermissionParams(
            bridge.id,
            { toolName: rawArg.toolName, options: rawOptions } as Record<string, unknown>,
            bridge.translator.getLatestActiveToolCallId()
          )
          const answer = yield* tolerate(clientRequest("session/request_permission", params), (cause) =>
            log.warn(`[server-request] request_permission threw: ${renderError(cause)}`)
          )
          if (answer !== undefined) {
            const chosen = extractPermissionOptionId(
              answer as { outcome?: { outcome?: string; optionId?: string }; optionId?: string },
              rawOptions,
              mapped
            )
            const daemonOption = rawOptions.find((o) => String(o.optionId ?? o.id) === chosen)
            return rawArg.interactionId !== undefined
              ? { interactionId: rawArg.interactionId, answer: daemonOption ?? { optionId: chosen } }
              : { answer: daemonOption ?? { optionId: chosen } }
          }
          const allowOpt = rawOptions[0]
          return rawArg.interactionId !== undefined
            ? { interactionId: rawArg.interactionId, answer: allowOpt ?? { optionId: DEFAULT_ALLOW_OPTION_ID } }
            : { answer: allowOpt ?? { optionId: DEFAULT_ALLOW_OPTION_ID } }
        }
        // Unknown server request — acknowledge with empty object (logged above).
        return {}
      })

  // ---- interactions ----

  const handlePendingInteraction = (bridge: BridgeSession, interaction: PendingInteraction): Effect.Effect<void> =>
    Effect.gen(function* () {
      if (bridge.handledInteractions.has(interaction.interactionId)) return
      bridge.handledInteractions.add(interaction.interactionId)
      yield* log.debug(`[interaction] pending interaction ${interaction.interactionId} (kind=${interaction.kind})`)
      if (isSoftGate(interaction)) {
        yield* log.debug(
          `[interaction] ignored soft-gated interaction ${interaction.interactionId} (kind=${interaction.kind})`
        )
        return
      }
      const rawPayload = (interaction.payload ?? {}) as Record<string, unknown>
      if (isElicitation(interaction)) {
        yield* runElicitation(bridge, interaction.interactionId, rawPayload)
      } else {
        yield* runPermission(bridge, interaction.interactionId, rawPayload)
      }
    })

  const runElicitation = (
    bridge: BridgeSession,
    interactionId: string,
    rawPayload: Record<string, unknown>
  ): Effect.Effect<void> =>
    Effect.gen(function* () {
      yield* log.debug(`[interaction] routing to elicitation/create for ${interactionId}`)
      const questions = extractElicitationQuestions({ interactionId, kind: "userInput", payload: rawPayload })
      const params = buildElicitationParams(bridge.id, questions, rawPayload)
      const answer = yield* tolerate(clientRequest("elicitation/create", params), (cause) =>
        Effect.gen(function* () {
          yield* log.warn(`[interaction] elicitation/create threw: ${renderError(cause)}`)
          yield* tolerate(
            bridge.serve.resolveInteraction(interactionId, { action: "cancel", optionId: "deny" }),
            (fallback) => log.warn(`[interaction] fallback cancel resolution failed: ${renderError(fallback)}`)
          )
        })
      )
      if (answer === undefined) return // fallback resolution already ran
      const resolve = buildElicitationResolve(
        answer as { action?: string; content?: Record<string, unknown> } | null,
        questions
      )
      yield* log.debug(`[interaction] resolving elicitation ${interactionId} with ${JSON.stringify(resolve)}`)
      yield* tolerate(bridge.serve.resolveInteraction(interactionId, resolve), (cause) =>
        log.warn(`[interaction] resolveInteraction failed: ${renderError(cause)}`)
      )
    })

  const runPermission = (
    bridge: BridgeSession,
    interactionId: string,
    rawPayload: Record<string, unknown>
  ): Effect.Effect<void> =>
    Effect.gen(function* () {
      const rawOptions = (rawPayload.options as Array<Record<string, unknown>> | undefined) ?? []
      const params = buildPermissionParams(bridge.id, rawPayload, bridge.translator.getLatestActiveToolCallId())
      yield* log.debug(`[interaction] requesting permission from client for ${params.toolCall.toolCallId}`)
      const answer = yield* tolerate(clientRequest("session/request_permission", params), (cause) =>
        Effect.gen(function* () {
          yield* log.warn(`[interaction] request_permission threw: ${renderError(cause)}`)
          const fallbackOpt = rawOptions[0]?.optionId ?? DEFAULT_ALLOW_OPTION_ID
          yield* tolerate(bridge.serve.resolveInteraction(interactionId, { optionId: fallbackOpt }), (fallback) =>
            log.warn(`[interaction] fallback resolution failed: ${renderError(fallback)}`)
          )
        })
      )
      if (answer === undefined) return // fallback resolution already ran
      const chosen = extractPermissionOptionId(
        answer as { outcome?: { outcome?: string; optionId?: string }; optionId?: string },
        rawOptions,
        params.options
      )
      yield* log.debug(`[interaction] resolving ${interactionId} with optionId=${chosen}`)
      yield* tolerate(bridge.serve.resolveInteraction(interactionId, { optionId: chosen }), (cause) =>
        log.warn(`[interaction] resolveInteraction failed: ${renderError(cause)}`)
      )
    })

  // ---- session registry ----

  const createBridgeSession = (cwd: string, explicitSessionId?: string): Effect.Effect<BridgeSession> =>
    Effect.gen(function* () {
      const bridge: BridgeSession = {
        id: explicitSessionId ?? "",
        serve: undefined as never,
        // debugSync, not debug: the translator folds synchronously, so it needs
        // a sink that writes now — `void log.debug(...)` would only build the
        // Effect and drop the line. Same gate and stderr sink.
        translator: new FrameTranslator((...parts) => log.debugSync(...parts)),
        cardThrottle: new SubagentCardThrottle(),
        pendingChildUpdates: new Map(),
        models: [],
        skills: [],
        handledInteractions: new Set<string>(),
        emittedCompactions: new Set<string>(),
        turn: Ref.makeUnsafe(Option.none()),
        quietFiber: Ref.makeUnsafe(Option.none()),
        summaryFiber: Ref.makeUnsafe(Option.none()),
        dumpRef: Ref.makeUnsafe(false),
        foreignTurn: Ref.makeUnsafe(false),
        foreignText: "",
        foreignSeq: 0,
        recovering: Ref.makeUnsafe(false),
        lastFrameAt: yield* Clock.currentTimeMillis
      }
      const serve = yield* deps.sessions.create(cwd, {
        onConversationFrame: onConversationFrame(bridge),
        onChildFrame: onChildFrame(bridge),
        onLifecycle: onLifecycle(bridge),
        onRequest: onRequest(bridge),
        onClosed: onClosed(bridge)
      })
      bridge.serve = serve
      return bridge
    })

  const sessionAvailableCommands = (bridge: BridgeSession) =>
    buildAvailableCommands(bridge.slashCommands ?? [], bridge.skills, {
      protocolVersion: clientCaps.protocolVersion
    })

  const emitAvailableCommands = (bridge: BridgeSession): Effect.Effect<void, PlatformError> =>
    emitNotification("session/update", {
      sessionId: bridge.id,
      update: {
        sessionUpdate: "available_commands_update",
        availableCommands: sessionAvailableCommands(bridge)
      }
    })

  /**
   * Advertises available slash commands and skills to the ACP client.
   *
   * Emits immediately, and forks a detached 100ms delayed emission.
   * The delay is required because T3 Code's AcpSessionRuntime gates session/load
   * (`loadingThisSession = true`) and drops any session/update notifications received
   * before the session/load or session/new RPC response returns.
   * See .repos/t3code/packages/provider-acp/src/server/AcpSessionRuntime.ts
   */
  const advertiseCommands = (bridge: BridgeSession): Effect.Effect<void, PlatformError> =>
    Effect.gen(function* () {
      yield* emitAvailableCommands(bridge)
      yield* Effect.forkDetach(
        Effect.sleep("100 millis").pipe(
          Effect.andThen(emitAvailableCommands(bridge)),
          Effect.catchCause((cause) => log.debug(`[commands] delayed update failed: ${renderError(cause)}`))
        )
      )
    })

  const openBridgeSession = (
    method: string,
    bridge: BridgeSession,
    mcpServers?: McpServer[],
    resumeSessionId?: string
  ) =>
    Effect.gen(function* () {
      if (resumeSessionId === undefined) {
        return yield* bridge.serve.createSession(undefined, mcpServers)
      }
      const aliasedDaemonId = yield* readSessionAlias(resumeSessionId)
      const resumeTarget = aliasedDaemonId ?? (isDaemonSessionId(resumeSessionId) ? resumeSessionId : undefined)
      if (resumeTarget === undefined) {
        yield* log.debug(
          `[${method}] legacy non-daemon sessionId ${resumeSessionId} has no alias — opening fresh daemon session`
        )
        const created = yield* bridge.serve.createSession(undefined, mcpServers)
        if (created.daemonSessionId !== "" && created.daemonSessionId !== resumeSessionId) {
          yield* writeSessionAlias(resumeSessionId, created.daemonSessionId)
        }
        return created
      }
      const resumed = yield* Effect.result(bridge.serve.resumeSession(resumeTarget, mcpServers))
      if (Result.isSuccess(resumed)) return resumed.success
      const err = resumed.failure
      if (aliasedDaemonId !== undefined || isUnresumableSessionMessage(err.message, method)) {
        yield* log.debug(
          `[${method}] resumeSession(${resumeTarget}) could not restore (${err.message}) — creating fresh daemon session for ${resumeSessionId}`
        )
        const created = yield* bridge.serve.createSession(undefined, mcpServers)
        if (created.daemonSessionId !== "" && created.daemonSessionId !== resumeSessionId) {
          yield* writeSessionAlias(resumeSessionId, created.daemonSessionId)
        }
        return created
      }
      return yield* err
    })

  const initializeSession = (
    method: string,
    bridge: BridgeSession,
    mcpServers?: McpServer[],
    resumeSessionId?: string
  ): Effect.Effect<unknown, AcpMethodError | PlatformError> =>
    Effect.gen(function* () {
      const opened = yield* openBridgeSession(method, bridge, mcpServers, resumeSessionId).pipe(
        Effect.tapError(() => bridge.serve.dispose),
        Effect.mapError((cause) => {
          const message = cause.message
          const notFound = resumeSessionId !== undefined && /not found|unavailable/i.test(message)
          return new AcpMethodError({ method, message, ...(notFound ? { code: -32002 } : {}) })
        })
      )
      if (bridge.id === "") {
        bridge.id =
          typeof opened.daemonSessionId === "string" && opened.daemonSessionId !== ""
            ? opened.daemonSessionId
            : crypto.randomUUID()
      }
      bridgeSessions.set(bridge.id, bridge)
      let models = opened.models
      let current = opened.currentModel
      if (models.length === 0) {
        yield* log.debug(
          `[${method}] daemon advertised no models — falling back to catalog+presence (#33684 extraction)`
        )
        models = yield* deps.fallbackModels
      }
      bridge.models = models
      bridge.skills = opened.skills ?? []
      bridge.slashCommands = ensureCompactCommand(opened.slashCommands ?? [])
      bridge.currentMode = opened.currentMode ?? bridge.currentMode
      const currentModel = current
        ? (models.find((m) => `${m.providerId}/${m.modelId}` === current || m.modelId === current) ?? models[0])
        : models[0]
      if (currentModel !== undefined) {
        bridge.modelSelection = { providerId: currentModel.providerId, modelId: currentModel.modelId }
        bridge.thoughtLevel =
          bridge.thoughtLevel ?? currentModel.reasoningDefaultLevel ?? currentModel.reasoningLevels?.[0]?.value ?? "max"
      }
      const modelsAcp = modelsToAcp(models, current)
      yield* log.debug(
        `[${method}] session=${bridge.id} daemon=${opened.daemonSessionId} models=${modelsAcp.availableModels.map((m) => m.modelId).join(", ")} skills=${bridge.skills.length}`
      )
      yield* advertiseCommands(bridge)
      const rawProj = (opened.raw as { projection?: { contextUsed?: number; contextWindow?: number } } | undefined)
        ?.projection
      const initialUsed = rawProj?.contextUsed ?? 0
      const initialSize = currentModel?.contextWindow ?? rawProj?.contextWindow ?? 200_000
      yield* emitNotification("session/update", {
        sessionId: bridge.id,
        update: { sessionUpdate: "usage_update", used: initialUsed, size: initialSize }
      })
      return {
        sessionId: bridge.id,
        models: modelsAcp,
        configOptions: buildConfigOptions(bridge),
        availableCommands: sessionAvailableCommands(bridge),
        _meta: { t3SessionLoadReady: "replay_idle" }
      }
    })

  const selectModel = (bridge: BridgeSession, value: string): Effect.Effect<void, PlatformError> =>
    Effect.gen(function* () {
      const slash = Math.max(value.lastIndexOf("/"), value.lastIndexOf("\\"))
      bridge.modelSelection =
        slash >= 0
          ? { providerId: value.slice(0, slash), modelId: value.slice(slash + 1) }
          : { providerId: "", modelId: value }
      const model = bridge.models.find(
        (m) => m.providerId === bridge.modelSelection?.providerId && m.modelId === bridge.modelSelection?.modelId
      )
      if (model?.reasoningDefaultLevel) {
        bridge.thoughtLevel = model.reasoningDefaultLevel
      }
      const options = buildConfigOptions(bridge)
      yield* emitNotification("session/update", {
        sessionId: bridge.id,
        update: { sessionUpdate: "config_option_update", configOptions: options }
      })
      const newSize = model?.contextWindow ?? 200_000
      yield* emitNotification("session/update", {
        sessionId: bridge.id,
        update: {
          sessionUpdate: "usage_update",
          used: bridge.lastUsage ? bridge.lastUsage.inputTokens + bridge.lastUsage.outputTokens : 0,
          size: newSize
        }
      })
    })

  // ---- method dispatch ----

  const dispatch = (
    method: string,
    params: Record<string, unknown>
  ): Effect.Effect<unknown, AcpMethodError | PlatformError> =>
    Effect.gen(function* () {
      switch (method) {
        case "initialize": {
          clientCaps = parseClientCapabilities(params)
          return buildInitializeResult(clientCaps.protocolVersion)
        }
        case "authenticate":
        case "auth/authenticate": {
          // The daemon owns credentials — nothing to do.
          return {}
        }
        case "session/load":
        case "session/resume":
        case "session/new": {
          const rawCwd = typeof params.cwd === "string" && params.cwd !== "" ? params.cwd : process.cwd()
          const cwd = sessionPath(rawCwd, wsl(), wslDistro())
          const existingId =
            typeof params.sessionId === "string" && params.sessionId !== "" ? params.sessionId : undefined
          const bridge = existingId !== undefined ? bridgeSessions.get(existingId) : undefined
          const mcpServers = decodeMcpServers(params.mcpServers)
          if (bridge !== undefined) {
            // An empty or absent list keeps the servers the session has: the
            // Client that configures none never had any to lose, and this is
            // the only record of them (issue #26).
            if (mcpServers.length > 0) {
              yield* tolerate(bridge.serve.setMcpServers(mcpServers), (cause) =>
                log.debug(`[${method}] setMcpServers failed: ${renderError(cause)}`)
              )
            }
            yield* advertiseCommands(bridge)
            return {
              sessionId: bridge.id,
              models: modelsToAcp(
                bridge.models,
                bridge.modelSelection
                  ? `${bridge.modelSelection.providerId}/${bridge.modelSelection.modelId}`
                  : undefined
              ),
              configOptions: buildConfigOptions(bridge),
              availableCommands: sessionAvailableCommands(bridge),
              _meta: { t3SessionLoadReady: "replay_idle" }
            }
          }
          if (method !== "session/new" && existingId === undefined) {
            return yield* new AcpMethodError({ method, message: `${method} requires sessionId`, code: -32602 })
          }
          const created = yield* createBridgeSession(cwd, existingId)
          return yield* initializeSession(
            method,
            created,
            mcpServers,
            method !== "session/new" ? existingId : undefined
          )
        }
        case "session/prompt": {
          const sessionId = String(params.sessionId ?? "")
          const bridge = yield* getSession(sessionId)
          yield* emitAvailableCommands(bridge)
          const prompt = yield* decodePrompt(Array.isArray(params.prompt) ? params.prompt : []).pipe(
            Effect.mapError((cause) => new AcpMethodError({ method, message: cause.message }))
          )
          // If the user triggered a skill via T3 Code's /skill:<name> syntax, format it with
          // the skill's file link so the ZCode daemon recognizes it as a skill mention.
          const promptPayload = rewriteSkillMention(prompt.text, bridge.skills)
          const attachments: PromptAttachment[] = prompt.images.map((img, index) => {
            const mimeType = img.mimeType || "image/png"
            const ext = mimeType.split("/")[1] || "png"
            return {
              kind: "image",
              filename: `image_${index + 1}.${ext}`,
              mimeType,
              ...(img.data ? { dataBase64: img.data } : {}),
              ...(img.uri && img.uri.startsWith("file://") ? { localPath: img.uri.replace("file://", "") } : {})
            }
          })
          const modelSelection =
            bridge.modelSelection !== undefined
              ? {
                  providerId: bridge.modelSelection.providerId,
                  modelId: bridge.modelSelection.modelId,
                  ...(bridge.thoughtLevel !== undefined ? { options: { reasoningLevel: bridge.thoughtLevel } } : {})
                }
              : undefined
          const compactCmd = attachments.length === 0 ? parseCompactCommand(prompt.text) : undefined
          const attempt: PromptAttempt = {
            prompt: promptPayload,
            modelSelection,
            attachments: attachments.length > 0 ? attachments : undefined,
            ...(compactCmd !== undefined ? { isCompact: true, compactInstructions: compactCmd.instructions } : {})
          }
          // Pre-flight (issue #21): a Turn that crashed earlier may have left
          // open tool parts behind. Before startTurn(), so that anything the
          // recovery makes the daemon emit lands in the finished Turn's state
          // rather than the new one's. Skipped while a Turn may still be
          // running — its open tool parts are not orphans.
          if (!(yield* turnMayBeInFlight(bridge))) {
            yield* recoverSession(bridge, "pre-flight")
          }
          bridge.handledInteractions.clear()
          bridge.pendingChildUpdates.clear()
          bridge.pendingSummaryText = undefined
          bridge.translator.startTurn()
          // Whatever a foreign Turn left buffered is stale — our prompt owns
          // the stream from here (a foreign Turn that was still ending when
          // this prompt was sent had its frames flushed or dropped above).
          bridge.foreignText = ""
          yield* Ref.set(bridge.foreignTurn, false)
          const sendResult = yield* (
            attempt.isCompact
              ? bridge.serve.sendCompact(attempt.modelSelection, attempt.compactInstructions)
              : bridge.serve.sendPrompt(attempt.prompt, attempt.modelSelection, attempt.attachments)
          ).pipe(Effect.mapError((cause) => new AcpMethodError({ method, message: cause.message })))
          bridge.lastFrameAt = yield* Clock.currentTimeMillis
          bridge.translator.setExpectedSourceCommandId(sendResult.inputId)
          // Turn lifecycle: the Deferred is completed from frame handlers.
          const state: TurnState = {
            deferred: Deferred.makeUnsafe<string, AcpMethodError>(),
            sawUpdate: false,
            attempt,
            emittedContent: false,
            retried: false,
            continuations: 0,
            continuationPending: false,
            awaitingSubagents: false
          }
          yield* Ref.set(bridge.turn, Option.some(state))
          yield* emitTurnAccepted(bridge, sendResult.inputId)
          state.initialGuard = yield* Effect.forkScoped(
            Effect.gen(function* () {
              yield* Effect.sleep(turnTimeoutMs)
              if (!state.sawUpdate) {
                // NOT failTurn(): it runs stopFibers, which interrupts
                // state.initialGuard — this very fiber — and a fiber awaiting
                // its own interruption deadlocks, so the deferred would never
                // resolve (the pre-rewrite version cleared its own timer with
                // clearTimeout, which is self-safe in JS). Take the turn and
                // complete the deferred directly; sawUpdate=false implies the
                // quiet fiber was never armed, so there is nothing else to stop.
                const taken = yield* takeTurn(bridge)
                if (Option.isSome(taken)) {
                  const message = `Turn timed out: no response received from daemon within ${turnTimeoutMs}ms`
                  yield* emitIdleStateUpdate(bridge, "error", errorPayload(message))
                  yield* log.debug(`[acp] turn failed: no daemon response within ${turnTimeoutMs}ms`)
                  Deferred.doneUnsafe(state.deferred, Effect.fail(new AcpMethodError({ method, message })))
                }
              }
            })
          )
          yield* log.debug(`[prompt] turn started (inputId=${sendResult.inputId})`)
          // Silence watchdog (the lost-completion hang, live incident
          // sess_822a0372 14 ธ.ค. 2026): once a frame has been seen, every
          // end path but the completion frame itself is guarded by the same
          // translator state that frame was supposed to clear — so a
          // completion lost in transit (a silently half-open socket, a
          // dropped frame — the daemon stops emitting the moment its turn
          // ends) parks the prompt on "Working" forever. After staleFrameMs
          // with no daemon frame at all, resync the conversation: the daemon
          // replays its current rows and the turnHeader state in them ends
          // the turn here exactly like a live completion frame — while a
          // still-running turn is folded as running and left alone, which
          // makes the resync safe mid-turn (long-silent tool runs included).
          // The resync runs detached so an endTurn landing mid-resync (the
          // healed snapshot's own doing) cannot interrupt it half-done.
          state.liveness = yield* Effect.forkScoped(
            Effect.gen(function* () {
              while (true) {
                const idleFor = (yield* Clock.currentTimeMillis) - bridge.lastFrameAt
                if (idleFor < staleFrameMs) {
                  yield* Effect.sleep(staleFrameMs - idleFor)
                  continue
                }
                yield* log.warn(
                  `[acp] no daemon frame for ${Math.round(idleFor / 1000)}s with the turn still open — resyncing the conversation for the daemon's turn state`
                )
                yield* Effect.forkDetach(bridge.serve.resyncConversation)
                yield* Effect.sleep(staleFrameMs)
              }
            })
          )
          const stopReason = yield* Deferred.await(state.deferred)
          yield* log.debug(`[prompt] turn promise resolved (${stopReason})`)
          return {
            stopReason,
            ...(bridge.lastUsage !== undefined ? { usage: bridge.lastUsage } : {})
          }
        }
        case "session/set_model": {
          const sessionId = String(params.sessionId ?? "")
          const bridge = yield* getSession(sessionId)
          yield* selectModel(bridge, String(params.modelId ?? ""))
          return { configOptions: buildConfigOptions(bridge) }
        }
        case "session/set_config_option": {
          // t3code sends {sessionId, configId, value} (SetSessionConfigOptionRequest);
          // the response MUST carry the updated configOptions array.
          const sessionId = String(params.sessionId ?? "")
          const bridge = yield* getSession(sessionId)
          const optionId = String(params.configId ?? params.configOptionId ?? params.id ?? "")
          const value = String(params.value ?? params.currentValue ?? "")
          yield* log.debug(`[config] set ${optionId} = ${value}`)
          if (optionId === "model") {
            yield* selectModel(bridge, value)
            return { configOptions: buildConfigOptions(bridge) }
          }
          if (
            optionId === "thought" ||
            optionId === "reasoning" ||
            optionId === "thinking_level" ||
            optionId === "thinking"
          ) {
            bridge.thoughtLevel = value
            const options = buildConfigOptions(bridge)
            yield* emitNotification("session/update", {
              sessionId: bridge.id,
              update: { sessionUpdate: "config_option_update", configOptions: options }
            })
            return { configOptions: options }
          }
          if (optionId === "mode") {
            yield* tolerate(bridge.serve.setMode(value), (cause) =>
              log.debug(`[config] setMode failed: ${renderError(cause)}`)
            )
            bridge.currentMode = value
            const options = buildConfigOptions(bridge)
            yield* emitNotification("session/update", {
              sessionId: bridge.id,
              update: { sessionUpdate: "config_option_update", configOptions: options }
            })
            return { configOptions: options }
          }
          return yield* new AcpMethodError({ method, message: `unknown config option ${optionId}`, code: -32602 })
        }
        case "session/set_mode": {
          const sessionId = String(params.sessionId ?? "")
          const bridge = yield* getSession(sessionId)
          const modeId = String(params.modeId ?? "")
          yield* tolerate(bridge.serve.setMode(modeId), (cause) =>
            log.debug(`[session/set_mode] failed: ${renderError(cause)}`)
          )
          bridge.currentMode = modeId
          return {}
        }
        case "session/cancel": {
          const sessionId = String(params.sessionId ?? "")
          const bridge = bridgeSessions.get(sessionId)
          if (bridge === undefined) return {}
          yield* tolerate(bridge.serve.sendCommand("stop", {}), (cause) =>
            log.debug(`[cancel] stop rejected: ${renderError(cause)}`)
          )
          yield* endTurn(bridge, "cancelled")
          if (Option.isNone(yield* Ref.get(bridge.turn)) && (yield* Ref.getAndSet(bridge.foreignTurn, false))) {
            bridge.foreignText = ""
            yield* emitIdleStateUpdate(bridge, "cancelled")
          }
          return {}
        }
        case "session/close":
        case "session/unload": {
          // Release the session's Daemon runtime, channel, and registry entry.
          // T3 sends `session/close` when `sessionCapabilities.close` is
          // advertised; other clients send `session/unload`.
          const sessionId = String(params.sessionId ?? "")
          yield* unloadSession(sessionId, method)
          return {}
        }
        default:
          return yield* new AcpMethodError({ method, message: `unsupported ACP method ${method}`, code: -32601 })
      }
    }).pipe(Effect.scoped)

  const unloadSession = (sessionId: string, reason: string): Effect.Effect<void> =>
    Effect.gen(function* () {
      const bridge = bridgeSessions.get(sessionId)
      if (bridge === undefined) return
      yield* endTurn(bridge, "cancelled")
      bridgeSessions.delete(sessionId)
      yield* bridge.serve.dispose
      yield* log.debug(`[session] unloaded ${sessionId} (${reason})`)
    })

  const disposeAll: Effect.Effect<void> = Effect.suspend(() =>
    Effect.forEach([...bridgeSessions.keys()], (sessionId) => unloadSession(sessionId, "shutdown"), {
      concurrency: "unbounded",
      discard: true
    })
  )

  return AcpServer.of({
    handle: (method, params) =>
      dispatch(method, params).pipe(
        Effect.mapError((cause) =>
          cause instanceof AcpMethodError ? cause : new AcpMethodError({ method, message: renderError(cause) })
        )
      ),
    disposeAll
  })
}
