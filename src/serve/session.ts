/**
 * Session layer over the daemon channel — mirrors the owner's PR #34713
 * adapter (zcodeServeConnection.ts): project resolution by cwd, workspace
 * initialize, createSession (models come from the daemon), subscribe
 * foreground conversation frames, sendPrompt, interaction resolution.
 *
 * Channel names: "zcode-session" (createSession) and "zcode-agent"
 * (initialize, subscribeConversationV4, sendPrompt, sendConversationCommandV4,
 * readSession, setMode, resolveInteraction …).
 *
 * The pre-rewrite fire-and-forget `void this.subscribeConversation(...)` is
 * now a detached fiber whose failure is logged, and `saveProject` /
 * `createSession` results are decoded with tolerant Schemas instead of
 * four-shape `as` probing. Each session owns an internal Scope holding its
 * WS channel; `dispose` stops the session's Daemon runtime and closes that
 * channel (used by `session/close`, `session/unload`, and shutdown).
 *
 * Channel recovery (issue #5): the memoized Channel and Daemon connection are
 * no longer trusted forever. A channel close invalidates every cached
 * artifact; each channel dispatch re-checks the daemon's local status file
 * for a restarted daemon (pid/startedAt/port change); a Turn dispatch runs a
 * sub-second round-trip probe first to catch silent half-open sockets; and
 * reconnection runs on a bounded budget — if the Daemon stays unreachable the
 * Bridge exits non-zero so the Client's runtime recovery restarts it.
 */
import { Clock, Context, Effect, Exit, Layer, Option, Ref, Result, Schema, Semaphore } from "effect"
import { existsSync } from "node:fs"
import * as ScopeType from "effect/Scope"
import * as Socket from "effect/socket/Socket"
import { ChannelClosed, RpcError, RpcTimeout, SessionError, renderError, tolerate } from "../errors.ts"
import { envHttp2StdioNode, envHttp2StdioScript } from "../config.ts"
import { Log } from "../log.ts"
import { ChannelClient, type ServerRequestHandler } from "./channel.ts"
import { Daemon, type DaemonConnection, type ServerStatus } from "./daemon.ts"
import { BridgeExit } from "./bridge.ts"
import type { McpServer } from "../acp/protocol.ts"

const CLIENT_ID = "zcode-serve-acp"

export interface AvailableModel {
  providerId: string
  modelId: string
  label?: string
  providerLabel?: string
  contextWindow?: number
  reasoningLevels?: Array<{ value: string; label: string }>
  reasoningDefaultLevel?: string
}

export interface DiscoveredSkill {
  name: string
  description?: string
  path?: string
}

export interface PromptAttachment {
  kind: string
  filename: string
  mimeType: string
  sizeBytes?: number
  dataBase64?: string
  localPath?: string
}

export interface CreateSessionResult {
  daemonSessionId: string
  models: AvailableModel[]
  currentModel?: string
  currentMode?: string
  slashCommands?: Array<{ name: string; description?: string }>
  skills?: DiscoveredSkill[]
  raw: unknown
}

/**
 * One entry of a `session/subagents` result. Ground truth (server-core.js
 * 3.19.0): method id `sessionSubagents: "session/subagents"` (:13209), host
 * handler `listSessionSubagents` forwarding `{ sessionId, endedCursor,
 * endedLimit ?? 20 }` (:64180), entry schema :11705 — childSessionId, agentId?,
 * toolCallId? (the spawning Agent/Task tool call), subagentType, title,
 * summary?, startedAt?, endedAt?; running statuses `running|waiting|blocked`
 * (:11715), ended statuses `success|failed|cancelled|lost` (:11718).
 */
export interface SubagentEntry {
  childSessionId: string
  toolCallId?: string
  subagentType: string
  title?: string
  summary?: string
  status: string
}

/**
 * `session/subagents` result shape (zcodeSessionSubagentsResultSchema,
 * server-core.js 3.19.0:11721): revision, childSessionIds, running[], and a
 * paged ended{total, items, nextCursor?}. This bridge reads it while a turn
 * runs — for the batch overview the client sees and to bind child sessions
 * onto cards when subagent rows arrived without childSessionId.
 */
export interface SubagentsSnapshot {
  revision: number
  running: SubagentEntry[]
  ended: { total: number; items: SubagentEntry[] }
}

/**
 * Handler callbacks the host app wires into a session. `E` is the app's own
 * handler failure channel, threaded through to the channel client (where event
 * dispatch tolerates it and `onClose` may surface it); it is inferred from the
 * handlers passed to `ServeSessionFactory.create`, so the ACP server's typed
 * channels flow down without a cast. Defaults to `never` — a session whose
 * handlers cannot fail.
 */
export interface SessionHandlers<E = never> {
  onConversationFrame: (payload: unknown) => Effect.Effect<void, E>
  /** Frames of child conversations this session subscribed via subscribeChild. */
  onChildFrame: (childSessionId: string, payload: unknown) => Effect.Effect<void, E>
  onLifecycle: (payload: unknown) => Effect.Effect<void, E>
  onRequest: ServerRequestHandler<E>
  onClosed: (reason: string) => Effect.Effect<void, E>
}

export interface DaemonMcpServerHttp {
  name: string
  type: "http" | "sse"
  url: string
  headers: Array<{ name: string; value: string }>
  isolation: "session"
  alwaysLoad: true
}

export interface DaemonMcpServerStdio {
  name: string
  command: string
  args: string[]
  env: Array<{ name: string; value: string }>
  isolation: "session"
  alwaysLoad: true
}

export type DaemonMcpServer = DaemonMcpServerHttp | DaemonMcpServerStdio

/**
 * Result of `getSessionLifecycle` (channel `zcode-agent`): the daemon's
 * `session/lifecycle/getState`, `sessionLifecycleSnapshotSchema`. The host
 * handler ships in server-core.js 3.19.1 and 4.0.0 and answers null for a
 * daemon that has no such call. `state` is one of unloaded | starting |
 * ready | stopping | faulted.
 *
 * `generation` counts the runtimes this session has had in the current daemon
 * process: every creation runs through the lifecycle owner's `activate`,
 * which increments it (SessionLifecycleController, ZCode source v3.18.2), so
 * equal generations name the same runtime. A restarted daemon counts from 1
 * again.
 */
const LifecycleState = Schema.Literals(["unloaded", "starting", "ready", "stopping", "faulted"])
const LifecycleSnapshot = Schema.Struct({
  state: LifecycleState,
  generation: Schema.Finite
})
type LifecycleSnapshot = typeof LifecycleSnapshot.Type
const decodeLifecycleSnapshot = Schema.decodeUnknownOption(LifecycleSnapshot)

/**
 * Which daemon process a runtime lives in. `daemonKey` is its only
 * constructor — the phantom field makes a bare string impossible.
 */
type DaemonKey = string & { readonly _daemonKey: never }

/** A runtime the Bridge put the Client's MCP servers into: the daemon process it lives in and its lifecycle generation. */
interface McpAssertion {
  daemon: DaemonKey
  generation: number
}

/**
 * A daemon process, by what its status file says of it: a restart mints a new
 * pid and start time, and may a new port. A status that does not say both
 * cannot be told apart from a restarted one by its fields, so it is keyed by
 * the Bridge's connection epoch instead: the same connection keeps trusting
 * the runtime, and a reconnect — the only way a restart reaches the Bridge —
 * distrusts it.
 */
const daemonKey = (status: ServerStatus, connectionEpoch: number): DaemonKey =>
  (status.pid !== undefined && status.startedAt !== undefined
    ? `${status.host}:${status.port}|${status.pid}|${status.startedAt}`
    : `connection:${connectionEpoch}`) as DaemonKey

/**
 * The log line for a live runtime the Bridge is about to replace because it
 * cannot be trusted to hold the Client's MCP servers. Only what the Bridge
 * recorded tells why, and a wrong reason is worse than a broad one: the
 * runtime the Client's changed list leaves behind did not "come back".
 */
const replacingRuntime = (
  sessionId: string,
  count: number,
  asserted: Option.Option<McpAssertion>,
  daemon: DaemonKey,
  now: LifecycleSnapshot
): string => {
  const servers = `the Client's ${count} MCP server(s)`
  if (Option.isNone(asserted)) {
    return `[mcp] the runtime of session ${sessionId} was not made with ${servers} — their list changed since it was, or the Bridge never recorded it — replacing it`
  }
  const generations = `(generation ${asserted.value.generation} → ${now.generation})`
  return asserted.value.daemon === daemon
    ? `[mcp] the daemon replaced the runtime of session ${sessionId} ${generations}, without ${servers} — replacing it`
    : `[mcp] the daemon restarted, and session ${sessionId} came back ${generations} without ${servers} — replacing that runtime`
}

/** Stopping and recreating a runtime (MCP servers reconnect) takes seconds; createSession allows the same 150s. */
const RUNTIME_TIMEOUT_MS = 150_000
const LIFECYCLE_TIMEOUT_MS = 15_000
/** How long a runtime another party is creating or releasing gets to settle before the Bridge acts on it. */
const LIFECYCLE_SETTLE_BUDGET_MS = 20_000
const LIFECYCLE_SETTLE_POLL_MS = 250

/**
 * WSL2 NAT splits the loopback: an MCP server the client bound to
 * `127.0.0.1:<port>` on Windows is unreachable from the daemon inside the
 * distro (the daemon log shows "Version negotiation probe failed: fetch
 * failed"). A stdio server does not have this problem — the daemon spawns it
 * through WSL→Windows interop, the same boundary wsl.exe itself crosses — so
 * a loopback http/sse server is rewritten to one: Windows node.exe running
 * the relay script (assets/mcp-stdio-relay.mjs, copied by scripts/install.sh
 * to a Windows-readable path), which the daemon drives over stdio while the
 * relay POSTs to the original URL from the Windows side, where 127.0.0.1 is
 * the client's server. Config rides on argv because env does not cross the
 * WSL→Windows boundary without WSLENV.
 */
const HTTP2STDIO_NODE_DEFAULT = "/mnt/c/Program Files/nodejs/node.exe"
/** Where scripts/install.sh copies assets/mcp-stdio-relay.mjs. */
const HTTP2STDIO_SCRIPT_DEFAULT = "/mnt/c/Users/jame1/OpenBot/Shared/zcode-serve-acp/mcp-stdio-relay.mjs"

/**
 * Whether `url` points at a loopback host over HTTP(S) — the only http/sse
 * shape the relay can stand in for. Remote http/sse servers must pass
 * through untouched.
 */
const isLoopbackHttpUrl = (url: string): boolean => {
  try {
    const parsed = new URL(url)
    return (
      (parsed.protocol === "http:" || parsed.protocol === "https:") &&
      (parsed.hostname === "127.0.0.1" || parsed.hostname === "localhost")
    )
  } catch {
    return false
  }
}

/**
 * node.exe runs on the Windows side and cannot resolve WSL paths — a literal
 * `/mnt/c/...` argv entry makes it look for `\\wsl.localhost\<distro>\mnt\c\...`
 * and die with MODULE_NOT_FOUND. Relay readiness (`existsSync`) runs inside the
 * distro and needs the `/mnt/...` spelling, so the conversion happens only when
 * the argv is built. Only `/mnt/<drive>/…` has a Windows meaning; anything else
 * is returned unchanged (`undefined` here) so the caller can keep the value and
 * warn.
 */
const WSL_MOUNT_PATH = /^\/mnt\/([A-Za-z])\/(.+)$/

export const toWindowsPath = (script: string): string | undefined => {
  const match = WSL_MOUNT_PATH.exec(script)
  if (!match) return undefined
  const [, drive, rest] = match
  if (drive === undefined || rest === undefined) return undefined
  return `${drive.toUpperCase()}:\\${rest.replaceAll("/", "\\")}`
}

/**
 * Map a client MCP server onto what the daemon channel expects. `warn` (the
 * session's `Log.warnSync`) fires when a loopback http/sse server would have
 * been rewritten to the stdio relay but the relay is not installed: the
 * server then passes through as http/sse and the daemon will not reach it
 * across the WSL boundary.
 */
export function toDaemonMcpServer(server: McpServer, warn?: (message: string) => void): DaemonMcpServer {
  if ("type" in server && (server.type === "http" || server.type === "sse")) {
    const headers = server.headers ? server.headers.map((h) => ({ name: h.name, value: h.value })) : []
    if (isLoopbackHttpUrl(server.url)) {
      const command = envHttp2StdioNode() || HTTP2STDIO_NODE_DEFAULT
      const script = envHttp2StdioScript() || HTTP2STDIO_SCRIPT_DEFAULT
      if (existsSync(command) && existsSync(script)) {
        const windowsScript = toWindowsPath(script)
        if (windowsScript === undefined) {
          warn?.(
            `[mcp] loopback ${server.type} server "${server.name}" keeps relay script "${script}" — not a /mnt/<drive>/ path, so Windows node.exe likely cannot load it; point ZCODE_SERVE_ACP_HTTP2STDIO_SCRIPT at the relay under /mnt/<drive>/`
          )
        }
        const args = [windowsScript ?? script, "--url", server.url]
        for (const h of headers) args.push("--header", `${h.name}: ${h.value}`)
        return {
          name: server.name,
          command,
          args,
          env: [],
          isolation: "session",
          alwaysLoad: true
        }
      }
      warn?.(
        `[mcp] loopback ${server.type} server "${server.name}" left as-is — stdio relay not installed (Windows node.exe or relay script missing; see ZCODE_SERVE_ACP_HTTP2STDIO_NODE / ZCODE_SERVE_ACP_HTTP2STDIO_SCRIPT)`
      )
    }
    return {
      name: server.name,
      type: server.type,
      url: server.url,
      headers,
      isolation: "session",
      alwaysLoad: true
    }
  }
  return {
    name: server.name,
    command: server.command,
    args: server.args ? [...server.args] : [],
    env: server.env ? server.env.map((e) => ({ name: e.name, value: e.value })) : [],
    isolation: "session",
    alwaysLoad: true
  }
}

export interface ServeSession {
  readonly createSession: (
    modelSelection?: unknown,
    mcpServers?: readonly McpServer[]
  ) => Effect.Effect<CreateSessionResult, SessionError | RpcError | RpcTimeout | ChannelClosed>
  readonly resumeSession: (
    daemonSessionId: string,
    mcpServers?: readonly McpServer[]
  ) => Effect.Effect<CreateSessionResult, SessionError | RpcError | RpcTimeout | ChannelClosed>
  /**
   * Remembers a non-empty list as the Client's MCP servers; an empty list
   * changes nothing. Sends nothing — the servers reach the runtime with the
   * next Turn (see `ensureMcpServers`).
   */
  readonly setMcpServers: (
    mcpServers: readonly McpServer[]
  ) => Effect.Effect<void, SessionError | RpcError | RpcTimeout | ChannelClosed>
  readonly sendPrompt: (
    text: string,
    modelSelection?: { providerId: string; modelId: string; options?: { reasoningLevel?: string } },
    attachments?: PromptAttachment[]
  ) => Effect.Effect<{ inputId: string }, SessionError | RpcError | RpcTimeout | ChannelClosed>
  readonly sendCompact: (
    modelSelection?: { providerId: string; modelId: string; options?: { reasoningLevel?: string } },
    instructions?: string
  ) => Effect.Effect<{ inputId: string }, SessionError | RpcError | RpcTimeout | ChannelClosed>
  readonly resolveInteraction: (
    interactionId: string,
    answer: unknown
  ) => Effect.Effect<unknown, SessionError | RpcError | RpcTimeout | ChannelClosed>
  readonly setMode: (mode: string) => Effect.Effect<void, SessionError | RpcError | RpcTimeout | ChannelClosed>
  readonly sendCommand: (
    type: string,
    payload: unknown,
    expectedForegroundExecutionId?: string
  ) => Effect.Effect<unknown, SessionError | RpcError | RpcTimeout | ChannelClosed>
  /**
   * List the session's subagent children (`session/subagents` RPC). Fired
   * while a turn runs: the ACP layer turns the snapshot into a batch overview
   * and binds child sessions onto cards that rows arrived without a
   * childSessionId for. `endedLimit` defaults to the daemon default (20).
   */
  readonly listSubagents: (
    endedLimit?: number
  ) => Effect.Effect<SubagentsSnapshot, SessionError | RpcError | RpcTimeout | ChannelClosed>
  /**
   * Subscribe a child conversation so its frames flow to `onChildFrame`. The
   * daemon does not inline child rows — subagentRowSchema.childSessionId
   * documents the drill-down contract: "存在 → UI 可下钻订阅
   * conversation/<childSessionId>（不内嵌 child rows）" (server-core.js
   * 3.19.0:7436). Subscribes with visibility "background", the host's own
   * pattern for non-foreground consumers (:66895). Idempotent per child.
   */
  readonly subscribeChild: (
    childSessionId: string
  ) => Effect.Effect<void, SessionError | RpcError | RpcTimeout | ChannelClosed>
  /** Best-effort unsubscribe once the child settles. Never fails. */
  readonly unsubscribeChild: (childSessionId: string) => Effect.Effect<void>
  /**
   * Liveness resync — the lost-completion heal (ACP turn hung on "Working"):
   * re-registers the conversation subscription, which makes the daemon replay
   * the topic's current rows (the snapshot frame's rows.window carries the
   * turnHeader state; snapshot frames open at fromSeq 0 — zcode-protocol-v4
   * transport.ts). The replayed header is the only witness a completion frame
   * lost in transit still has: the translator folds it into the same turn
   * flags a live completion would have set. A sub-second probe runs first so
   * a silently half-open socket (the WSL2 NAT case — it never raises an OS
   * close event) reaches the bounded reconnection instead of burning a 30s
   * subscribe timeout; the fresh channel's own resubscription replays the
   * same snapshot. Never fails typed: an unreachable daemon exits the Bridge
   * so the Client's runtime recovery restarts it.
   */
  readonly resyncConversation: Effect.Effect<void>
  /** Retrieve the daemon session ID if already created or loaded. */
  readonly getDaemonSessionId: Effect.Effect<string | undefined>
  /**
   * Restarts this session's runtime in the daemon: stops it and resumes the
   * session, which recreates the runtime. The runtime then rebuilds its
   * history from the store — the only way a live session stops seeing a
   * crashed Turn's dangling tool call, because a live Turn never re-reads the
   * store (see serve/recovery.ts). In-flight work of that session (background
   * tasks) is interrupted. The resume carries the Client's MCP servers, which
   * live in the runtime instance and are not restored by the daemon (verified
   * live 2026-11-24 on runtime 3.19.1: after a bare
   * `session/lifecycle/restart` the session had lost them, and a resume sent
   * afterwards did not bring them back). The conversation subscription is
   * made again too: the old one was registered against the old runtime and
   * stops delivering frames.
   * server-core.js 3.19.1: channel `zcode-agent`, `stopSessionRuntime` →
   * `session/lifecycle/stop`; channel `zcode-session`, `resumeSession` →
   * `session/resume`.
   */
  readonly restartRuntime: Effect.Effect<void, SessionError | RpcError | RpcTimeout | ChannelClosed>
  /**
   * Best-effort teardown of the session's runtime and channel scope — used by
   * `session/close`, `session/unload`, and Bridge shutdown. Effect-valued
   * property (Effect is already lazy; a zero-arg method adds indirection): every
   * step — child unsubscribe, listener disposal, daemon runtime stop (when
   * attached on an open channel), channel close, scope close — swallows its
   * own failure, so dispose never fails.
   */
  readonly dispose: Effect.Effect<void>
}

export class ServeSessionFactory extends Context.Service<
  ServeSessionFactory,
  {
    /** Create one daemon-backed session. Services are captured at layer build
     *  time; the WS channel lives in the session's internal Scope. */
    create<E>(cwd: string, handlers: SessionHandlers<E>): Effect.Effect<ServeSession>
  }
>()("zcode-serve-acp/ServeSessionFactory") {
  /** Compose with a WebSocketConstructor layer in bin.ts; tests provide fakes. */
  static readonly layerNoDeps: Layer.Layer<
    ServeSessionFactory,
    never,
    Daemon | Log | Socket.WebSocketConstructor | BridgeExit
  > = Layer.effect(
    ServeSessionFactory,
    Effect.gen(function* () {
      const daemon = yield* Daemon
      const log = yield* Log
      const wsConstructor = yield* Socket.WebSocketConstructor
      const bridgeExit = yield* BridgeExit
      return ServeSessionFactory.of({
        create: (cwd, handlers) => makeSession(daemon, log, wsConstructor, bridgeExit, cwd, handlers)
      })
    })
  )
}

type ServeError = SessionError | RpcError | RpcTimeout | ChannelClosed

interface WorkspaceInfo {
  workspacePath: string
  workspaceIdentity: string
  projectId?: string
}

/** A daemon session together with the workspace it was created against — what `sessionRef` holds. */
interface AttachedSession {
  daemonSessionId: string
  workspace: WorkspaceInfo
}

const makeSession = <E>(
  daemon: Daemon["Service"],
  log: Log["Service"],
  wsConstructor: Socket.WebSocketConstructor["Service"],
  bridgeExit: BridgeExit["Service"],
  cwd: string,
  handlers: SessionHandlers<E>
): Effect.Effect<ServeSession> =>
  Effect.sync(() => {
    const scope: ScopeType.Closeable = ScopeType.makeUnsafe()
    const connectionRef = Ref.makeUnsafe<Option.Option<DaemonConnection>>(Option.none())
    const channelRef = Ref.makeUnsafe<Option.Option<ChannelClient<E>>>(Option.none())
    const workspaceRef = Ref.makeUnsafe<Option.Option<WorkspaceInfo>>(Option.none())
    // One invariant, one ref: a daemon session always rides with the workspace
    // it was created against (both are set together by createSession).
    const sessionRef = Ref.makeUnsafe<Option.Option<AttachedSession>>(Option.none())
    const mcpServersRef = Ref.makeUnsafe<Option.Option<DaemonMcpServer[]>>(Option.none())
    /**
     * The runtime the Client's MCP servers were last put into: which daemon
     * process (`daemonKey` — a restarted daemon counts generations from 1
     * again) and which of that session's runtimes (lifecycle generation).
     * None whenever they are not known to be in whatever runtime exists now,
     * which is what makes the next Turn put them back.
     */
    const mcpAssertedRef = Ref.makeUnsafe<Option.Option<McpAssertion>>(Option.none())
    const subscribedRef = Ref.makeUnsafe(false)
    // Remembered v4 subscriptionId from `subscribeConversationV4` (`ack.subscriptionId`):
    // server-core 4.2.0 `zcodeAgentConnectionScope` requires `subscriptionId` on
    // `unsubscribeConversationV4` (`findBySubscription` returns null without it and treats
    // the call as a no-op, leaving the old CLI stream firing alongside the new one on resync).
    const mainSubscriptionIdRef = Ref.makeUnsafe<Option.Option<string>>(Option.none())
    // Child conversation topics subscribed for live subagent drill-down — also
    // the routing table for the frame listener below.
    const childTopics = new Set<string>()
    const childSubscriptionIds = new Map<string, string>()
    const inFlightSubscribes = new Set<string>()
    const cancelledSubscribes = new Set<string>()
    const resubscribePermit = Semaphore.makeUnsafe(1)
    // Bumped on every invalidation so a reconnection that waited on the
    // permit can tell "another fiber reconnected while I waited" (adopt its
    // channel) apart from "the channel I deemed stale is still cached".
    const connectionEpoch = Ref.makeUnsafe(0)
    // Generation of the currently-cached channel. Each dial claims the next
    // generation; a close event belonging to a superseded channel (a late
    // pump death arriving after a reconnect already landed) is ignored — it
    // must not wipe the fresh connection or notify the Client (issue #5).
    const channelGenRef = Ref.makeUnsafe(0)
    // The current channel's own child Scope. Each dial gets one so a superseded
    // channel's socket + pump can be torn down independently of the session
    // Scope (a reconnect on a still-live channel must not leave it open).
    const channelScopeRef = Ref.makeUnsafe<Option.Option<ScopeType.Closeable>>(Option.none())
    const disposedRef = Ref.makeUnsafe(false)

    // ---- issue #5: watchdog, lazy reconnection, fail-fast exit -------------
    //
    // Provenance (server-core.js 3.19.0, re-verified live): run/status.json
    // carries pid + startedAt + host + port + state — a daemon restart mints
    // a new process (new pid AND startedAt) and may bind a new port. On the
    // conversation adapter, `zcode-agent`/`helloConversationV4` is the
    // lightest channel round-trip available (`assertOpen` + hello payload, no
    // state beyond the `helloIssued` flag that `initializeConversationV4`
    // requires anyway) — it is the pre-flight probe.
    const PROBE_TIMEOUT_MS = 900
    const RECOVERY_ATTEMPTS = 2
    const RECOVERY_RETRY_DELAY = "1 second"
    // Reconnection is serialized per session: concurrent getChannel callers
    // (event fibers, the next prompt) wait on this permit and then adopt the
    // fresh channel instead of dialing a second one on top of the in-flight
    // recovery.
    const reconnectPermit = Semaphore.makeUnsafe(1)
    /**
     * One runtime replacement at a time (issue #26). Two Turns that both find
     * the Client's MCP servers unasserted — a steer arriving with its prompt —
     * would each replace the runtime, the second stopping the one the first
     * Turn had just gone out on. Serialized, the second finds the runtime the
     * first recorded and leaves it.
     */
    const mcpPermit = Semaphore.makeUnsafe(1)

    /**
     * Drop every cached connection artifact (issue #5 state invalidation).
     * Listener disposers are drained first so the daemon unregisters the old
     * listeners while the channel can still carry the write (a dead channel's
     * disposer tolerates its own write failure). Clearing subscribedRef forces
     * the conversation re-subscription to happen on the fresh channel.
     *
     * The superseded channel's own Scope is closed here. A reconnect triggered
     * while the channel is still live (status-file mismatch, preflight timeout,
     * or resubscribe failure) would otherwise leave the old socket, its
     * listeners, and its daemon-side conversation subscription alive: the
     * daemon keys subscriptions by per-connection id, so the fresh channel's
     * subscribe does NOT replace the old one, and every subsequent frame is
     * delivered once per leaked channel — duplicating streamed text N times.
     * The channel generation is bumped BEFORE the close so the dying pump's
     * close handler is recognised as superseded and never reaches the app. A
     * channel that died on its own is already settled (its own fiber called
     * failAll → onChannelClosed): its Scope is left for the session Scope to
     * reap, because closing it from that fiber would self-interrupt.
     */
    const invalidateConnection: Effect.Effect<void> = Effect.gen(function* () {
      yield* Ref.update(channelGenRef, (gen) => gen + 1)
      const oldChannel = yield* Ref.getAndSet(channelRef, Option.none())
      const oldScope = yield* Ref.getAndSet(channelScopeRef, Option.none())
      for (const disposer of listenerDisposers.splice(0)) {
        yield* disposer
      }
      childSubscriptionIds.clear()
      yield* Ref.set(connectionRef, Option.none())
      yield* Ref.set(subscribedRef, false)
      yield* Ref.set(mainSubscriptionIdRef, Option.none())
      yield* Ref.update(connectionEpoch, (epoch) => epoch + 1)
      if (Option.isSome(oldScope)) {
        const wasSettled = Option.isSome(oldChannel) && oldChannel.value.isSettled
        if (!wasSettled) {
          yield* ScopeType.close(oldScope.value, Exit.succeed(undefined))
        }
      }
    })

    /**
     * Watchdog: compare the daemon's local status file against the memoized
     * connection. A missing/unreadable status file is treated as transient —
     * invalidation only ever happens on positive evidence of a different or
     * unready daemon (same tolerance as the Daemon layer's own reads).
     */
    const connectionStillValid = (connection: DaemonConnection): Effect.Effect<boolean> =>
      Effect.gen(function* () {
        const status = yield* daemon.readStatus
        if (status === undefined) return true
        if (status.state !== "ready") return false
        if (status.host !== connection.status.host || status.port !== connection.status.port) return false
        if (connection.status.pid !== undefined && status.pid !== undefined && status.pid !== connection.status.pid) {
          return false
        }
        if (
          connection.status.startedAt !== undefined &&
          status.startedAt !== undefined &&
          status.startedAt !== connection.status.startedAt
        ) {
          return false
        }
        return true
      })

    const ensureConnection: Effect.Effect<DaemonConnection, SessionError> = Effect.gen(function* () {
      const existing = yield* Ref.get(connectionRef)
      if (Option.isSome(existing)) return existing.value
      const connection = yield* daemon.connect.pipe(
        Effect.mapError((cause) => new SessionError({ message: cause.message }))
      )
      yield* Ref.set(connectionRef, Option.some(connection))
      return connection
    })

    /**
     * Fresh dial: status + ingress token (via ensureConnection), single-use
     * capability, WS channel. Runs in the session's internal Scope.
     */
    const connectChannel: Effect.Effect<ChannelClient<E>, ServeError> = Effect.gen(function* () {
      const connection = yield* ensureConnection
      const capability = yield* daemon
        .getCapability(connection)
        .pipe(Effect.mapError((cause) => new SessionError({ message: cause.message })))
      const wsUrl =
        `ws://${connection.status.host}:${connection.status.port}${connection.wsPath}` +
        (connection.token ? `?token=${encodeURIComponent(connection.token)}` : "")
      // Claim the next channel generation for this dial — its close handler
      // only acts while this generation is still current. The claim is
      // published BEFORE the dial so a late close from the superseded
      // channel (arriving during the handshake) is already recognized as
      // stale and cannot wipe the in-flight connection state.
      const channelGen = (yield* Ref.get(channelGenRef)) + 1
      yield* Ref.set(channelGenRef, channelGen)
      // Each channel gets its own child Scope so invalidateConnection can tear
      // a still-live superseded channel down (closing the parent session Scope
      // would also close it, but only at session end).
      const channelScope = yield* ScopeType.fork(scope)
      const outcome = yield* Effect.result(
        ChannelClient.connect(
          wsUrl,
          { "x-zcode-rpc-host-capability": capability },
          {
            onRequest: handlers.onRequest,
            // Issue #5 state invalidation: a channel close first drops the
            // cached connection metadata, then reaches the app handler — but
            // only for the channel that is still current (a late close from a
            // superseded channel is ignored).
            onClose: onChannelClosed(channelGen)
          },
          log
        ).pipe(
          ScopeType.provide(channelScope),
          Effect.provideService(Socket.WebSocketConstructor, wsConstructor),
          Effect.mapError((cause) => new SessionError({ message: renderError(cause) }))
        )
      )
      if (Result.isFailure(outcome)) {
        yield* ScopeType.close(channelScope, Exit.succeed(undefined))
        return yield* Effect.fromResult(outcome)
      }
      const channel = outcome.success
      yield* Ref.set(channelScopeRef, Option.some(channelScope))
      yield* Ref.set(channelRef, Option.some(channel))
      yield* log.debug(`[session] channel ready ${wsUrl.replace(/token=[^&]*/, "token=…")}`)
      return channel
    })

    const onChannelClosed =
      (channelGen: number) =>
      (reason: string): Effect.Effect<void, E> =>
        Effect.gen(function* () {
          const currentGen = yield* Ref.get(channelGenRef)
          if (currentGen !== channelGen) {
            // A reconnect (or dispose) already moved past this channel — its
            // late close must not invalidate the fresh connection state.
            yield* log.debug(`[session] ignored close of superseded channel gen ${channelGen} (${reason})`)
            return
          }
          yield* invalidateConnection
          yield* log.debug(`[session] channel closed (${reason}) — cached connection invalidated`)
          yield* handlers.onClosed(reason)
        })

    /**
     * Best-effort replays after a fresh channel: `initialize` is per-channel
     * daemon state (the project itself persists across daemon restarts, so
     * the cached workspace/project id stays valid), the Client's MCP servers
     * go into whatever runtime the session has now (`ensureMcpServers` — a
     * restarted daemon has none, and one that came back on its own has no
     * servers), and the conversation subscription must be re-registered on
     * the new channel so streamed rows and turn completions keep flowing to
     * the Client.
     */
    const replayAfterReconnect = (channel: ChannelClient<E>): Effect.Effect<void> =>
      Effect.gen(function* () {
        const workspace = yield* Ref.get(workspaceRef)
        if (Option.isSome(workspace)) {
          yield* tolerate(channel.call("zcode-agent", "initialize", workspace.value, 30_000), (cause) =>
            log.debug(`[session] post-reconnect initialize failed (continuing): ${renderError(cause)}`)
          )
        }
        const session = yield* Ref.get(sessionRef)
        if (Option.isSome(session)) {
          yield* ensureMcpServers(channel, true)
          yield* tolerate(
            subscribeConversation(session.value.daemonSessionId, session.value.workspace, channel),
            (cause) => log.debug(`[session] post-reconnect subscribe failed: ${renderError(cause)}`)
          )
        }
      })

    /**
     * Lazy reconnection on a bounded budget (issue #5): invalidate, then re-run
     * the attach workflow up to RECOVERY_ATTEMPTS times. If the Daemon stays
     * unreachable, fail fast — the Bridge exits non-zero so the Client's own
     * runtime recovery restarts it (a -32000 reply would only read as a
     * provider failure). Never fails typed: exhaustion is the exit.
     */
    const reconnectChannel: Effect.Effect<ChannelClient<E>> = Effect.gen(function* () {
      const staleEpoch = yield* Ref.get(connectionEpoch)
      return yield* reconnectPermit.withPermit(
        Effect.gen(function* () {
          // Another fiber may have finished a reconnection while this caller
          // waited on the permit — adopt its channel instead of dialing
          // again. Without the epoch bump the check would adopt the very
          // channel this caller just deemed stale.
          const currentEpoch = yield* Ref.get(connectionEpoch)
          const adopted = yield* Ref.get(channelRef)
          if (currentEpoch !== staleEpoch && Option.isSome(adopted) && !adopted.value.isSettled) {
            return adopted.value
          }
          yield* invalidateConnection
          for (let attempt = 1; attempt <= RECOVERY_ATTEMPTS; attempt += 1) {
            const outcome = yield* Effect.result(connectChannel)
            if (Result.isSuccess(outcome)) {
              yield* replayAfterReconnect(outcome.success)
              yield* log.debug(`[session] channel re-established (attempt ${attempt}/${RECOVERY_ATTEMPTS})`)
              return outcome.success
            }
            yield* log.warn(
              `[session] reconnect attempt ${attempt}/${RECOVERY_ATTEMPTS} failed: ${renderError(outcome.failure)}`
            )
            if (attempt < RECOVERY_ATTEMPTS) yield* Effect.sleep(RECOVERY_RETRY_DELAY)
          }
          return yield* bridgeExit.exit(`zcode daemon unreachable after ${RECOVERY_ATTEMPTS} reconnect attempts`)
        })
      )
    })

    const getChannel: Effect.Effect<ChannelClient<E>, ServeError> = Effect.gen(function* () {
      const existing = yield* Ref.get(channelRef)
      if (Option.isSome(existing)) {
        const channel = existing.value
        // Watchdog (issue #5): a settled channel is never reused, and the
        // memoized connection is dropped when the local status file reports a
        // different or unready daemon.
        const connection = yield* Ref.get(connectionRef)
        if (!channel.isSettled && Option.isSome(connection) && (yield* connectionStillValid(connection.value))) {
          return channel
        }
        return yield* reconnectChannel
      }
      // No cached channel. With a live daemon session this IS a reconnection
      // (a close already invalidated the cache), so the bounded recovery
      // budget applies; before the first createSession it is a plain first
      // attach whose failure surfaces as a typed error to the caller.
      const session = yield* Ref.get(sessionRef)
      if (Option.isSome(session)) return yield* reconnectChannel
      return yield* connectChannel
    })

    const call = (method: string, arg?: unknown, timeoutMs = 30_000) =>
      Effect.flatMap(getChannel, (channel) => channel.call("zcode-agent", method, arg, timeoutMs))

    const callSession = (method: string, arg?: unknown, timeoutMs = 30_000) =>
      Effect.flatMap(getChannel, (channel) => channel.call("zcode-session", method, arg, timeoutMs))

    const ensureWorkspace = (requireProject: boolean): Effect.Effect<WorkspaceInfo, ServeError> =>
      Effect.gen(function* () {
        const existing = yield* Ref.get(workspaceRef)
        if (Option.isSome(existing) && (!requireProject || existing.value.projectId !== undefined)) {
          return existing.value
        }
        const channel = yield* getChannel
        let projectId = Option.isSome(existing) ? existing.value.projectId : undefined
        if (requireProject && projectId === undefined) {
          // Repeated attaches do not mint duplicate projects on local hosts, whereas
          // remote hosts create a fresh project per saveProject — only register when creating.
          const saved = yield* tolerate(channel.call("project", "saveProject", { roots: [cwd] }, 30_000), (cause) =>
            log.debug(`[session] saveProject failed (${renderError(cause)})`)
          )
          projectId = saved === undefined ? undefined : decodeSaveProjectId(saved)
          if (saved !== undefined) {
            yield* log.debug(`[session] saveProject → ${projectId}`)
          }
          if (projectId === undefined) {
            return yield* new SessionError({ message: `cannot resolve a zcode server project for ${cwd}` })
          }
        }
        const workspace: WorkspaceInfo = { workspacePath: cwd, workspaceIdentity: cwd, projectId }
        yield* Ref.set(workspaceRef, Option.some(workspace))
        if (Option.isNone(existing)) {
          // Workspace initialize — the adapter ignores failures with a warning.
          yield* tolerate(channel.call("zcode-agent", "initialize", workspace, 30_000), (cause) =>
            log.debug(`[session] zcode-agent.initialize failed (continuing): ${renderError(cause)}`)
          )
        }
        return workspace
      })

    // Listener disposers (from channel.listen). The disposer never fails — the
    // channel swallows its own write failures inside it — so dispose drains
    // them bare, with no per-disposer error handling.
    const listenerDisposers: Array<Effect.Effect<void>> = []

    const subscribeConversation = (
      daemonSessionId: string,
      workspace: WorkspaceInfo,
      channel: ChannelClient<E>
    ): Effect.Effect<void, ServeError> =>
      Effect.gen(function* () {
        if ((yield* Ref.get(subscribedRef)) === true) return
        yield* Ref.set(subscribedRef, true)

        // Both subscriptions share the same daemon arg and the same
        // register-on-subscribe / drain-on-dispose lifecycle; only the event
        // name, the workspace-wide filter, and the handler differ.
        const addedDisposers: Array<Effect.Effect<void>> = []
        const registerListener = (
          event: string,
          keep: (payload: unknown) => boolean,
          onEvent: (payload: unknown) => Effect.Effect<void, E>
        ): Effect.Effect<void, ServeError> =>
          Effect.gen(function* () {
            const disposer = yield* channel.listen(
              "zcode-agent",
              event,
              {
                sessionId: daemonSessionId,
                workspacePath: workspace.workspacePath,
                workspaceIdentity: workspace.workspaceIdentity
              },
              (payload) => (keep(payload) ? onEvent(payload) : Effect.void)
            )
            listenerDisposers.push(disposer)
            addedDisposers.push(disposer)
          })

        const topic = `conversation/${daemonSessionId}`
        const extractFrameTopic = (p: unknown): string | undefined => {
          const rec = p as { topic?: string; frame?: { topic?: string } } | undefined
          return rec?.frame?.topic ?? rec?.topic
        }
        const extractChildSessionId = (topicStr: string | undefined): string | undefined => {
          if (typeof topicStr === "string" && topicStr.startsWith("conversation/")) {
            return topicStr.slice("conversation/".length)
          }
          return undefined
        }

        // Register listeners BEFORE subscribeConversationV4: the daemon emits
        // the initial `kind: "snapshot"` frame immediately during
        // subscribeConversationV4 (zcodeAgentService.ts / observation.ts), so
        // the EventListen registration must already be active on the channel
        // to receive it.
        //
        // The daemon pushes workspace-wide frames: every v4/conversation/frame
        // notification it receives is fired into the per-workspace emitter
        // (server-core.js 3.19.0:62503-62539), so frames of child conversations
        // arrive on this same listener once their topic is subscribed (see
        // subscribeChild below; host pattern — subscribe visibility
        // "background" + topic filter — :66885). Route here: parent (or
        // topic-less) → onConversationFrame, subscribed child → onChildFrame,
        // everything else dropped (same client-side filter as the upstream
        // adapter).
        yield* registerListener(
          "onDynamicConversationFrame",
          (payload) => {
            const frameTopic = extractFrameTopic(payload)
            if (frameTopic === undefined || frameTopic === topic) return true
            const childId = extractChildSessionId(frameTopic)
            return childId !== undefined && childTopics.has(childId)
          },
          (payload) => {
            const frameTopic = extractFrameTopic(payload)
            if (frameTopic === undefined || frameTopic === topic) return handlers.onConversationFrame(payload)
            const childId = extractChildSessionId(frameTopic)
            if (childId !== undefined && childTopics.has(childId)) return handlers.onChildFrame(childId, payload)
            return Effect.void
          }
        )
        yield* registerListener(
          "onDynamicSessionLifecycle",
          (payload) => {
            const lifecycleSessionId = (payload as { sessionId?: string } | undefined)?.sessionId
            return lifecycleSessionId === undefined || lifecycleSessionId === daemonSessionId
          },
          handlers.onLifecycle
        )

        const subscribeResult = yield* channel
          .call(
            "zcode-agent",
            "subscribeConversationV4",
            {
              sessionId: daemonSessionId,
              workspacePath: workspace.workspacePath,
              workspaceIdentity: workspace.workspaceIdentity,
              visibility: "foreground"
            },
            30_000
          )
          .pipe(
            Effect.tapError(() =>
              Effect.gen(function* () {
                yield* Ref.set(subscribedRef, false)
                yield* Ref.set(mainSubscriptionIdRef, Option.none())
                for (const disposer of addedDisposers) {
                  const idx = listenerDisposers.indexOf(disposer)
                  if (idx !== -1) listenerDisposers.splice(idx, 1)
                  yield* disposer
                }
              })
            )
          )
        const subscriptionId = decodeSubscriptionId(subscribeResult)
        yield* Ref.set(
          mainSubscriptionIdRef,
          subscriptionId !== undefined ? Option.some(subscriptionId) : Option.none()
        )
        yield* log.debug(`[session] subscribed conversation ${daemonSessionId}`)
      })

    const requireDaemonSession: Effect.Effect<AttachedSession, SessionError> = Effect.gen(function* () {
      const session = yield* Ref.get(sessionRef)
      if (Option.isNone(session)) {
        return yield* new SessionError({ message: "no daemon session — call createSession first" })
      }
      return session.value
    })

    const openSession = (
      method: "createSession" | "resumeSession",
      buildArg: (workspace: WorkspaceInfo) => Record<string, unknown>,
      mcpServers?: readonly McpServer[],
      fallbackSessionId?: string
    ): Effect.Effect<CreateSessionResult, SessionError | RpcError | RpcTimeout | ChannelClosed> =>
      Effect.gen(function* () {
        const workspace = yield* ensureWorkspace(method === "createSession")
        const arg = buildArg(workspace)
        let hasNewServers = false
        if (mcpServers !== undefined && mcpServers.length > 0) {
          const daemonMcpServers = mcpServers.map((server) => toDaemonMcpServer(server, log.warnSync))
          arg.mcpServers = daemonMcpServers
          yield* Ref.set(mcpServersRef, Option.some(daemonMcpServers))
          yield* Ref.set(mcpAssertedRef, Option.none())
          hasNewServers = true
        }
        const channel = yield* getChannel
        // For resumeSession, check whether a runtime already exists before the call:
        // a live runtime ignores mcpServers on session/resume (server-core.js 4.0.0),
        // so we only mark the servers asserted when resume actually minted a new one.
        const beforeResume =
          method === "resumeSession" && hasNewServers && fallbackSessionId !== undefined
            ? yield* tolerate(
                channel.call(
                  "zcode-agent",
                  "getSessionLifecycle",
                  {
                    sessionId: fallbackSessionId,
                    workspacePath: workspace.workspacePath,
                    workspaceIdentity: workspace.workspaceIdentity
                  },
                  LIFECYCLE_TIMEOUT_MS
                ),
                (cause) => log.debug(`[session] pre-resume getSessionLifecycle failed: ${renderError(cause)}`)
              ).pipe(Effect.map((raw) => (raw === undefined ? Option.none() : decodeLifecycleSnapshot(raw))))
            : Option.none()
        const result = yield* callSession(method, arg, 150_000)
        const decoded = decodeCreateSession(result, fallbackSessionId)
        if (decoded === undefined) {
          return yield* new SessionError({
            message: `${method} returned no sessionId: ${JSON.stringify(result).slice(0, 400)}`
          })
        }
        yield* Ref.set(sessionRef, Option.some({ daemonSessionId: decoded.daemonSessionId, workspace }))
        const postChannel = yield* getChannel
        // The runtime just created is the one holding the servers (for resumeSession,
        // only when it created a fresh generation rather than landing on a live one).
        const knownServers = yield* Ref.get(mcpServersRef)
        if (Option.isSome(knownServers) && knownServers.value.length > 0) {
          if (method === "createSession") {
            yield* rememberRuntime(postChannel, knownServers.value)
          } else {
            const after = yield* readLifecycle(postChannel)
            const mintedNewRuntime =
              Option.isSome(after) &&
              (Option.isNone(beforeResume) ||
                beforeResume.value.state !== "ready" ||
                after.value.generation > beforeResume.value.generation)
            if (mintedNewRuntime) {
              yield* rememberAssertion(knownServers.value, Option.some(after.value.generation))
            }
          }
        }
        yield* Effect.forkDetach(
          tolerate(subscribeConversation(decoded.daemonSessionId, workspace, postChannel), (cause) =>
            log.debug(`[session] subscribeConversationV4 failed: ${renderError(cause)}`)
          )
        )
        const skills = yield* Effect.flatMap(getChannel, (ch) =>
          tolerate(
            ch.call(
              "skills",
              "list",
              {
                workspacePath: workspace.workspacePath,
                workspaceIdentity: workspace.workspaceIdentity
              },
              5_000
            ),
            (cause) => log.debug(`[session] skills.list failed: ${renderError(cause)}`)
          ).pipe(
            Effect.map((raw) => decodeSkills(raw)),
            Effect.map((skills) => skills ?? ([] as DiscoveredSkill[]))
          )
        )
        yield* log.debug(`[session] discovered ${skills.length} skills from daemon`)
        return {
          daemonSessionId: decoded.daemonSessionId,
          models: decoded.models,
          currentModel: decoded.currentModel,
          currentMode: decoded.currentMode,
          slashCommands: decoded.slashCommands,
          skills,
          raw: result
        } satisfies CreateSessionResult
      })

    const createSession: ServeSession["createSession"] = (modelSelection, mcpServers) =>
      openSession(
        "createSession",
        (workspace) => ({
          projectId: workspace.projectId,
          workspacePath: workspace.workspacePath,
          workspaceIdentity: workspace.workspaceIdentity,
          ...(modelSelection !== undefined && modelSelection !== null ? { model: modelSelection } : {})
        }),
        mcpServers
      )

    const resumeSession: ServeSession["resumeSession"] = (daemonSessionId, mcpServers) =>
      openSession(
        "resumeSession",
        (workspace) => ({
          sessionId: daemonSessionId,
          workspacePath: workspace.workspacePath,
          workspaceIdentity: workspace.workspaceIdentity
        }),
        mcpServers,
        daemonSessionId
      )

    /**
     * Remembers a non-empty list as the Client's MCP servers; an empty list
     * changes nothing (issue #26: a Client that sends none — a `session/load`
     * without the field, or with an empty one — keeps the last known set,
     * which is the only record of them).
     *
     * Nothing is sent. A live runtime keeps the servers it was created with —
     * a resume would leave it as it is — so a changed list is left
     * unasserted and the next Turn puts it into the runtime
     * (`ensureMcpServers`). The same list again is no change: the Client
     * re-sends it on every `session/load`.
     */
    const setMcpServers: ServeSession["setMcpServers"] = (mcpServers) =>
      Effect.gen(function* () {
        if (mcpServers.length === 0) return
        const daemonMcpServers = mcpServers.map((server) => toDaemonMcpServer(server, log.warnSync))
        const known = yield* Ref.get(mcpServersRef)
        if (Option.isSome(known) && JSON.stringify(known.value) === JSON.stringify(daemonMcpServers)) return
        yield* Ref.set(mcpServersRef, Option.some(daemonMcpServers))
        yield* Ref.set(mcpAssertedRef, Option.none())
      })

    /**
     * Pre-flight liveness probe before dispatching a Turn (issue #5): a
     * sub-second round-trip on the channel catches silent half-open sockets
     * that never fired an OS-level close event, so the prompt goes out on a
     * channel that just answered us instead of dying with a -32000 error.
     * Probe failure triggers the bounded reconnection — which either lands a
     * fresh channel or exits the Bridge (never fails typed).
     */
    const preflight: Effect.Effect<void, ServeError> = Effect.gen(function* () {
      const channel = yield* getChannel
      const probe = yield* Effect.result(
        channel.call("zcode-agent", "helloConversationV4", undefined, PROBE_TIMEOUT_MS)
      )
      if (Result.isSuccess(probe)) return
      yield* log.warn(
        `[session] pre-flight probe failed (${renderError(probe.failure)}) — reconnecting before dispatch`
      )
      yield* reconnectChannel
    })

    const sendPrompt: ServeSession["sendPrompt"] = (text, modelSelection, attachments) =>
      Effect.gen(function* () {
        const { daemonSessionId, workspace } = yield* requireDaemonSession
        yield* preflight
        yield* ensureMcpServers(yield* getChannel)
        const inputId = crypto.randomUUID()
        const v4Call = Effect.gen(function* () {
          const raw = yield* call(
            "sendConversationCommandV4",
            {
              workspacePath: workspace.workspacePath,
              workspaceIdentity: workspace.workspaceIdentity,
              envelope: {
                commandId: inputId,
                clientId: CLIENT_ID,
                sessionId: daemonSessionId,
                type: "sendText",
                payload: {
                  text,
                  attachments: attachments?.length ? attachments : undefined,
                  modelSelection: modelSelection?.modelId ? modelSelection : undefined
                },
                issuedAt: yield* Clock.currentTimeMillis
              }
            },
            60_000
          )
          const ack = raw as { status?: string; message?: string; reasonCode?: string } | undefined
          if (ack && ack.status !== "accepted" && ack.status !== "duplicate" && ack.status !== "noop") {
            return yield* new RpcError({
              channel: "zcode-agent",
              method: "sendConversationCommandV4",
              message: `v4 command sendText rejected (${ack.status}: ${ack.reasonCode ?? ""}${ack.message ? ` - ${ack.message}` : ""})`
            })
          }
        })
        const legacyCall = call(
          "sendPrompt",
          {
            sessionId: daemonSessionId,
            inputId,
            content: text,
            workspacePath: workspace.workspacePath,
            workspaceIdentity: workspace.workspaceIdentity,
            ...(attachments !== undefined && attachments.length > 0 ? { attachments } : {}),
            ...(modelSelection !== undefined && modelSelection.modelId !== "" ? { modelSelection } : {})
          },
          60_000
        )
        yield* v4Call.pipe(
          Effect.catchTag("RpcError", (cause) =>
            Effect.gen(function* () {
              yield* log.debug(
                `[session] sendConversationCommandV4 rejected (${renderError(cause)}) — falling back to legacy sendPrompt`
              )
              yield* legacyCall
            })
          )
        )
        return { inputId }
      })

    const sendCompact: ServeSession["sendCompact"] = (modelSelection, instructions) =>
      Effect.gen(function* () {
        const { daemonSessionId, workspace } = yield* requireDaemonSession
        yield* preflight
        yield* ensureMcpServers(yield* getChannel)
        const inputId = crypto.randomUUID()
        const v4Call = Effect.gen(function* () {
          const raw = yield* call(
            "sendConversationCommandV4",
            {
              workspacePath: workspace.workspacePath,
              workspaceIdentity: workspace.workspaceIdentity,
              envelope: {
                commandId: inputId,
                clientId: CLIENT_ID,
                sessionId: daemonSessionId,
                type: "compact",
                payload: {
                  modelSelection: modelSelection?.modelId ? modelSelection : undefined
                },
                issuedAt: yield* Clock.currentTimeMillis
              }
            },
            60_000
          )
          const ack = raw as { status?: string; message?: string; reasonCode?: string } | undefined
          if (ack && ack.status !== "accepted" && ack.status !== "duplicate" && ack.status !== "noop") {
            return yield* new SessionError({
              message: `v4 command compact rejected (${ack.status}: ${ack.reasonCode ?? ""}${ack.message ? ` - ${ack.message}` : ""})`
            })
          }
        })
        const legacyCall = call(
          "compactSession",
          {
            sessionId: daemonSessionId,
            inputId,
            workspacePath: workspace.workspacePath,
            workspaceIdentity: workspace.workspaceIdentity,
            ...(instructions !== undefined && instructions !== "" ? { instructions } : {})
          },
          300_000
        )
        yield* v4Call.pipe(
          Effect.catchTag("RpcError", (cause) =>
            Effect.gen(function* () {
              yield* log.debug(
                `[session] sendConversationCommandV4 compact rejected (${renderError(cause)}) — falling back to legacy compactSession`
              )
              yield* legacyCall
            })
          )
        )
        return { inputId }
      })

    const resolveInteraction: ServeSession["resolveInteraction"] = (interactionId, answer) =>
      Effect.gen(function* () {
        const { daemonSessionId, workspace } = yield* requireDaemonSession
        return yield* call(
          "sendConversationCommandV4",
          {
            workspacePath: workspace.workspacePath,
            workspaceIdentity: workspace.workspaceIdentity,
            envelope: {
              commandId: crypto.randomUUID(),
              clientId: CLIENT_ID,
              sessionId: daemonSessionId,
              type: "resolveInteraction",
              payload: { interactionId, answer },
              issuedAt: yield* Clock.currentTimeMillis
            }
          },
          30_000
        )
      })

    const setMode: ServeSession["setMode"] = (mode) =>
      Effect.gen(function* () {
        const { daemonSessionId, workspace } = yield* requireDaemonSession
        yield* call(
          "setMode",
          {
            sessionId: daemonSessionId,
            mode,
            workspacePath: workspace.workspacePath,
            workspaceIdentity: workspace.workspaceIdentity
          },
          30_000
        )
      })

    const sendCommand: ServeSession["sendCommand"] = (type, payload, expectedForegroundExecutionId) =>
      Effect.gen(function* () {
        const { daemonSessionId, workspace } = yield* requireDaemonSession
        return yield* call(
          "sendConversationCommandV4",
          {
            workspacePath: workspace.workspacePath,
            workspaceIdentity: workspace.workspaceIdentity,
            envelope: {
              commandId: crypto.randomUUID(),
              clientId: CLIENT_ID,
              sessionId: daemonSessionId,
              type,
              payload,
              ...(expectedForegroundExecutionId !== undefined ? { expectedForegroundExecutionId } : {}),
              issuedAt: yield* Clock.currentTimeMillis
            }
          },
          30_000
        )
      })

    const listSubagents = (endedLimit = 20): Effect.Effect<SubagentsSnapshot, ServeError> =>
      Effect.gen(function* () {
        const { daemonSessionId, workspace } = yield* requireDaemonSession
        const result = yield* call(
          "listSessionSubagents",
          {
            sessionId: daemonSessionId,
            workspacePath: workspace.workspacePath,
            workspaceIdentity: workspace.workspaceIdentity,
            endedLimit
          },
          15_000
        )
        const decoded = decodeSubagents(result)
        if (decoded === undefined) {
          return yield* new SessionError({
            message: `listSessionSubagents returned no snapshot: ${JSON.stringify(result).slice(0, 400)}`
          })
        }
        return decoded
      })

    const subscribeChild = (childSessionId: string): Effect.Effect<void, ServeError> =>
      Effect.gen(function* () {
        if (childTopics.has(childSessionId) || inFlightSubscribes.has(childSessionId)) return
        inFlightSubscribes.add(childSessionId)
        try {
          const { workspace } = yield* requireDaemonSession
          const channel = yield* getChannel
          const subscribeResult = yield* channel.call(
            "zcode-agent",
            "subscribeConversationV4",
            {
              sessionId: childSessionId,
              workspacePath: workspace.workspacePath,
              workspaceIdentity: workspace.workspaceIdentity,
              visibility: "background"
            },
            30_000
          )
          const subscriptionId = decodeSubscriptionId(subscribeResult)
          if (cancelledSubscribes.has(childSessionId)) {
            cancelledSubscribes.delete(childSessionId)
            yield* channel.call(
              "zcode-agent",
              "unsubscribeConversationV4",
              unsubscribeSessionArgs(childSessionId, workspace, subscriptionId),
              15_000
            )
            return
          }
          childTopics.add(childSessionId)
          if (subscriptionId !== undefined) childSubscriptionIds.set(childSessionId, subscriptionId)
          yield* log.debug(`[session] subscribed child conversation ${childSessionId}`)
        } finally {
          inFlightSubscribes.delete(childSessionId)
        }
      })

    const unsubscribeChild = (childSessionId: string): Effect.Effect<void> =>
      tolerate(
        Effect.gen(function* () {
          if (inFlightSubscribes.has(childSessionId)) {
            cancelledSubscribes.add(childSessionId)
          }
          if (!childTopics.has(childSessionId)) return
          childTopics.delete(childSessionId)
          cancelledSubscribes.delete(childSessionId)
          const subscriptionId = childSubscriptionIds.get(childSessionId)
          childSubscriptionIds.delete(childSessionId)
          const { workspace } = yield* requireDaemonSession
          const channel = yield* getChannel
          yield* channel.call(
            "zcode-agent",
            "unsubscribeConversationV4",
            unsubscribeSessionArgs(childSessionId, workspace, subscriptionId),
            15_000
          )
          yield* log.debug(`[session] unsubscribed child conversation ${childSessionId}`)
        }),
        (cause) => log.debug(`[session] unsubscribe child ${childSessionId} skipped: ${renderError(cause)}`)
      )

    // Best-effort teardown, run by `dispose` on `session/close`, `session/unload`,
    // or Bridge shutdown. Every step swallows its own failure — listener disposers never fail (the
    // channel's writes inside them are already tolerated), stopping the daemon
    // runtime only runs on a still-open channel for an attached session, the
    // channel close can fail only with the app-supplied `onClose` channel `E`
    // (warned here, not propagated), and the scope close is total — so
    // dispose's error channel is `never` for every instantiation of `E`.
    const dispose: Effect.Effect<void> = Effect.gen(function* () {
      yield* Ref.set(disposedRef, true)
      for (const childId of [...childTopics]) {
        yield* unsubscribeChild(childId)
      }
      for (const disposer of listenerDisposers.splice(0)) {
        yield* disposer
      }
      const session = yield* Ref.get(sessionRef)
      // Stop the runtime and close the channel under the runtime permit:
      // `ensureMcpServers` and `restartRuntime` (which also runs detached, from
      // an orphan heal an endTurn never stops) re-read the channel once they
      // hold it, so closing it here makes a resume they queued fail instead of
      // re-creating the runtime this stop released — and a stop racing their
      // replacement is rejected by the daemon as a lifecycle conflict
      // (SessionLifecycleController.run). The wait is bounded: a replacement in
      // flight can hold the permit for minutes, and session/unload must still
      // answer — closing the channel without it still makes that replacement's
      // resume fail.
      yield* Effect.scoped(
        Effect.gen(function* () {
          const acquired = yield* mcpPermit.takeScoped(1).pipe(Effect.timeoutOption(LIFECYCLE_TIMEOUT_MS))
          if (Option.isNone(acquired)) {
            yield* log.debug("[session] a runtime replacement held the permit through dispose — tearing down anyway")
          }
          const channel = yield* Ref.get(channelRef)
          if (Option.isNone(channel) || channel.value.isSettled) return
          if (Option.isSome(session)) {
            yield* tolerate(
              channel.value.call(
                "zcode-agent",
                "stopSessionRuntime",
                lifecycleArgs(session.value),
                LIFECYCLE_TIMEOUT_MS
              ),
              (cause) =>
                log.warn(
                  `[session] stopping the runtime of ${session.value.daemonSessionId} during dispose failed — the daemon keeps it (and its MCP processes) until its pool evicts it: ${renderError(cause)}`
                )
            )
          }
          yield* tolerate(channel.value.close(), (cause) =>
            log.warn(`[session] channel close failed during dispose: ${renderError(cause)}`)
          )
        })
      )
      // Scope.close never fails typed (Effect<void>) — no fallback needed.
      yield* ScopeType.close(scope, Exit.succeed(undefined))
    })

    const getDaemonSessionId: Effect.Effect<string | undefined> = Ref.get(sessionRef).pipe(
      Effect.map((opt) => (Option.isSome(opt) ? opt.value.daemonSessionId : undefined))
    )

    /**
     * The session, named the way every lifecycle call names it. Flat, like
     * createSession: the daemon's `resumeSession(params)` reads
     * `params.workspacePath` and `params.workspaceIdentity` itself
     * (server-core.js 3.19.1). A nested `workspace` object leaves both
     * undefined and the call fails before the daemon logs it — seen live on
     * 2026-11-24 as "Cannot read properties of undefined (reading 'trim')",
     * tolerated into silence.
     */
    const lifecycleArgs = (session: AttachedSession) => ({
      sessionId: session.daemonSessionId,
      workspacePath: session.workspace.workspacePath,
      workspaceIdentity: session.workspace.workspaceIdentity
    })
    const unsubscribeSessionArgs = (
      sessionId: string,
      workspace: WorkspaceInfo,
      subscriptionId: string | undefined
    ) => ({
      sessionId,
      workspacePath: workspace.workspacePath,
      workspaceIdentity: workspace.workspaceIdentity,
      ...(subscriptionId !== undefined ? { subscriptionId } : {})
    })
    /** The same request with the Client's MCP servers — for the resume that creates a runtime. */
    const resumeArgs = (session: AttachedSession, mcpServers: readonly DaemonMcpServer[]) => ({
      ...lifecycleArgs(session),
      mcpServers
    })

    /**
     * The session runtime's lifecycle, or None when the daemon does not tell:
     * it answers null when it has no such call, and a failed one (a session it
     * just discarded, a daemon going away) is no evidence either way.
     */
    const readLifecycle = Effect.fn("Session.readLifecycle")(function* (channel: ChannelClient<E>) {
      const session = yield* Ref.get(sessionRef)
      if (Option.isNone(session)) return Option.none()
      const raw = yield* tolerate(
        channel.call("zcode-agent", "getSessionLifecycle", lifecycleArgs(session.value), LIFECYCLE_TIMEOUT_MS),
        (cause) => log.debug(`[session] getSessionLifecycle failed: ${renderError(cause)}`)
      )
      return raw === undefined ? Option.none() : decodeLifecycleSnapshot(raw)
    })

    /**
     * Records a runtime the Bridge made as the one holding `known` servers —
     * the lifecycle generation read after making it. Skipped when the Client's
     * list changed while that runtime was being made: the runtime holds the
     * list read before, and recording the newer one would let the next Turn
     * skip the replacement the changed list needs (issue #26).
     */
    const rememberAssertion = Effect.fn("Session.rememberAssertion")(function* (
      known: readonly DaemonMcpServer[],
      generation: Option.Option<number>
    ) {
      const servers = yield* Ref.get(mcpServersRef)
      const connection = yield* Ref.get(connectionRef)
      const epoch = yield* Ref.get(connectionEpoch)
      yield* Ref.set(
        mcpAssertedRef,
        Option.isSome(generation) && Option.isSome(servers) && servers.value === known && Option.isSome(connection)
          ? Option.some({ daemon: daemonKey(connection.value.status, epoch), generation: generation.value })
          : Option.none()
      )
    })

    /**
     * Records the runtime that exists now — when the daemon says which — as
     * the one holding `known`. Only ever called right after the Bridge made
     * that runtime (createSession, a resume that created one, restartRuntime):
     * the record is what lets later Turns skip the check, so it is never made
     * on a guess. A daemon that does not report the lifecycle leaves the
     * servers unasserted.
     */
    const rememberRuntime = Effect.fn("Session.rememberRuntime")(function* (
      channel: ChannelClient<E>,
      known: readonly DaemonMcpServer[]
    ) {
      if (known.length === 0) return
      const lifecycle = yield* readLifecycle(channel)
      yield* rememberAssertion(
        known,
        Option.isSome(lifecycle) ? Option.some(lifecycle.value.generation) : Option.none()
      )
    })

    /**
     * A runtime another party is still creating or releasing is polled until
     * it settles; past the budget the last snapshot is acted on as it is.
     */
    const awaitSettledLifecycle = Effect.fn("Session.awaitSettledLifecycle")(function* (
      channel: ChannelClient<E>,
      first: LifecycleSnapshot
    ) {
      let current = first
      const deadline = (yield* Clock.currentTimeMillis) + LIFECYCLE_SETTLE_BUDGET_MS
      while (current.state === "starting" || current.state === "stopping") {
        if ((yield* Clock.currentTimeMillis) >= deadline) break
        yield* Effect.sleep(LIFECYCLE_SETTLE_POLL_MS)
        const again = yield* readLifecycle(channel)
        if (Option.isNone(again)) break
        current = again.value
      }
      return current
    })

    /**
     * Registers the conversation again after its runtime was replaced: the
     * old subscription was registered against the old runtime and stops
     * delivering frames.
     */
    const resubscribeConversation = Effect.fn("Session.resubscribeConversation")(function* (
      channel: ChannelClient<E>,
      session: AttachedSession
    ): Effect.fn.Return<void, ServeError> {
      return yield* resubscribePermit.withPermit(
        Effect.gen(function* () {
          const prevSubId = Option.getOrUndefined(yield* Ref.getAndSet(mainSubscriptionIdRef, Option.none()))
          yield* Ref.set(subscribedRef, false)
          for (const disposer of listenerDisposers.splice(0)) {
            yield* disposer
          }
          yield* tolerate(
            channel.call(
              "zcode-agent",
              "unsubscribeConversationV4",
              unsubscribeSessionArgs(session.daemonSessionId, session.workspace, prevSubId),
              15_000
            ),
            (cause) =>
              log.debug(
                `[session] unsubscribeConversationV4 after the runtime was replaced skipped: ${renderError(cause)}`
              )
          )
          // A failed registration must not leave the session marked subscribed:
          // every later attempt would return early and no frames would arrive.
          yield* subscribeConversation(session.daemonSessionId, session.workspace, channel).pipe(
            Effect.tapError(() => Ref.set(subscribedRef, false))
          )
        })
      )
    })

    /**
     * The liveness resync (see the ServeSession doc comment). The probe first:
     * on the silently half-open socket the resubscribe's subscribe call would
     * only time out after 30s, while the 900ms probe failure lands in the
     * bounded reconnection immediately — and the fresh channel's
     * replayAfterReconnect re-subscribes anyway, so the resubscribe below then
     * merely normalizes the subscription state. A resubscribe failure on a
     * live-looking channel means the daemon refused the route; reconnecting
     * gives the subscription one more (bounded) chance before the exit.
     */
    const resyncConversation: Effect.Effect<void> = Effect.gen(function* () {
      if (yield* Ref.get(disposedRef)) return
      const session = yield* Ref.get(sessionRef)
      if (Option.isNone(session)) return
      const epochBefore = yield* Ref.get(connectionEpoch)
      yield* tolerate(preflight, (cause) =>
        log.debug(`[session] resync preflight failed (continuing): ${renderError(cause)}`)
      )
      if (yield* Ref.get(disposedRef)) return
      if ((yield* Ref.get(connectionEpoch)) !== epochBefore && (yield* Ref.get(subscribedRef))) {
        yield* log.debug("[session] conversation resynced via channel reconnect")
        return
      }
      const got = yield* Effect.result(getChannel)
      if (yield* Ref.get(disposedRef)) return
      if (Result.isFailure(got)) {
        yield* log.warn(
          `[session] conversation resync has no channel (${renderError(got.failure)}) — reconnecting so a fresh subscription replays the current rows`
        )
        yield* reconnectChannel
        return
      }
      const outcome = yield* Effect.result(resubscribeConversation(got.success, session.value))
      if (Result.isSuccess(outcome)) {
        yield* log.debug("[session] conversation resynced — the daemon replays its current rows")
        const lifecycle = yield* readLifecycle(got.success)
        if (
          Option.isSome(lifecycle) &&
          (lifecycle.value.state === "faulted" ||
            lifecycle.value.state === "stopping" ||
            lifecycle.value.state === "unloaded")
        ) {
          yield* tolerate(handlers.onLifecycle({ state: lifecycle.value.state }), (cause) =>
            log.debug(`[session] resync lifecycle dispatch failed: ${renderError(cause)}`)
          )
        }
        return
      }
      if (yield* Ref.get(disposedRef)) return
      yield* log.warn(
        `[session] conversation resync failed (${renderError(outcome.failure)}) — reconnecting so a fresh subscription replays them`
      )
      yield* reconnectChannel
    })

    /**
     * Keeps the Client's MCP servers in the session's current runtime — the
     * precondition of every Turn (issue #26).
     *
     * Invariant: a runtime holds the servers only if the Bridge created it
     * with them. The daemon reads `mcpServers` on runtime creation only, and
     * `session/resume` on a live runtime is a no-op (server-core.js 4.0.0;
     * re-verified live on runtime 4.0.0, 2026-11-24). The daemon recreates
     * runtimes on its own — daemon restart, resident-pool idle return, plugin
     * reload — without them.
     *
     * Check: the lifecycle state and generation, plus the assertion recorded
     * when the Bridge made the runtime (same daemon process, same
     * generation). Ready and matching: nothing to do. Ready and not
     * matching: stop the runtime, then resume with the servers — a resume
     * alone would leave it untouched. Absent: the resume creates it.
     *
     * Trust: a resume made the runtime only when the generation grew across
     * it. That is an inference, with one blind spot — a runtime another party
     * creates in the instant before the Bridge's resume lands is taken for
     * the Bridge's own. It needs two creations within one round-trip, and the
     * next replacement of that runtime is caught again.
     *
     * Failure: never fails. Without the servers the session still answers;
     * the failure is logged at warn and left unasserted so the next Turn
     * tries again. A resume that fails after the runtime was stopped is
     * followed by a bare resume, which restores the session without the
     * servers.
     *
     * `reattaching`: the replay after a reconnect. On a daemon that does not
     * report the lifecycle, this is the resume that creates a runtime the
     * daemon lost, with the servers.
     */
    const ensureMcpServers = Effect.fn("Session.ensureMcpServers")(function* (
      channel: ChannelClient<E>,
      reattaching = false
    ) {
      const servers = yield* Ref.get(mcpServersRef)
      const session = yield* Ref.get(sessionRef)
      if (Option.isNone(servers) || servers.value.length === 0 || Option.isNone(session)) {
        // Issue #26 asks for the empty case to be loud at re-attach: it is
        // the one state where the Bridge cannot tell a Client that
        // configures no servers from a record that was lost. One line per
        // reconnect, not per Turn.
        if (reattaching) {
          const id = Option.isSome(session) ? session.value.daemonSessionId : "(no daemon session)"
          yield* log.warn(
            `[mcp] re-attached to session ${id} with no Client MCP servers recorded — if this Client configures a toolset, it is not being re-asserted`
          )
        }
        return
      }
      const current = session.value
      const known = servers.value
      const id = current.daemonSessionId
      yield* tolerate(
        mcpPermit.withPermit(
          Effect.gen(function* () {
            const first = yield* readLifecycle(channel)
            if (Option.isNone(first)) {
              if (!reattaching) return
              // A daemon that does not report the lifecycle gives no Turn a
              // way to notice the loss: this refused resume is the last
              // thing said about it, so it is not said at debug.
              yield* tolerate(
                channel.call("zcode-session", "resumeSession", resumeArgs(current, known), RUNTIME_TIMEOUT_MS),
                (cause) =>
                  log.warn(
                    `[mcp] could not resume session ${id} with the Client's ${known.length} MCP server(s) after the reconnect — it continues without them: ${renderError(cause)}`
                  )
              )
              return
            }
            const before = yield* awaitSettledLifecycle(channel, first.value)
            if (before.state === "ready") {
              const asserted = yield* Ref.get(mcpAssertedRef)
              const connection = yield* Ref.get(connectionRef)
              const epoch = yield* Ref.get(connectionEpoch)
              const daemon = Option.isSome(connection)
                ? Option.some(daemonKey(connection.value.status, epoch))
                : Option.none<DaemonKey>()
              if (
                Option.isSome(asserted) &&
                Option.isSome(daemon) &&
                asserted.value.daemon === daemon.value &&
                asserted.value.generation === before.generation
              ) {
                return
              }
              yield* Ref.set(mcpAssertedRef, Option.none())
              if (Option.isSome(daemon)) {
                yield* log.warn(replacingRuntime(id, known.length, asserted, daemon.value, before))
              }
              yield* channel.call("zcode-agent", "stopSessionRuntime", lifecycleArgs(current), RUNTIME_TIMEOUT_MS)
            }
            // A failed resume leaves the session as it is — unloaded, or
            // live without the servers — and the Turn would then fail at
            // dispatch. The runtime the Bridge may have just stopped is
            // restored without the servers first; the next Turn puts them
            // back.
            const resumed = yield* Effect.result(
              channel.call("zcode-session", "resumeSession", resumeArgs(current, known), RUNTIME_TIMEOUT_MS)
            )
            if (Result.isFailure(resumed)) {
              yield* log.warn(
                `[mcp] resuming session ${id} with the Client's ${known.length} MCP server(s) failed — restoring its runtime without them: ${renderError(resumed.failure)}`
              )
              const restored = yield* Effect.result(
                channel.call("zcode-session", "resumeSession", lifecycleArgs(current), RUNTIME_TIMEOUT_MS)
              )
              if (Result.isFailure(restored)) {
                yield* log.warn(
                  `[mcp] could not restore the runtime of session ${id} either — this Turn fails at dispatch: ${renderError(restored.failure)}`
                )
                return
              }
              yield* resubscribeConversation(channel, current)
              yield* Ref.set(mcpAssertedRef, Option.none())
              return
            }
            const after = yield* readLifecycle(channel)
            // Every creation mints a generation. The same one after the resume
            // as before it means the resume did not create this runtime: it
            // landed on one that was already there, or joined one still being
            // made (past the settle budget) — without the servers. Nothing is
            // recorded, so the next Turn replaces that runtime; this Turn
            // goes out as it is, and a warning says so.
            if (Option.isSome(after) && after.value.generation <= before.generation) {
              yield* Ref.set(mcpAssertedRef, Option.none())
              yield* log.warn(
                `[mcp] resuming session ${id} did not replace the runtime another party made for it — this Turn runs without the Client's ${known.length} MCP server(s), and the next Turn replaces that runtime`
              )
              return
            }
            yield* resubscribeConversation(channel, current)
            // Record only the generation just read — and only if the list
            // the runtime was made with is still the Client's (the ref check
            // inside `rememberAssertion`).
            yield* rememberAssertion(known, Option.isSome(after) ? Option.some(after.value.generation) : Option.none())
          })
        ),
        (cause) =>
          log.warn(
            `[mcp] could not put the Client's MCP servers into the runtime of session ${id} — it continues without them, and the next Turn tries again: ${renderError(cause)}`
          )
      )
    })

    const restartRuntime: ServeSession["restartRuntime"] = Effect.gen(function* () {
      const session = yield* requireDaemonSession
      // Reconnecting the Channel can acquire mcpPermit to restore the Client's
      // MCP servers. Finish the reconnect before taking that permit ourselves.
      const channel = yield* getChannel
      yield* mcpPermit.withPermit(
        Effect.gen(function* () {
          // The channel was fetched before this wait, and a concurrent
          // ensureMcpServers may hold the permit long enough for the daemon
          // to restart and settle it. Re-running getChannel here would
          // deadlock — reconnectChannel's replay calls ensureMcpServers,
          // which needs this permit — so fail fast instead: the caller's
          // next attempt re-runs getChannel outside the permit and
          // reconnects there.
          if (channel.isSettled) {
            return yield* new SessionError({
              message: "channel closed while waiting for the runtime-restart permit — retry restartRuntime"
            })
          }
          // The generation of the runtime being stopped: a resume that does not
          // mint another one did not make the runtime that now exists.
          const before = yield* readLifecycle(channel)
          const mcpServers = yield* Ref.get(mcpServersRef)
          const servers = Option.isSome(mcpServers) && mcpServers.value.length > 0 ? mcpServers.value : undefined
          yield* channel.call("zcode-agent", "stopSessionRuntime", lifecycleArgs(session), RUNTIME_TIMEOUT_MS)
          // The resume is what recreates the runtime, so it is not optional and
          // not tolerated: without it the session would stay unloaded.
          yield* channel.call(
            "zcode-session",
            "resumeSession",
            servers === undefined ? lifecycleArgs(session) : resumeArgs(session, servers),
            RUNTIME_TIMEOUT_MS
          )
          // Register the conversation again, the way a reconnect does.
          yield* resubscribeConversation(channel, session)
          // Record the runtime only when the resume minted it: a resume that
          // landed on a runtime another party just made leaves it without the
          // servers, and recording it would hide that from every later Turn.
          const after = yield* readLifecycle(channel)
          const minted =
            Option.isSome(before) && Option.isSome(after) && after.value.generation > before.value.generation
          if (servers !== undefined && minted && Option.isSome(after)) {
            yield* rememberAssertion(servers, Option.some(after.value.generation))
          } else {
            yield* Ref.set(mcpAssertedRef, Option.none())
            if (servers !== undefined && Option.isSome(before) && Option.isSome(after)) {
              yield* log.warn(
                `[mcp] restarting the runtime of session ${session.daemonSessionId} did not mint a new generation — it may not hold the Client's ${servers.length} MCP server(s); the next Turn replaces it`
              )
            }
          }
          yield* log.debug(`[session] restarted runtime of ${session.daemonSessionId}`)
        })
      )
    })

    return {
      createSession,
      resumeSession,
      setMcpServers,
      sendPrompt,
      sendCompact,
      resolveInteraction,
      setMode,
      sendCommand,
      listSubagents,
      subscribeChild,
      unsubscribeChild,
      resyncConversation,
      getDaemonSessionId,
      restartRuntime,
      dispose
    } satisfies ServeSession
  })

// ---------- tolerant result decoding (pre-rewrite shape probing, typed) ----------

const rec = (value: unknown): Record<string, unknown> | undefined =>
  typeof value === "object" && value !== null && !Array.isArray(value) ? (value as Record<string, unknown>) : undefined

/**
 * `project.saveProject` has been observed to answer as a bare string id, or
 * `{id}`, or `{project:{id}}`, or `{result:{id}}`.
 */
const decodeSaveProjectId = (value: unknown): string | undefined => {
  if (typeof value === "string" && value !== "") return value
  const r = rec(value)
  if (r === undefined) return undefined
  for (const key of ["id", ["project", "id"], ["result", "id"]] as const) {
    if (typeof key === "string") {
      const direct = r[key]
      if (typeof direct === "string" && direct !== "") return direct
    } else {
      const nested = rec(r[key[0]])?.[key[1]]
      if (typeof nested === "string" && nested !== "") return nested
    }
  }
  return undefined
}

const CreateSessionShape = Schema.Struct({
  sessionId: Schema.optional(Schema.String),
  session: Schema.optional(
    Schema.Struct({ sessionId: Schema.optional(Schema.String), mode: Schema.optional(Schema.String) })
  ),
  id: Schema.optional(Schema.String),
  settings: Schema.optional(
    Schema.Struct({
      model: Schema.optional(
        Schema.Struct({
          current: Schema.optional(
            Schema.Struct({
              ref: Schema.optional(
                Schema.Struct({ providerId: Schema.optional(Schema.String), modelId: Schema.optional(Schema.String) })
              ),
              options: Schema.optional(Schema.Struct({ reasoningLevel: Schema.optional(Schema.String) }))
            })
          ),
          available: Schema.optional(
            Schema.Array(
              Schema.Struct({
                ref: Schema.optional(
                  Schema.Struct({
                    providerId: Schema.optional(Schema.String),
                    modelId: Schema.optional(Schema.String)
                  })
                ),
                label: Schema.optional(Schema.String),
                providerLabel: Schema.optional(Schema.String),
                contextWindow: Schema.optional(Schema.Finite),
                reasoning: Schema.optional(
                  Schema.Struct({
                    levels: Schema.optional(
                      Schema.Array(Schema.Struct({ value: Schema.String, label: Schema.optional(Schema.String) }))
                    ),
                    defaultLevel: Schema.optional(Schema.String)
                  })
                )
              })
            )
          )
        })
      )
    })
  ),
  slashCommands: Schema.optional(Schema.Unknown)
})
type CreateSessionShape = typeof CreateSessionShape.Type

const decodeCreateSessionShape = Schema.decodeUnknownSync(CreateSessionShape)

interface DecodedCreate {
  daemonSessionId: string
  models: AvailableModel[]
  currentModel?: string
  currentMode?: string
  slashCommands?: Array<{ name: string; description?: string }>
}

const decodeCreateSession = (result: unknown, fallbackSessionId?: string): DecodedCreate | undefined => {
  let shape: CreateSessionShape
  try {
    shape = decodeCreateSessionShape(result)
  } catch {
    return undefined
  }
  const daemonSessionId = shape.sessionId ?? shape.session?.sessionId ?? shape.id ?? fallbackSessionId
  if (daemonSessionId === undefined || daemonSessionId === "") return undefined

  const settings = shape.settings ?? {}
  const models: AvailableModel[] = (settings.model?.available ?? [])
    .map((m) => ({
      providerId: m.ref?.providerId ?? "",
      modelId: m.ref?.modelId ?? "",
      ...(m.label !== undefined ? { label: m.label } : {}),
      ...(m.providerLabel !== undefined ? { providerLabel: m.providerLabel } : {}),
      ...(m.contextWindow !== undefined ? { contextWindow: m.contextWindow } : {}),
      reasoningLevels: m.reasoning?.levels?.map((l) => ({ value: l.value, label: l.label ?? l.value })),
      ...(m.reasoning?.defaultLevel !== undefined ? { reasoningDefaultLevel: m.reasoning.defaultLevel } : {})
    }))
    .filter((m) => m.modelId !== "")

  const currentRef = settings.model?.current
  const current =
    currentRef?.ref?.providerId !== undefined && currentRef?.ref?.modelId !== undefined
      ? `${currentRef.ref.providerId}/${currentRef.ref.modelId}`
      : currentRef?.ref?.modelId

  const rawSlash = Array.isArray(shape.slashCommands) ? (shape.slashCommands as Array<Record<string, unknown>>) : []
  const slashCommands = rawSlash
    .filter((c) => typeof c?.name === "string" && (c.name as string) !== "")
    .map((c) => ({
      name: c.name as string,
      ...(typeof c.description === "string" ? { description: c.description } : {})
    }))

  const currentMode = shape.session?.mode

  return {
    daemonSessionId,
    models,
    ...(current !== undefined ? { currentModel: current } : {}),
    ...(currentMode !== undefined ? { currentMode } : {}),
    slashCommands
  }
}

const decodeSkills = (result: unknown): DiscoveredSkill[] => {
  const r = rec(result)
  const rawSkills = Array.isArray(r?.["skills"]) ? (r!["skills"] as Array<Record<string, unknown>>) : []
  return rawSkills
    .filter(
      (s) =>
        s !== null &&
        typeof s === "object" &&
        s["enabled"] !== false &&
        typeof s["name"] === "string" &&
        (s["name"] as string).trim() !== ""
    )
    .map((s) => {
      const name = (s["name"] as string).trim()
      const description = typeof s["description"] === "string" ? s["description"].trim() : undefined
      const path = typeof s["path"] === "string" ? s["path"] : undefined
      return {
        name,
        ...(description !== undefined && description !== "" ? { description } : {}),
        ...(path !== undefined ? { path } : {})
      }
    })
}

const SubagentEntryShape = Schema.Struct({
  childSessionId: Schema.String,
  subagentType: Schema.String,
  status: Schema.String,
  toolCallId: Schema.optional(Schema.String),
  title: Schema.optional(Schema.String),
  summary: Schema.optional(Schema.String)
})
const decodeSubagentEntryShape = Schema.decodeUnknownOption(SubagentEntryShape)

const SubagentsSnapshotShape = Schema.Struct({
  revision: Schema.optional(Schema.Finite),
  childSessionIds: Schema.optional(Schema.Array(Schema.String)),
  running: Schema.optional(Schema.Array(Schema.Unknown)),
  ended: Schema.optional(
    Schema.Struct({
      total: Schema.optional(Schema.Finite),
      items: Schema.optional(Schema.Array(Schema.Unknown)),
      nextCursor: Schema.optional(Schema.String)
    })
  )
})
const decodeSubagentsSnapshotShape = Schema.decodeUnknownOption(SubagentsSnapshotShape)

/**
 * Tolerant `session/subagents` decode — the result arrives as
 * `{ revision, childSessionIds, running[], ended: { total, items, nextCursor? }
 * }` (see SubagentsSnapshot provenance). Entries missing any of childSessionId
 * / subagentType / status are dropped; everything else is taken when it has
 * the right primitive type, conforming to Schema decoding.
 */
const decodeSubagents = (result: unknown): SubagentsSnapshot | undefined => {
  const opt = decodeSubagentsSnapshotShape(result)
  if (Option.isNone(opt)) return undefined
  const r = opt.value
  const parseEntries = (arr: readonly unknown[] | undefined): SubagentEntry[] => {
    if (!Array.isArray(arr)) return []
    const entries: SubagentEntry[] = []
    for (const item of arr) {
      const entryOpt = decodeSubagentEntryShape(item)
      if (Option.isSome(entryOpt)) {
        const val = entryOpt.value
        entries.push({
          childSessionId: val.childSessionId,
          subagentType: val.subagentType,
          status: val.status,
          ...(val.toolCallId !== undefined ? { toolCallId: val.toolCallId } : {}),
          ...(val.title !== undefined ? { title: val.title } : {}),
          ...(val.summary !== undefined ? { summary: val.summary } : {})
        })
      }
    }
    return entries
  }
  return {
    revision: r.revision ?? 0,
    running: parseEntries(r.running),
    ended: {
      total: r.ended?.total ?? 0,
      items: parseEntries(r.ended?.items)
    }
  }
}

const SubscribeAckShape = Schema.Struct({
  ack: Schema.optional(Schema.Struct({ subscriptionId: Schema.optional(Schema.String) })),
  subscriptionId: Schema.optional(Schema.String)
})
const decodeSubscribeAckShape = Schema.decodeUnknownOption(SubscribeAckShape)

const decodeSubscriptionId = (result: unknown): string | undefined => {
  const opt = decodeSubscribeAckShape(result)
  if (Option.isNone(opt)) return undefined
  const id = opt.value.ack?.subscriptionId ?? opt.value.subscriptionId
  return id !== undefined && id !== "" ? id : undefined
}
