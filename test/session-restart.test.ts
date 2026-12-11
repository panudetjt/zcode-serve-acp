import * as BunSocket from "@effect/platform-bun/BunSocket"
import { Cause, Effect, Exit, Fiber, Layer, Option } from "effect"
import type * as ScopeType from "effect/Scope"
import { describe, expect, test } from "bun:test"
import { Log } from "../src/log.ts"
import { BridgeExit } from "../src/serve/bridge.ts"
import { Daemon } from "../src/serve/daemon.ts"
import { ServeSessionFactory, type ServeSession } from "../src/serve/session.ts"
import { decodeRpcMessage, encodeRpcMessage, MSG } from "../src/serve/wire.ts"

// These tests expect the t3-code loopback http fixture to reach a runtime
// unchanged. Pin the stdio relay to "not installed" so the outcome does not
// depend on whether scripts/install.sh has run on this machine.
process.env.ZCODE_SERVE_ACP_HTTP2STDIO_NODE = "/nonexistent/zcode-relay-test/node.exe"
process.env.ZCODE_SERVE_ACP_HTTP2STDIO_SCRIPT = "/nonexistent/zcode-relay-test/mcp-stdio-relay.mjs"

/**
 * The real ServeSession against a fake daemon socket: the session-id seam the
 * orphan tool-part recovery hangs on, and the runtime restart it asks for.
 */

// Recovery must never fire here — a fake that dies loudly (instead of exiting
// the test process) keeps that honest.
const fakeBridgeExit = BridgeExit.of({
  exit: (reason) => Effect.die(new Error(`BridgeExit requested in test: ${reason}`))
})

const DAEMON_SESSION = "daemon-sess-restart-1"
const CWD = "/ws/restart"
const WORKSPACE = { sessionId: DAEMON_SESSION, workspacePath: CWD, workspaceIdentity: CWD }

interface ServerCall {
  channel: string
  method: string
  arg: unknown
}

const errorOf = (exit: Exit.Exit<unknown, unknown>): unknown =>
  Exit.isFailure(exit) ? Option.getOrUndefined(Cause.findErrorOption(exit.cause)) : undefined

/** How the fake daemon answers the RPCs a runtime restart is made of. */
interface DaemonBehaviour {
  stop?: "reject"
  /** "hold" parks the first resumeSession until the socket closes (the settle then fails it, like a daemon restart would). */
  resume?: "reject" | "hold"
  resubscribe?: "reject"
  unsubscribe?: "reject"
}

/** Runs `body` with a real session in front of a fake daemon. */
const run = async (
  behaviour: DaemonBehaviour,
  body: (helpers: {
    session: ServeSession
    calls: ServerCall[]
    restartDaemon: () => void
    /** Closes the server-side websocket — the way a daemon restart settles the Channel. */
    closeChannel: () => void
    /** Polls until the fake has seen the socket close, i.e. the Channel has settled. */
    waitUntilChannelClosed: Effect.Effect<void>
    /** Polls until the fake has received `n` resumeSession RPCs. */
    waitUntilResumeCalls: (n: number) => Effect.Effect<void>
  }) => Effect.Effect<void, unknown, ScopeType.Scope>
): Promise<void> => {
  const calls: ServerCall[] = []
  let daemonPid = 1
  let subscriptions = 0
  let serverWs: import("bun").ServerWebSocket<unknown> | undefined
  let channelClosed = false
  const server = Bun.serve({
    port: 0,
    fetch(req, server) {
      if (server.upgrade(req)) return
      return new Response("Not found", { status: 404 })
    },
    websocket: {
      open(ws) {
        serverWs = ws
        ws.send(encodeRpcMessage([MSG.Initialize]))
      },
      close() {
        channelClosed = true
      },
      message(ws, msg) {
        const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
        const decoded = decodeRpcMessage(raw)
        if (decoded.header[0] !== MSG.Promise) return
        const id = decoded.header[1] as number
        const channel = decoded.header[2] as string
        const method = decoded.header[3] as string
        calls.push({ channel, method, arg: (decoded.body as unknown[])?.[0] })
        const ok = (result: unknown) => ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], result))
        const refuse = (message: string) => ws.send(encodeRpcMessage([MSG.PromiseError, id], { message }))
        if (channel === "project" && method === "saveProject") {
          ok({ project: { id: "p-restart" } })
        } else if (channel === "zcode-session" && method === "createSession") {
          ok({
            sessionId: DAEMON_SESSION,
            session: { sessionId: DAEMON_SESSION, mode: "plan" },
            settings: {
              model: {
                current: { ref: { providerId: "zai", modelId: "glm-5" } },
                available: [{ ref: { providerId: "zai", modelId: "glm-5" } }]
              }
            }
          })
        } else if (method === "stopSessionRuntime") {
          if (behaviour.stop === "reject") refuse("lifecycle unsupported")
          else ok({ completed: true })
        } else if (channel === "zcode-session" && method === "resumeSession") {
          if (behaviour.resume === "reject") refuse("resume refused")
          else if (
            behaviour.resume === "hold" &&
            calls.filter((call) => call.method === "resumeSession").length === 1
          ) {
            // Park the reply forever: the socket settle below fails the parked
            // call on the client side, exactly as a daemon restart would.
            void new Promise<void>(() => {})
          } else ok({ ok: true })
        } else if (method === "unsubscribeConversationV4" && behaviour.unsubscribe === "reject") {
          refuse("unsubscribe refused")
        } else if (method === "subscribeConversationV4" && ++subscriptions > 1) {
          if (behaviour.resubscribe === "reject") refuse("subscribe refused")
          else ok({ subscribed: true })
        } else if (method === "sendConversationCommandV4") {
          ok({ status: "accepted" })
        } else {
          ok({})
        }
      }
    }
  })

  const readStatus = Effect.sync(() => ({ host: "localhost", port: server.port ?? 0, state: "ready", pid: daemonPid }))
  const waitUntil = (condition: () => boolean): Effect.Effect<void> =>
    Effect.gen(function* () {
      while (!condition()) yield* Effect.sleep("5 millis")
    })
  const prog = Effect.gen(function* () {
    const factory = yield* ServeSessionFactory
    const session = yield* factory.create(CWD, {
      onConversationFrame: () => Effect.void,
      onChildFrame: () => Effect.void,
      onLifecycle: () => Effect.void,
      onRequest: () => Effect.succeed(undefined),
      onClosed: () => Effect.void
    })
    yield* body({
      session,
      calls,
      restartDaemon: () => {
        daemonPid += 1
      },
      closeChannel: () => serverWs?.close(),
      waitUntilChannelClosed: waitUntil(() => channelClosed),
      waitUntilResumeCalls: (n) => waitUntil(() => calls.filter((call) => call.method === "resumeSession").length >= n)
    })
    yield* session.dispose
  }).pipe(
    Effect.provide(ServeSessionFactory.layerNoDeps),
    Effect.provide(
      Layer.succeed(Daemon, {
        connect: Effect.map(readStatus, (status) => ({
          status,
          token: "tok",
          wsPath: "/ws"
        })),
        readStatus,
        getCapability: () => Effect.succeed("cap")
      })
    ),
    Effect.provide(Layer.succeed(BridgeExit, fakeBridgeExit)),
    Effect.provide(BunSocket.layerWebSocketConstructor),
    Effect.provide(Log.layerQuiet),
    Effect.scoped
  )

  try {
    await Effect.runPromise(prog)
  } finally {
    server.stop(true)
  }
}

const mcpInput = [{ type: "http" as const, name: "t3-code", url: "http://127.0.0.1:4000" }]
const daemonMcp = [
  { name: "t3-code", type: "http", url: "http://127.0.0.1:4000", headers: [], isolation: "session", alwaysLoad: true }
]
const RESTART_RPCS = ["stopSessionRuntime", "resumeSession", "unsubscribeConversationV4", "subscribeConversationV4"]
/** The RPCs of one runtime restart, in order (the first subscription belongs to createSession). */
const restartTrace = (calls: ServerCall[]): Array<string> =>
  calls
    .filter((call) => RESTART_RPCS.includes(call.method))
    .slice(1)
    .map((call) => call.method)

describe("ServeSession restartRuntime and getDaemonSessionId", () => {
  test("getDaemonSessionId is undefined until createSession, then names the daemon's session", async () => {
    await run({}, ({ session }) =>
      Effect.gen(function* () {
        expect(yield* session.getDaemonSessionId).toBeUndefined()
        yield* session.createSession(undefined, mcpInput)
        expect(yield* session.getDaemonSessionId).toBe(DAEMON_SESSION)
      })
    )
  })

  test("restartRuntime stops the runtime and resumes the session with the Client's MCP servers", async () => {
    await run({}, ({ session, calls }) =>
      Effect.gen(function* () {
        yield* session.createSession(undefined, mcpInput)
        yield* session.restartRuntime

        expect(restartTrace(calls)).toEqual([
          "stopSessionRuntime",
          "resumeSession",
          "unsubscribeConversationV4",
          "subscribeConversationV4"
        ])
        const stop = calls.find((call) => call.method === "stopSessionRuntime")
        expect(stop?.channel).toBe("zcode-agent")
        expect(stop?.arg).toEqual(WORKSPACE)
        // Flat like createSession: the daemon reads workspacePath / workspaceIdentity at the top level.
        const resume = calls.find((call) => call.method === "resumeSession")
        expect(resume?.channel).toBe("zcode-session")
        expect(resume?.arg).toEqual({ ...WORKSPACE, mcpServers: daemonMcp })
        // A lifecycle restart is never asked for: it drops the Client's MCP servers.
        expect(calls.filter((call) => call.method === "restartSessionRuntime")).toHaveLength(0)
      })
    )
  })

  test("without MCP servers the resume carries none, and it is still what recreates the runtime", async () => {
    await run({}, ({ session, calls }) =>
      Effect.gen(function* () {
        yield* session.createSession(undefined, undefined)
        yield* session.restartRuntime
        expect(restartTrace(calls)).toEqual([
          "stopSessionRuntime",
          "resumeSession",
          "unsubscribeConversationV4",
          "subscribeConversationV4"
        ])
        expect(calls.find((call) => call.method === "resumeSession")?.arg).toEqual(WORKSPACE)
      })
    )
  })

  test("restarts the runtime and admits the next Turn after a Daemon restart with Client MCP servers", async () => {
    await run({}, ({ session, calls, restartDaemon }) =>
      Effect.gen(function* () {
        yield* session.createSession(undefined, mcpInput)
        restartDaemon()

        yield* session.restartRuntime.pipe(Effect.timeout("1 second"))
        yield* session.sendPrompt("Continue after the interrupted tool call")

        expect(calls.filter((call) => call.method === "initialize")).toHaveLength(2)
        expect(calls.filter((call) => call.method === "resumeSession").map((call) => call.arg)).toEqual([
          { ...WORKSPACE, mcpServers: daemonMcp },
          { ...WORKSPACE, mcpServers: daemonMcp }
        ])
        expect(calls.filter((call) => call.method === "sendConversationCommandV4")).toHaveLength(1)
      })
    )
  })

  test("a channel that settles while the restart permit is held fails restartRuntime with a retryable error — the retry succeeds", async () => {
    await run({ resume: "hold" }, ({ session, calls, closeChannel, waitUntilChannelClosed, waitUntilResumeCalls }) =>
      Effect.gen(function* () {
        yield* session.createSession(undefined, mcpInput)
        // Occupy the mcpPermit the way a concurrent ensureMcpServers would:
        // a restartRuntime parked at its resume inside the permit block.
        const holder = yield* Effect.forkScoped(session.restartRuntime)
        yield* waitUntilResumeCalls(1)
        // A second restart fetches its (still live) channel and then queues
        // on the permit. yieldNow lets it reach that wait before the daemon
        // restarts: its getChannel path has no suspension in between, so one
        // scheduler turn is enough.
        const contender = yield* Effect.forkScoped(session.restartRuntime)
        yield* Effect.yieldNow
        // The daemon restarts — the socket closes and settles the channel —
        // while the permit is held. The settle fails the parked resume, the
        // holder fails and frees the permit, and the contender must fail
        // fast at the top of the block: re-running getChannel inside the
        // permit would deadlock against replayAfterReconnect's
        // ensureMcpServers.
        closeChannel()
        yield* waitUntilChannelClosed
        expect(String(errorOf(yield* Fiber.await(contender)))).toContain(
          "channel closed while waiting for the runtime-restart permit"
        )
        // The holder failed on the settled channel — the pre-existing
        // behaviour the fail-fast refines, not a deadlock.
        yield* Fiber.await(holder)
        // The next attempt reconnects outside the permit (a fresh
        // initialize) and restarts cleanly; every resume carries the
        // Client's MCP servers — the parked one, the replay's, its own.
        yield* session.restartRuntime
        expect(calls.filter((call) => call.method === "initialize")).toHaveLength(2)
        const resumes = calls.filter((call) => call.method === "resumeSession")
        expect(resumes.map((call) => call.arg)).toEqual([
          { ...WORKSPACE, mcpServers: daemonMcp },
          { ...WORKSPACE, mcpServers: daemonMcp },
          { ...WORKSPACE, mcpServers: daemonMcp }
        ])
      })
    )
  })

  test("a refused stop or a refused resume fails restartRuntime — a half-restarted session is never reported as restarted", async () => {
    await run({ stop: "reject" }, ({ session, calls }) =>
      Effect.gen(function* () {
        yield* session.createSession(undefined, mcpInput)
        expect(String(errorOf(yield* Effect.exit(session.restartRuntime)))).toContain("lifecycle unsupported")
        // Nothing else is attempted once the stop is refused.
        expect(calls.filter((call) => call.method === "resumeSession")).toHaveLength(0)
      })
    )
    await run({ resume: "reject" }, ({ session }) =>
      Effect.gen(function* () {
        yield* session.createSession(undefined, mcpInput)
        expect(String(errorOf(yield* Effect.exit(session.restartRuntime)))).toContain("resume refused")
      })
    )
  })

  test("a refused re-subscription fails restartRuntime instead of leaving the session deaf", async () => {
    await run({ resubscribe: "reject" }, ({ session, calls }) =>
      Effect.gen(function* () {
        yield* session.createSession(undefined, undefined)
        expect(String(errorOf(yield* Effect.exit(session.restartRuntime)))).toContain("subscribe refused")
        expect(calls.filter((call) => call.method === "resumeSession")).toHaveLength(1)
      })
    )
  })

  test("a refused unsubscribe is best-effort: the conversation is registered again anyway", async () => {
    await run({ unsubscribe: "reject" }, ({ session, calls }) =>
      Effect.gen(function* () {
        yield* session.createSession(undefined, undefined)
        yield* session.restartRuntime
        expect(restartTrace(calls)).toEqual([
          "stopSessionRuntime",
          "resumeSession",
          "unsubscribeConversationV4",
          "subscribeConversationV4"
        ])
      })
    )
  })

  test("restartRuntime before createSession fails with SessionError and calls nothing", async () => {
    await run({}, ({ session, calls }) =>
      Effect.gen(function* () {
        expect(String(errorOf(yield* Effect.exit(session.restartRuntime)))).toContain("no daemon session")
        expect(restartTrace(calls)).toEqual([])
      })
    )
  })
})
