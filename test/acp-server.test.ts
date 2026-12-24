import { afterEach, describe, expect, test } from "bun:test"
import * as BunFileSystem from "@effect/platform-bun/BunFileSystem"
import fsSync from "node:fs"
import os from "node:os"
import path from "node:path"
import { Effect, Fiber, Latch, ManagedRuntime } from "effect"
import { FileSystem } from "effect/FileSystem"
import { TestClock } from "effect/testing"
import { AcpServer } from "../src/acp/server.ts"
import type { McpServer } from "../src/acp/protocol.ts"
import { ClientRequestError, SessionError } from "../src/errors.ts"
import { Log } from "../src/log.ts"
import type { DeadStreamProbe } from "../src/serve/deadstream.ts"
import {
  ServeSessionFactory,
  type AvailableModel,
  type ServeSession,
  type SessionHandlers,
  type SubagentsSnapshot
} from "../src/serve/session.ts"
import type { AcpUpdate } from "../src/translate/translator.ts"

const mockLog: Log["Service"] = {
  debug: () => Effect.void,
  warn: () => Effect.void,
  debugSync: () => {},
  warnSync: () => {}
}

const activeTestRuntimes: Array<ManagedRuntime.ManagedRuntime<TestClock.TestClock, never>> = []

afterEach(async () => {
  await Promise.all(activeTestRuntimes.splice(0).map((runtime) => runtime.dispose()))
})

/**
 * Shared ManagedRuntime holding one TestClock + tracking scheduler for a test.
 * Keeping the runtime alive until afterEach preserves TestClock's scope and
 * hung-test warnings while letting `adjust` drive sleeps deterministically.
 */
function makeTestClockRun(): {
  run: <A, E>(effect: Effect.Effect<A, E>) => Promise<A>
  adjust: (millis: number) => Promise<void>
} {
  const runtime = ManagedRuntime.make(TestClock.layer())
  activeTestRuntimes.push(runtime)
  return {
    run: (effect) => runtime.runPromise(effect),
    adjust: (millis: number) => runtime.runPromise(TestClock.adjust(`${millis} millis`))
  }
}

function makeSubagentHarness(opts?: {
  subagentWakeGraceMs?: number
  staleFrameMs?: number
  turnTimeoutMs?: number
  listSubagents?: () => Effect.Effect<SubagentsSnapshot, SessionError>
  subscribeChild?: (id: string) => Effect.Effect<void, SessionError>
  onResync?: () => Effect.Effect<void>
  deadStreamProbe?: DeadStreamProbe["Service"]
}) {
  const { run, adjust } = makeTestClockRun()
  let capturedHandlers: SessionHandlers<unknown> | undefined
  const notifications: Array<{ method: string; params: unknown }> = []
  const subscribed: string[] = []
  const unsubscribed: string[] = []
  const emptySnapshot: SubagentsSnapshot = {
    revision: 1,
    running: [],
    ended: { total: 0, items: [] }
  }
  const promptStarted = Latch.makeUnsafe()
  const resyncs: number[] = []
  const mockSession: ServeSession = {
    createSession: () =>
      Effect.succeed({ daemonSessionId: "daemon-bg", models: sampleModels, skills: [], raw: undefined }),
    resumeSession: (daemonSessionId) =>
      Effect.succeed({ daemonSessionId, models: sampleModels, skills: [], raw: undefined }),
    setMcpServers: () => Effect.void,
    sendPrompt: () =>
      Effect.sync(() => {
        promptStarted.openUnsafe()
        return { inputId: "inp-bg" }
      }),
    sendCompact: () => Effect.succeed({ inputId: "inp-compact" }),
    setMode: () => Effect.void,
    sendCommand: () => Effect.void,
    resolveInteraction: () => Effect.succeed({ resolved: true }),
    listSubagents: opts?.listSubagents ?? (() => Effect.succeed(emptySnapshot)),
    subscribeChild:
      opts?.subscribeChild ??
      ((id: string) =>
        Effect.sync(() => {
          subscribed.push(id)
        })),
    unsubscribeChild: (id: string) =>
      Effect.sync(() => {
        unsubscribed.push(id)
      }),
    resyncConversation: Effect.gen(function* () {
      resyncs.push(resyncs.length + 1)
      if (opts?.onResync !== undefined) yield* opts.onResync()
    }),
    getDaemonSessionId: Effect.succeed("daemon-bg"),
    restartRuntime: Effect.void,
    dispose: Effect.void
  }
  const sessions: ServeSessionFactory["Service"] = {
    create: <E>(_cwd: string, handlers: SessionHandlers<E>) => {
      capturedHandlers = handlers as SessionHandlers<unknown>
      return Effect.succeed(mockSession)
    }
  }
  const testServer = AcpServer.make({
    sessions,
    log: mockLog,
    emitNotification: (method, params) => {
      notifications.push({ method, params })
      return Effect.void
    },
    clientRequest: () => Effect.fail(new ClientRequestError({ message: "no client" })),
    fallbackModels: Effect.succeed(sampleModels),
    subagentWakeGraceMs: opts?.subagentWakeGraceMs ?? 80,
    ...(opts?.staleFrameMs !== undefined ? { staleFrameMs: opts.staleFrameMs } : {}),
    ...(opts?.turnTimeoutMs !== undefined ? { turnTimeoutMs: opts.turnTimeoutMs } : {}),
    ...(opts?.deadStreamProbe !== undefined ? { deadStreamProbe: opts.deadStreamProbe } : {})
  })
  const requireHandlers = (): SessionHandlers<unknown> => {
    if (capturedHandlers === undefined) throw new Error("session handlers not captured")
    return capturedHandlers
  }
  const sendFrame = (deltas: unknown[]) =>
    run(requireHandlers().onConversationFrame({ payload: { kind: "deltas", deltas } }))
  const sendChildFrame = (childId: string, deltas: unknown[]) =>
    run(requireHandlers().onChildFrame(childId, { payload: { kind: "deltas", deltas } }))
  /** A daemon subscribe snapshot frame — rows.window replayed from fromSeq 0. */
  const sendSnapshotFrame = (rows: unknown[]) =>
    run(
      requireHandlers().onConversationFrame({
        wireVersion: 3,
        kind: "complete",
        deliveryKind: "online",
        topic: "conversation/daemon-bg",
        frame: {
          topic: "conversation/daemon-bg",
          fromSeq: 0,
          toSeq: 1,
          payload: { kind: "snapshot", snapshot: { rows: { window: rows } } }
        }
      })
    )
  /** Fork session/prompt and wait until it reaches sendPrompt (past startTurn). */
  const runPrompt = (args: { sessionId: string } & Record<string, unknown>) => {
    promptStarted.closeUnsafe()
    const fiber = run(Effect.forkDetach(testServer.handle("session/prompt", args)))
    return run(promptStarted.await).then(() => fiber)
  }
  const sessionUpdates = (): AcpUpdate[] =>
    notifications.filter((n) => n.method === "session/update").map((n) => (n.params as { update: AcpUpdate }).update)
  return {
    testServer,
    notifications,
    subscribed,
    unsubscribed,
    resyncs,
    sendFrame,
    sendChildFrame,
    sendSnapshotFrame,
    sessionUpdates,
    requireHandlers,
    run,
    adjust,
    runPrompt
  }
}

const sampleModels: AvailableModel[] = [
  {
    providerId: "zai-provider",
    modelId: "GLM-5.3",
    label: "GLM-5.3",
    providerLabel: "Z.AI Individual Coding Plan",
    reasoningLevels: [{ value: "max", label: "max" }],
    reasoningDefaultLevel: "max"
  }
]

const mockSessionInstance = {
  createSession: () =>
    Effect.succeed({
      models: sampleModels,
      currentModel: "zai-provider/GLM-5.3",
      skills: [],
      currentMode: "default"
    }),
  setMcpServers: () => Effect.void,
  sendPrompt: () => Effect.succeed({ inputId: "mock-inp" }),
  setMode: () => Effect.void,
  sendCommand: () => Effect.void,
  dispose: Effect.void
} as unknown as ServeSession

let createCalls = 0
const mockSessions = {
  create: () => {
    createCalls++
    return Effect.succeed(mockSessionInstance)
  }
} as unknown as ServeSessionFactory["Service"]

describe("AcpServer Effect handler", () => {
  const server = AcpServer.make({
    sessions: mockSessions,
    log: mockLog,
    emitNotification: () => Effect.void,
    clientRequest: () => Effect.die(new Error("not implemented")),
    fallbackModels: Effect.succeed(sampleModels)
  })

  test("initialize handshake returns valid ACP agent info and capabilities", async () => {
    const res = (await Effect.runPromise(server.handle("initialize", {}))) as {
      protocolVersion: number
      info: { name: string; title: string; version: string }
      capabilities: {
        loadSession: boolean
        sessionCapabilities: { resume: Record<string, never>; close: Record<string, never> }
        promptCapabilities: { audio: boolean; embeddedContext: boolean; image: boolean }
        mcpCapabilities?: { http: boolean; sse: boolean }
      }
      agentInfo: { name: string; title: string; version: string }
      agentCapabilities: {
        loadSession: boolean
        sessionCapabilities: { resume: Record<string, never>; close: Record<string, never> }
        promptCapabilities: { audio: boolean; embeddedContext: boolean; image: boolean }
        mcpCapabilities?: { http: boolean; sse: boolean }
      }
    }

    expect(res.protocolVersion).toBe(2)
    expect("info" in res).toBe(true)
    expect(res.info.name).toBe("zcode-serve-acp")
    expect(res.capabilities.loadSession).toBe(true)
    expect(res.capabilities.sessionCapabilities.close).toBeDefined()
    expect(res.capabilities.mcpCapabilities).toEqual({ http: true, sse: true })
    expect(res.agentInfo.name).toBe("zcode-serve-acp")
    expect(res.agentCapabilities.loadSession).toBe(true)
    expect(res.agentCapabilities.sessionCapabilities.close).toBeDefined()
    expect(res.agentCapabilities.mcpCapabilities).toEqual({ http: true, sse: true })
  })

  test("initialize honors the client's requested ACP version", async () => {
    const v1 = (await Effect.runPromise(server.handle("initialize", { protocolVersion: 1 }))) as {
      protocolVersion: number
    }
    expect(v1.protocolVersion).toBe(1)

    const v2 = (await Effect.runPromise(server.handle("initialize", { protocolVersion: 2 }))) as {
      protocolVersion: number
    }
    expect(v2.protocolVersion).toBe(2)
  })

  test("session/new maps a Windows cwd to a WSL path", async () => {
    let capturedCwd: string | undefined
    const wslServer = AcpServer.make({
      sessions: {
        create: (cwd: string) => {
          capturedCwd = cwd
          return Effect.succeed(mockSessionInstance)
        }
      } as unknown as ServeSessionFactory["Service"],
      log: mockLog,
      emitNotification: () => Effect.void,
      clientRequest: () => Effect.die(new Error("not implemented")),
      fallbackModels: Effect.succeed(sampleModels),
      wsl: () => true
    })

    await Effect.runPromise(wslServer.handle("session/new", { cwd: "C:\\Users\\jame\\project", sessionId: "sess-wsl" }))
    expect(capturedCwd).toBe("/mnt/c/Users/jame/project")
  })

  test("session/new leaves a UNC path for another distro alone", async () => {
    let capturedCwd: string | undefined
    const wslServer = AcpServer.make({
      sessions: {
        create: (cwd: string) => {
          capturedCwd = cwd
          return Effect.succeed(mockSessionInstance)
        }
      } as unknown as ServeSessionFactory["Service"],
      log: mockLog,
      emitNotification: () => Effect.void,
      clientRequest: () => Effect.die(new Error("not implemented")),
      fallbackModels: Effect.succeed(sampleModels),
      wsl: () => true,
      wslDistro: () => "Ubuntu-24.04"
    })

    await Effect.runPromise(
      wslServer.handle("session/new", { cwd: "\\\\wsl$\\Debian\\home\\jame\\project", sessionId: "sess-other" })
    )
    expect(capturedCwd).toBe("\\\\wsl$\\Debian\\home\\jame\\project")
  })

  test("session/new and session/load accept mcpServers and pass them to ServeSession; an empty list keeps the session's", async () => {
    let capturedCreateMcpServers: unknown
    let capturedSetMcpServers: unknown
    let setMcpServersCalls = 0

    const mockSessionWithMcp = {
      createSession: (_modelSel: unknown, mcpServers?: readonly McpServer[]) => {
        capturedCreateMcpServers = mcpServers
        return Effect.succeed({
          models: sampleModels,
          currentModel: "zai-provider/GLM-5.3",
          skills: [],
          currentMode: "default"
        })
      },
      setMcpServers: (mcpServers: readonly McpServer[]) => {
        setMcpServersCalls += 1
        capturedSetMcpServers = mcpServers
        return Effect.void
      },
      sendPrompt: () => Effect.succeed({ inputId: "mock-inp" }),
      setMode: () => Effect.void,
      sendCommand: () => Effect.void,
      dispose: Effect.void
    } as unknown as ServeSession

    const srv = AcpServer.make({
      sessions: {
        create: () => Effect.succeed(mockSessionWithMcp)
      } as unknown as ServeSessionFactory["Service"],
      log: mockLog,
      emitNotification: () => Effect.void,
      clientRequest: () => Effect.die(new Error("not implemented")),
      fallbackModels: Effect.succeed(sampleModels)
    })

    const mcpServers = [
      {
        type: "http",
        name: "t3-code",
        url: "http://127.0.0.1:51234",
        headers: [{ name: "Authorization", value: "Bearer token-1" }]
      }
    ]

    // session/new passes mcpServers to createSession
    const newRes = (await Effect.runPromise(
      srv.handle("session/new", {
        cwd: "/tmp/workspace",
        sessionId: "sess-mcp-test",
        mcpServers
      })
    )) as { sessionId: string }

    expect(newRes.sessionId).toBe("sess-mcp-test")
    expect(capturedCreateMcpServers).toEqual(mcpServers)

    // session/load on existing session updates mcpServers via setMcpServers
    const updatedMcpServers = [
      {
        type: "http",
        name: "t3-code",
        url: "http://127.0.0.1:59999",
        headers: [{ name: "Authorization", value: "Bearer token-2" }]
      }
    ]
    const loadRes = (await Effect.runPromise(
      srv.handle("session/load", {
        cwd: "/tmp/workspace",
        sessionId: "sess-mcp-test",
        mcpServers: updatedMcpServers
      })
    )) as { sessionId: string }

    expect(loadRes.sessionId).toBe("sess-mcp-test")
    expect(capturedSetMcpServers).toEqual(updatedMcpServers)

    // session/load with an empty list — or without one — keeps the servers
    // the session has (issue #26): the Bridge's record is the only one there
    // is, and the runtime the next Turn runs on is created from it. Neither
    // call may reach setMcpServers at all, so the captured array stays the
    // one the previous update passed.
    const callsBefore = setMcpServersCalls
    const capturedBefore = capturedSetMcpServers
    await Effect.runPromise(
      srv.handle("session/load", {
        cwd: "/tmp/workspace",
        sessionId: "sess-mcp-test",
        mcpServers: []
      })
    )
    await Effect.runPromise(srv.handle("session/resume", { cwd: "/tmp/workspace", sessionId: "sess-mcp-test" }))
    expect(setMcpServersCalls).toBe(callsBefore)
    expect(capturedSetMcpServers).toBe(capturedBefore)
  })

  test("authenticate and auth/authenticate return empty result (daemon owns credentials)", async () => {
    expect(await Effect.runPromise(server.handle("authenticate", {}))).toEqual({})
    expect(await Effect.runPromise(server.handle("auth/authenticate", {}))).toEqual({})
  })

  test("session/new, session/set_mode, session/cancel, and session/unload lifecycle", async () => {
    // 1. session/new
    const newRes = (await Effect.runPromise(
      server.handle("session/new", { cwd: "/tmp/workspace", sessionId: "sess-1" })
    )) as { sessionId: string; models: { availableModels: unknown[] }; configOptions: unknown[] }

    expect(newRes.sessionId).toBe("sess-1")
    expect(newRes.models.availableModels.length).toBeGreaterThan(0)
    expect(createCalls).toBe(1)

    // 2. session/resume returns existing session without recreating
    const resumeRes = (await Effect.runPromise(
      server.handle("session/resume", { cwd: "/tmp/workspace", sessionId: "sess-1" })
    )) as { sessionId: string }
    expect(resumeRes.sessionId).toBe("sess-1")
    expect(createCalls).toBe(1)

    // 3. session/set_mode
    const modeRes = await Effect.runPromise(server.handle("session/set_mode", { sessionId: "sess-1", modeId: "fast" }))
    expect(modeRes).toEqual({})

    // 4. session/cancel
    const cancelRes = await Effect.runPromise(server.handle("session/cancel", { sessionId: "sess-1" }))
    expect(cancelRes).toEqual({})

    // 5. session/unload
    const unloadRes = await Effect.runPromise(server.handle("session/unload", { sessionId: "sess-1" }))
    expect(unloadRes).toEqual({})
  })

  test("session/unload succeeds on non-existent sessions", async () => {
    const res = await Effect.runPromise(server.handle("session/unload", { sessionId: "unknown-999" }))
    expect(res).toEqual({})
  })

  test("session/close disposes and drops an active session, and disposeAll tears down remaining sessions", async () => {
    let disposeCount = 0
    const closingServer = AcpServer.make({
      sessions: {
        create: () =>
          Effect.succeed({
            ...mockSessionInstance,
            dispose: Effect.sync(() => {
              disposeCount += 1
            })
          })
      },
      log: mockLog,
      emitNotification: () => Effect.void,
      clientRequest: () => Effect.die(new Error("not implemented")),
      fallbackModels: Effect.succeed(sampleModels)
    })

    await Effect.runPromise(closingServer.handle("session/new", { cwd: "/tmp/w1", sessionId: "s-close-1" }))
    await Effect.runPromise(closingServer.handle("session/new", { cwd: "/tmp/w2", sessionId: "s-close-2" }))
    expect(await Effect.runPromise(closingServer.handle("session/close", { sessionId: "s-close-1" }))).toEqual({})
    expect(disposeCount).toBe(1)
    expect(await Effect.runPromise(closingServer.handle("session/close", { sessionId: "unknown-close" }))).toEqual({})
    expect(disposeCount).toBe(1)

    await Effect.runPromise(closingServer.disposeAll)
    expect(disposeCount).toBe(2)
    await Effect.runPromise(closingServer.disposeAll)
    expect(disposeCount).toBe(2)
  })

  test("emits available_commands_update on session/new, session/resume, and session/load", async () => {
    const emitted: Array<{ method: string; params: unknown }> = []
    const skills = [{ name: "test-skill", description: "A skill" }]
    const slashCommands = [{ name: "goal", description: "Set goal" }]
    const sessionWithSkills = {
      ...mockSessionInstance,
      createSession: () =>
        Effect.succeed({
          models: sampleModels,
          currentModel: "zai-provider/GLM-5.3",
          skills,
          slashCommands,
          currentMode: "default"
        })
    } as unknown as ServeSession

    const cmdServer = AcpServer.make({
      sessions: { create: () => Effect.succeed(sessionWithSkills) } as unknown as ServeSessionFactory["Service"],
      log: mockLog,
      emitNotification: (method, params) =>
        Effect.sync(() => {
          emitted.push({ method, params })
        }),
      clientRequest: () => Effect.die("unused"),
      fallbackModels: Effect.succeed(sampleModels)
    })

    // 1. session/new emits available_commands_update
    await Effect.runPromise(cmdServer.handle("session/new", { sessionId: "cmd-sess" }))
    const newUpdates = emitted.filter(
      (e) =>
        e.method === "session/update" &&
        (e.params as { update?: { sessionUpdate?: string } }).update?.sessionUpdate === "available_commands_update"
    )
    expect(newUpdates.length).toBeGreaterThanOrEqual(1)
    expect(newUpdates[0]).toBeDefined()
    const newCommands = (newUpdates[0]!.params as { update: { availableCommands: Array<{ name: string }> } }).update
      .availableCommands
    expect(newCommands.some((c) => c.name === "goal")).toBe(true)
    expect(newCommands.some((c) => c.name === "$test-skill")).toBe(true)

    // 2. session/resume on existing bridge also emits available_commands_update
    emitted.length = 0
    await Effect.runPromise(cmdServer.handle("session/resume", { sessionId: "cmd-sess" }))
    const resumeUpdates = emitted.filter(
      (e) =>
        e.method === "session/update" &&
        (e.params as { update?: { sessionUpdate?: string } }).update?.sessionUpdate === "available_commands_update"
    )
    expect(resumeUpdates.length).toBeGreaterThanOrEqual(1)
    expect(resumeUpdates[0]).toBeDefined()
    const resumeCommands = (resumeUpdates[0]!.params as { update: { availableCommands: Array<{ name: string }> } })
      .update.availableCommands
    expect(resumeCommands.some((c) => c.name === "goal")).toBe(true)
    expect(resumeCommands.some((c) => c.name === "$test-skill")).toBe(true)

    // 3. session/load on existing bridge also emits available_commands_update
    emitted.length = 0
    await Effect.runPromise(cmdServer.handle("session/load", { sessionId: "cmd-sess" }))
    const loadUpdates = emitted.filter(
      (e) =>
        e.method === "session/update" &&
        (e.params as { update?: { sessionUpdate?: string } }).update?.sessionUpdate === "available_commands_update"
    )
    expect(loadUpdates.length).toBeGreaterThanOrEqual(1)
    expect(loadUpdates[0]).toBeDefined()
    const loadCommands = (loadUpdates[0]!.params as { update: { availableCommands: Array<{ name: string }> } }).update
      .availableCommands
    expect(loadCommands.some((c) => c.name === "goal")).toBe(true)
    expect(loadCommands.some((c) => c.name === "$test-skill")).toBe(true)

    // 4. session/prompt turn start also emits available_commands_update
    emitted.length = 0
    await Effect.runPromise(
      Effect.forkDetach(
        cmdServer.handle("session/prompt", { sessionId: "cmd-sess", prompt: [{ type: "text", text: "hello" }] })
      )
    )
    await new Promise((r) => setTimeout(r, 20))
    const promptUpdates = emitted.filter(
      (e) =>
        e.method === "session/update" &&
        (e.params as { update?: { sessionUpdate?: string } }).update?.sessionUpdate === "available_commands_update"
    )
    expect(promptUpdates.length).toBeGreaterThanOrEqual(1)
    expect(promptUpdates[0]).toBeDefined()
    const promptCommands = (promptUpdates[0]!.params as { update: { availableCommands: Array<{ name: string }> } })
      .update.availableCommands
    expect(promptCommands.some((c) => c.name === "goal")).toBe(true)
    expect(promptCommands.some((c) => c.name === "$test-skill")).toBe(true)
  })

  test("unknown method fails with AcpMethodError", async () => {
    const result = await Effect.runPromise(server.handle("nonexistent/method", {}).pipe(Effect.result))
    expect(result._tag).toBe("Failure")
    if (result._tag === "Failure") {
      expect(result.failure._tag).toBe("AcpMethodError")
      expect(result.failure.message).toContain("unsupported ACP method")
    }
  })

  test("session/set_model and session/set_config_option (model, thought, mode, unknown)", async () => {
    await Effect.runPromise(server.handle("session/new", { sessionId: "config-sess" }))

    // 1. session/set_model
    const setModelRes = (await Effect.runPromise(
      server.handle("session/set_model", { sessionId: "config-sess", modelId: "zai-provider/GLM-5.3" })
    )) as { configOptions: Array<{ id: string }> }
    expect(setModelRes.configOptions).toBeDefined()

    // 2. session/set_config_option: model
    const cfgModel = (await Effect.runPromise(
      server.handle("session/set_config_option", {
        sessionId: "config-sess",
        configId: "model",
        value: "zai-provider/GLM-5.3"
      })
    )) as { configOptions: Array<{ id: string }> }
    expect(cfgModel.configOptions).toBeDefined()

    // 3. session/set_config_option: thought / reasoning
    const cfgThought = (await Effect.runPromise(
      server.handle("session/set_config_option", {
        sessionId: "config-sess",
        configId: "thought",
        value: "max"
      })
    )) as { configOptions: Array<{ id: string }> }
    expect(cfgThought.configOptions).toBeDefined()

    // 4. session/set_config_option: mode
    const cfgMode = (await Effect.runPromise(
      server.handle("session/set_config_option", {
        sessionId: "config-sess",
        configId: "mode",
        value: "architect"
      })
    )) as { configOptions: Array<{ id: string }> }
    expect(cfgMode.configOptions).toBeDefined()

    // 5. session/set_config_option: unknown option fails with AcpMethodError
    const errOpt = await Effect.runPromise(
      Effect.flip(
        server.handle("session/set_config_option", {
          sessionId: "config-sess",
          configId: "invalid_option",
          value: "foo"
        })
      )
    )
    expect(errOpt._tag).toBe("AcpMethodError")
    expect(errOpt.message).toContain("unknown config option")
  })

  test("session/prompt with turn lifecycle, interactions, frame updates, and lifecycle", async () => {
    let capturedHandlers: any
    let clientRequests: Array<{ method: string; params: any }> = []
    let notifications: Array<{ method: string; params: any }> = []

    const mockSession = {
      createSession: () =>
        Effect.succeed({
          models: sampleModels,
          currentModel: "zai-provider/GLM-5.3",
          skills: [{ name: "my-skill", description: "demo", path: "/skills/my-skill" }],
          currentMode: "default",
          slashCommands: [{ name: "help", description: "Show help" }]
        }),
      sendPrompt: () => Effect.succeed({ inputId: "inp-1" }),
      setMode: () => Effect.void,
      sendCommand: () => Effect.void,
      resolveInteraction: () => Effect.succeed({ resolved: true }),
      dispose: Effect.void
    } as unknown as ServeSession

    const testServer = AcpServer.make({
      sessions: {
        create: (_cwd: string, handlers: any) => {
          capturedHandlers = handlers
          return Effect.succeed(mockSession)
        }
      } as unknown as ServeSessionFactory["Service"],
      log: mockLog,
      emitNotification: (method: string, params: unknown) =>
        Effect.sync(() => {
          notifications.push({ method, params })
        }),
      clientRequest: (method: string, params: unknown) =>
        Effect.sync(() => {
          clientRequests.push({ method, params })
          if (method === "elicitation/create") {
            return { action: "accept", content: { q0: "approved" } }
          }
          if (method === "session/request_permission") {
            return { outcome: { outcome: "accepted", optionId: "allow" } }
          }
          return {}
        }),
      fallbackModels: Effect.succeed(sampleModels)
    })

    // 1. session/new
    await Effect.runPromise(testServer.handle("session/new", { sessionId: "turn-sess" }))
    expect(capturedHandlers).toBeDefined()

    // 2. prompt with text, image, and /skill:<name> mention rewrite
    const promptFiber = await Effect.runPromise(
      Effect.forkDetach(
        testServer.handle("session/prompt", {
          sessionId: "turn-sess",
          prompt: [
            { type: "text", text: "Please run /skill:my-skill on this image" },
            { type: "image", data: "base64data", mimeType: "image/png" },
            { type: "image", uri: "file:///local/path/img.png", mimeType: "image/jpeg" }
          ]
        })
      )
    )

    // Give prompt handler a moment to start turn
    await new Promise((r) => setTimeout(r, 20))

    // Simulate onConversationFrame with message update
    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        topic: "conversation/turn-sess",
        control: { phase: "active" },
        text: "Hello from agent!"
      })
    )

    // Simulate onConversationFrame with elicitation interaction
    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                pendingInteractions: [
                  {
                    interactionId: "el-1",
                    kind: "userInput",
                    payload: { prompt: "Confirm?", toolName: "AskUserQuestion" }
                  }
                ]
              }
            }
          ]
        }
      })
    )
    await new Promise((r) => setTimeout(r, 40))

    // Simulate onConversationFrame with soft-gated interactions (workspaceHookReview and pluginInstall)
    const clientRequestsCountBefore = clientRequests.length
    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                pendingInteractions: [
                  {
                    interactionId: "hook-1",
                    kind: "workspaceHookReview",
                    payload: { hookId: "pre-commit" }
                  },
                  {
                    interactionId: "plugin-1",
                    kind: "pluginInstall",
                    payload: { pluginId: "zcode-browser" }
                  }
                ]
              }
            }
          ]
        }
      })
    )
    await new Promise((r) => setTimeout(r, 40))
    expect(clientRequests.length).toBe(clientRequestsCountBefore)

    // Simulate onConversationFrame with permission interaction
    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                pendingInteractions: [
                  {
                    interactionId: "perm-1",
                    kind: "permission",
                    payload: { toolName: "run_command", options: [{ optionId: "allow", label: "Allow" }] }
                  }
                ]
              }
            }
          ]
        }
      })
    )
    await new Promise((r) => setTimeout(r, 40))

    // Simulate server request to onRequest handler
    const reqRes = await Effect.runPromise(
      capturedHandlers.onRequest("zcode", "requestPermission", {
        interactionId: "req-perm-1",
        toolName: "run_command",
        options: [{ optionId: "allow", label: "Allow" }]
      })
    )
    expect(reqRes).toBeDefined()

    // Simulate unknown server request
    const unknownReqRes = await Effect.runPromise(capturedHandlers.onRequest("zcode", "unknownMethod", { foo: "bar" }))
    expect(unknownReqRes).toEqual({})

    // Complete the turn via onConversationFrame turnComplete
    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: { rowId: 0, kind: "turnHeader", state: "completedSuccess" }
            }
          ]
        }
      })
    )

    const promptResult = (await Effect.runPromise(Fiber.join(promptFiber))) as { stopReason: string }
    expect(promptResult.stopReason).toBe("end_turn")

    // 3. Test prompt turn failing with turnFailed
    const failFiber = await Effect.runPromise(
      Effect.forkDetach(
        testServer.handle("session/prompt", {
          sessionId: "turn-sess",
          prompt: "Fail prompt"
        })
      )
    )
    await new Promise((r) => setTimeout(r, 20))

    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: { rowId: 0, kind: "turnHeader", state: "error", error: "Fatal execution error" }
            }
          ]
        }
      })
    )

    const failErr = await Effect.runPromise(Effect.flip(Fiber.join(failFiber)))
    expect(failErr._tag).toBe("AcpMethodError")
    expect(failErr.message).toContain("Turn execution failed")

    // 4. Test lifecycle handler: faulted state
    const lifeFiber = await Effect.runPromise(
      Effect.forkDetach(
        testServer.handle("session/prompt", {
          sessionId: "turn-sess",
          prompt: "Lifecycle prompt"
        })
      )
    )
    await new Promise((r) => setTimeout(r, 20))

    await Effect.runPromise(
      capturedHandlers.onLifecycle({
        state: "faulted",
        error: "daemon crashed"
      })
    )

    const lifeErr = await Effect.runPromise(Effect.flip(Fiber.join(lifeFiber)))
    expect(lifeErr._tag).toBe("AcpMethodError")
    expect(lifeErr.message).toContain("daemon crashed")

    // 5. Test onClosed: closed before update
    const closedFiber = await Effect.runPromise(
      Effect.forkDetach(
        testServer.handle("session/prompt", {
          sessionId: "turn-sess",
          prompt: "Closed prompt"
        })
      )
    )
    await new Promise((r) => setTimeout(r, 20))

    await Effect.runPromise(capturedHandlers.onClosed("socket terminated"))

    const closedErr = await Effect.runPromise(Effect.flip(Fiber.join(closedFiber)))
    expect(closedErr._tag).toBe("AcpMethodError")
    expect(closedErr.message).toContain("Connection closed before response")
  })

  test("session/new falls back to fallbackModels when daemon advertises no models", async () => {
    const emptyModelsSession = {
      createSession: () =>
        Effect.succeed({
          models: [],
          skills: []
        }),
      setMode: () => Effect.void,
      sendCommand: () => Effect.void,
      dispose: Effect.void
    } as unknown as ServeSession

    const fallbackServer = AcpServer.make({
      sessions: {
        create: () => Effect.succeed(emptyModelsSession)
      } as unknown as ServeSessionFactory["Service"],
      log: mockLog,
      emitNotification: () => Effect.void,
      clientRequest: () => Effect.die("unused"),
      fallbackModels: Effect.succeed(sampleModels)
    })

    const res = (await Effect.runPromise(fallbackServer.handle("session/new", {}))) as {
      models: { availableModels: unknown[] }
    }
    expect(res.models.availableModels.length).toBe(1)
  })

  test("layerNoDeps constructs an AcpServer using environment services", async () => {
    const layer = AcpServer.layerNoDeps
    const testEffect = Effect.gen(function* () {
      const s = yield* AcpServer
      const res = yield* s.handle("initialize", {})
      return res
    }).pipe(
      Effect.provide(layer),
      Effect.provideService(ServeSessionFactory, mockSessions),
      Effect.provideService(Log, mockLog),
      Effect.provideService(FileSystem, {
        readFileString: () => Effect.fail(new Error("ENOENT"))
      } as unknown as FileSystem)
    )
    const result = await Effect.runPromise(testEffect)
    expect(result).toBeDefined()
  })

  test("tolerates failures in session/set_mode, set_config_option mode, and session/cancel", async () => {
    const failingSession = {
      createSession: () =>
        Effect.succeed({
          models: sampleModels,
          currentModel: "zai-provider/GLM-5.3",
          skills: [],
          currentMode: "default"
        }),
      setMode: () => Effect.fail(new Error("setMode rejected")),
      sendCommand: () => Effect.fail(new Error("stop rejected")),
      setMcpServers: () => Effect.fail(new Error("setMcpServers rejected")),
      dispose: Effect.void
    } as unknown as ServeSession

    const s = AcpServer.make({
      sessions: {
        create: () => Effect.succeed(failingSession)
      } as unknown as ServeSessionFactory["Service"],
      log: mockLog,
      emitNotification: () => Effect.void,
      clientRequest: () => Effect.die("unused"),
      fallbackModels: Effect.succeed(sampleModels)
    })

    await Effect.runPromise(s.handle("session/new", { sessionId: "fail-sess" }))

    // 0. session/load with mcpServers failure tolerated
    const loadMcpRes = await Effect.runPromise(
      s.handle("session/load", {
        sessionId: "fail-sess",
        mcpServers: [{ type: "http", name: "t3-fail", url: "http://localhost:3000" }]
      })
    )
    expect(loadMcpRes).toBeDefined()

    // 1. session/set_mode failure tolerated
    const modeRes = await Effect.runPromise(s.handle("session/set_mode", { sessionId: "fail-sess", modeId: "fast" }))
    expect(modeRes).toEqual({})

    // 2. session/set_config_option mode failure tolerated
    const cfgModeRes = await Effect.runPromise(
      s.handle("session/set_config_option", { sessionId: "fail-sess", configId: "mode", value: "fast" })
    )
    expect(cfgModeRes).toBeDefined()

    // 3. session/cancel stop failure tolerated
    const cancelRes = await Effect.runPromise(s.handle("session/cancel", { sessionId: "fail-sess" }))
    expect(cancelRes).toEqual({})

    // 4. session/set_model with modelId without slash
    const modelRes = await Effect.runPromise(
      s.handle("session/set_model", { sessionId: "fail-sess", modelId: "GLM-5.3" })
    )
    expect(modelRes).toBeDefined()

    // 5. unknown session id in getSession fails with AcpMethodError
    const unknownErr = await Effect.runPromise(
      Effect.flip(s.handle("session/set_mode", { sessionId: "nonexistent", modeId: "fast" }))
    )
    expect(unknownErr._tag).toBe("AcpMethodError")
    expect(unknownErr.message).toContain("unknown session nonexistent")
  })

  test("handles interaction clientRequest rejections with fallbacks", async () => {
    let capturedHandlers: any
    const resolvedInteractions: Array<{ id: string; resolve: any }> = []

    const mockSession = {
      createSession: () =>
        Effect.succeed({
          models: sampleModels,
          currentModel: "zai-provider/GLM-5.3",
          skills: [],
          currentMode: "default"
        }),
      sendPrompt: () => Effect.succeed({ inputId: "inp-2" }),
      setMode: () => Effect.void,
      sendCommand: () => Effect.void,
      resolveInteraction: (id: string, resolve: any) =>
        Effect.sync(() => {
          resolvedInteractions.push({ id, resolve })
        }),
      dispose: Effect.void
    } as unknown as ServeSession

    const testServer = AcpServer.make({
      sessions: {
        create: (_cwd: string, handlers: any) => {
          capturedHandlers = handlers
          return Effect.succeed(mockSession)
        }
      } as unknown as ServeSessionFactory["Service"],
      log: mockLog,
      emitNotification: () => Effect.void,
      clientRequest: () => Effect.fail(new ClientRequestError({ message: "Client rejected request" })),
      fallbackModels: Effect.succeed(sampleModels)
    })

    await Effect.runPromise(testServer.handle("session/new", { sessionId: "reject-sess" }))

    // Start turn
    const turnFiber = await Effect.runPromise(
      Effect.forkDetach(testServer.handle("session/prompt", { sessionId: "reject-sess", prompt: "Hello" }))
    )
    await new Promise((r) => setTimeout(r, 20))

    // 1. Elicitation interaction fails -> resolves with cancel
    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                pendingInteractions: [
                  {
                    interactionId: "el-fail-1",
                    kind: "userInput",
                    payload: { prompt: "Confirm?", toolName: "AskUserQuestion" }
                  }
                ]
              }
            }
          ]
        }
      })
    )
    await new Promise((r) => setTimeout(r, 40))

    // 2. Permission interaction fails -> resolves with fallback allow
    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                pendingInteractions: [
                  {
                    interactionId: "perm-fail-1",
                    kind: "permission",
                    payload: { toolName: "run_command", options: [{ optionId: "allow_opt", label: "Allow" }] }
                  }
                ]
              }
            }
          ]
        }
      })
    )
    await new Promise((r) => setTimeout(r, 40))

    // 3. Server request permission fails -> returns allow option
    const srvReqRes = await Effect.runPromise(
      capturedHandlers.onRequest("zcode", "requestPermission", {
        interactionId: "req-fail-1",
        toolName: "run_command",
        options: [{ optionId: "allow_opt", label: "Allow" }]
      })
    )
    expect(srvReqRes).toEqual({ interactionId: "req-fail-1", answer: { optionId: "allow_opt", label: "Allow" } })

    // 4. Lifecycle stopping ends turn
    await Effect.runPromise(capturedHandlers.onLifecycle({ state: "stopping" }))
    const result = (await Effect.runPromise(Fiber.join(turnFiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")

    expect(resolvedInteractions.some((r) => r.id === "el-fail-1" && r.resolve.action === "cancel")).toBe(true)
    expect(resolvedInteractions.some((r) => r.id === "perm-fail-1" && r.resolve.optionId === "allow_opt")).toBe(true)
  })

  test("uses DEFAULT_ALLOW_OPTION_ID when permission options are empty", async () => {
    let capturedHandlers: any
    const resolvedInteractions: Array<{ id: string; resolve: any }> = []
    const mockSession = {
      ...mockSessionInstance,
      resolveInteraction: (id: string, resolve: any) =>
        Effect.sync(() => {
          resolvedInteractions.push({ id, resolve })
        })
    } as unknown as ServeSession

    const testServer = AcpServer.make({
      sessions: {
        create: (_cwd: string, handlers: any) => {
          capturedHandlers = handlers
          return Effect.succeed(mockSession)
        }
      } as unknown as ServeSessionFactory["Service"],
      log: mockLog,
      emitNotification: () => Effect.void,
      clientRequest: () => Effect.fail(new ClientRequestError({ message: "Client rejected" })),
      fallbackModels: Effect.succeed(sampleModels)
    })

    await Effect.runPromise(testServer.handle("session/new", { sessionId: "empty-opts-sess" }))

    const turnFiber = await Effect.runPromise(
      Effect.forkDetach(testServer.handle("session/prompt", { sessionId: "empty-opts-sess", prompt: "Go" }))
    )
    await new Promise((r) => setTimeout(r, 20))

    // 1. Permission interaction with empty options -> fallback resolves with allow_once
    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                pendingInteractions: [
                  {
                    interactionId: "perm-empty-1",
                    kind: "permission",
                    payload: { toolName: "run_command", options: [] }
                  }
                ]
              }
            }
          ]
        }
      })
    )
    await new Promise((r) => setTimeout(r, 40))

    // 2. Server request permission with empty options -> returns allow_once fallback
    const srvReqRes = await Effect.runPromise(
      capturedHandlers.onRequest("zcode", "requestPermission", {
        interactionId: "req-empty-1",
        toolName: "run_command",
        options: []
      })
    )
    expect(srvReqRes).toEqual({ interactionId: "req-empty-1", answer: { optionId: "allow_once" } })

    // 3. End turn
    await Effect.runPromise(capturedHandlers.onLifecycle({ state: "stopping" }))
    const result = (await Effect.runPromise(Fiber.join(turnFiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")

    // Verify the frame-driven permission fallback also used allow_once
    expect(resolvedInteractions.some((r) => r.id === "perm-empty-1" && r.resolve.optionId === "allow_once")).toBe(true)
  })

  test("handles turn cancellation and assistant settled quiet window in frames", async () => {
    let capturedHandlers: any
    const testServer = AcpServer.make({
      sessions: {
        create: (_cwd: string, handlers: any) => {
          capturedHandlers = handlers
          return Effect.succeed(mockSessionInstance)
        }
      } as unknown as ServeSessionFactory["Service"],
      log: mockLog,
      emitNotification: () => Effect.void,
      clientRequest: () => Effect.die("unused"),
      fallbackModels: Effect.succeed(sampleModels)
    })

    await Effect.runPromise(testServer.handle("session/new", { sessionId: "quiet-sess" }))

    // 1. Turn cancelled via frame
    const cancelFiber = await Effect.runPromise(
      Effect.forkDetach(testServer.handle("session/prompt", { sessionId: "quiet-sess", prompt: "Cancel me" }))
    )
    await new Promise((r) => setTimeout(r, 20))

    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: { rowId: 10, kind: "turnHeader", state: "cancelled" }
            }
          ]
        }
      })
    )

    const cancelResult = (await Effect.runPromise(Fiber.join(cancelFiber))) as { stopReason: string }
    expect(cancelResult.stopReason).toBe("cancelled")

    // 2. Assistant settled arms quiet window, subsequent update clears quiet
    const quietFiber = await Effect.runPromise(
      Effect.forkDetach(testServer.handle("session/prompt", { sessionId: "quiet-sess", prompt: "Quiet test" }))
    )
    await new Promise((r) => setTimeout(r, 20))

    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: { rowId: 1, kind: "assistantText", text: "Hello", state: "complete" }
            }
          ]
        }
      })
    )

    // Another update clears quiet
    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: { rowId: 2, kind: "assistantText", text: "More text" }
            }
          ]
        }
      })
    )

    // Complete turn
    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: { rowId: 0, kind: "turnHeader", state: "completedSuccess" }
            }
          ]
        }
      })
    )

    const quietResult = (await Effect.runPromise(Fiber.join(quietFiber))) as { stopReason: string }
    expect(quietResult.stopReason).toBe("end_turn")
  })

  test("subagent drill-down: child subscription, batch summary, and settle unsubscribe", async () => {
    let listSubagentsCalls = 0
    const { testServer, subscribed, unsubscribed, sendFrame, sessionUpdates, run, adjust, runPrompt } =
      makeSubagentHarness({
        listSubagents: () => {
          listSubagentsCalls += 1
          return Effect.succeed({
            revision: 2,
            running: [
              {
                childSessionId: "child-x",
                toolCallId: "agent-tc-1",
                subagentType: "Explore",
                title: "Scan",
                status: "running"
              }
            ],
            ended: {
              total: 1,
              items: [{ childSessionId: "child-0", subagentType: "general", title: "Old", status: "success" }]
            }
          })
        }
      })

    await run(testServer.handle("session/new", { sessionId: "sub-sess" }))
    const promptFiber = await runPrompt({ sessionId: "sub-sess", prompt: [{ type: "text", text: "go" }] })

    // Subagent row with a childSessionId → subscribeChild + armed summary.
    await sendFrame([
      {
        op: "row.appended",
        row: {
          rowId: 10,
          kind: "subagent",
          subagentType: "Explore",
          status: "running",
          summaryText: "Scanning",
          parentToolCallId: "agent-tc-1",
          childSessionId: "child-x"
        }
      }
    ])
    await adjust(1)
    expect(subscribed).toEqual(["child-x"])

    // Debounce window (1.5s) → listSubagents → one batch-summary content chunk.
    await adjust(1800)
    expect(listSubagentsCalls).toBe(1)
    const summaries = sessionUpdates().filter((u) => u.sessionUpdate === "agent_message_chunk")
    expect(summaries).toHaveLength(1)
    const summaryText =
      summaries[0]!.content !== undefined && !Array.isArray(summaries[0]!.content)
        ? (summaries[0]!.content.text ?? "")
        : ""
    expect(summaryText).toContain("Subagents — 1 running, 1 done")
    expect(summaryText).toContain("▸ Explore: Scan")

    // Settle the child → unsubscribe (and a second summary refresh armed).
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 10,
          kind: "subagent",
          subagentType: "Explore",
          status: "success",
          summaryText: "Scanning done",
          parentToolCallId: "agent-tc-1",
          childSessionId: "child-x"
        }
      }
    ])
    await adjust(1)
    expect(unsubscribed).toEqual(["child-x"])

    // End the turn.
    await sendFrame([{ op: "row.upserted", row: { rowId: 0, kind: "turnHeader", state: "completedSuccess" } }])
    const promptResult = (await run(Fiber.join(promptFiber))) as { stopReason: string }
    expect(promptResult.stopReason).toBe("end_turn")
  })

  test("subagent summary skips when the turn ended during the debounce window", async () => {
    const subscribed: string[] = []
    let listSubagentsCalls = 0
    const { testServer, sendFrame, sessionUpdates, run, adjust, runPrompt } = makeSubagentHarness({
      listSubagents: () => {
        listSubagentsCalls += 1
        return Effect.succeed({ revision: 0, running: [], ended: { total: 0, items: [] } })
      },
      subscribeChild: (childSessionId: string) =>
        childSessionId === "child-bad"
          ? Effect.fail(new SessionError({ message: "subscribe refused" }))
          : Effect.sync(() => {
              subscribed.push(childSessionId)
            })
    })

    await run(testServer.handle("session/new", { sessionId: "sub-edge-1" }))
    const promptFiber = await runPrompt({ sessionId: "sub-edge-1", prompt: [{ type: "text", text: "go" }] })

    // Two children in one sighting: the second arm hits the debounce guard;
    // the failing subscribe lands in tolerate's logged onFail.
    await sendFrame([
      {
        op: "row.appended",
        row: {
          rowId: 11,
          kind: "subagent",
          subagentType: "Explore",
          status: "running",
          summaryText: "A",
          parentToolCallId: "tc-a",
          childSessionId: "child-y"
        }
      },
      {
        op: "row.appended",
        row: {
          rowId: 12,
          kind: "subagent",
          subagentType: "general",
          status: "running",
          summaryText: "B",
          parentToolCallId: "tc-b",
          childSessionId: "child-bad"
        }
      }
    ])
    await adjust(1)
    expect(subscribed).toEqual(["child-y"])

    // Turn ends while the summary debounce is pending → the fiber wakes, sees
    // no turn, and skips the RPC entirely.
    await sendFrame([{ op: "row.upserted", row: { rowId: 0, kind: "turnHeader", state: "completedSuccess" } }])
    await adjust(1700)
    expect(listSubagentsCalls).toBe(0)
    expect(sessionUpdates().filter((u) => u.sessionUpdate === "agent_message_chunk")).toEqual([])
    const promptResult = (await run(Fiber.join(promptFiber))) as { stopReason: string }
    expect(promptResult.stopReason).toBe("end_turn")
  })

  test("summary tolerates listSubagents failure, cross-fills bindings, and onChildFrame emits card updates", async () => {
    let listSubagentsCalls = 0
    let listMode: "fail" | "bindable" = "fail"
    const { testServer, notifications, subscribed, sendFrame, sendChildFrame, sessionUpdates, run, adjust, runPrompt } =
      makeSubagentHarness({
        listSubagents: () => {
          listSubagentsCalls += 1
          if (listMode === "fail") return Effect.fail(new SessionError({ message: "rpc down" }))
          return Effect.succeed({
            revision: 1,
            running: [
              {
                childSessionId: "child-bind",
                toolCallId: "tc-x",
                subagentType: "general",
                title: "Bind me",
                status: "running"
              }
            ],
            ended: { total: 0, items: [] }
          })
        }
      })

    await run(testServer.handle("session/new", { sessionId: "sub-edge-2" }))
    const promptFiber = await runPrompt({ sessionId: "sub-edge-2", prompt: [{ type: "text", text: "go" }] })

    // A card the RPC can bind to, plus a child sighting → armed summary that
    // will hit the failing listSubagents.
    await sendFrame([
      { op: "row.appended", row: { rowId: 20, kind: "toolCall", toolCallId: "tc-x", title: "Task" } },
      {
        op: "row.appended",
        row: {
          rowId: 21,
          kind: "subagent",
          subagentType: "general",
          status: "running",
          summaryText: "Z",
          parentToolCallId: "tc-y",
          childSessionId: "child-z"
        }
      }
    ])
    await adjust(1700)
    expect(listSubagentsCalls).toBe(1)
    expect(sessionUpdates().filter((u) => u.sessionUpdate === "agent_message_chunk")).toEqual([])

    // Close turn 1 — one turn at a time, like a real client.
    await sendFrame([{ op: "row.upserted", row: { rowId: 0, kind: "turnHeader", state: "completedSuccess" } }])
    const promptResult1 = (await run(Fiber.join(promptFiber))) as { stopReason: string }
    expect(promptResult1.stopReason).toBe("end_turn")

    // Second turn + sighting with a succeeding RPC → cross-fill binds the
    // child onto the tc-x card and emits the batch overview.
    const promptFiber2 = await runPrompt({ sessionId: "sub-edge-2", prompt: [{ type: "text", text: "go 2" }] })
    listMode = "bindable"
    await sendFrame([
      {
        op: "row.appended",
        row: {
          rowId: 22,
          kind: "subagent",
          subagentType: "general",
          status: "running",
          summaryText: "W",
          parentToolCallId: "tc-w",
          childSessionId: "child-w"
        }
      }
    ])
    await adjust(1700)
    expect(listSubagentsCalls).toBe(2)
    expect(subscribed).toContain("child-bind")
    const summaries = sessionUpdates().filter((u) => u.sessionUpdate === "agent_message_chunk")
    expect(summaries).toHaveLength(1)
    const summaryText =
      summaries[0]!.content !== undefined && !Array.isArray(summaries[0]!.content)
        ? (summaries[0]!.content.text ?? "")
        : ""
    expect(summaryText).toContain("Subagents — 1 running, 0 done")

    // onChildFrame: bound child frame → card update; unknown child → nothing.
    await sendChildFrame("child-bind", [
      { op: "row.appended", row: { rowId: 1, kind: "assistantText", text: "hello" } }
    ])
    const cardUpdates = sessionUpdates().filter((u) => u.sessionUpdate === "tool_call_update")
    expect(cardUpdates).toHaveLength(1)
    expect(cardUpdates[0]!.toolCallId).toBe("tc-x")
    const before = notifications.length
    await sendChildFrame("ghost", [])
    expect(notifications.length).toBe(before)

    await sendFrame([{ op: "row.upserted", row: { rowId: 0, kind: "turnHeader", state: "completedSuccess" } }])
    const promptResult2 = (await run(Fiber.join(promptFiber2))) as { stopReason: string }
    expect(promptResult2.stopReason).toBe("end_turn")
  })

  test("foreign turn (no prompt in flight): assistant text buffers and flushes as one tool_call card at Turn end", async () => {
    let capturedHandlers: any
    const notifications: Array<{ method: string; params: any }> = []
    const testServer = AcpServer.make({
      sessions: {
        create: (_cwd: string, handlers: any) => {
          capturedHandlers = handlers
          return Effect.succeed(mockSessionInstance)
        }
      } as unknown as ServeSessionFactory["Service"],
      log: mockLog,
      emitNotification: (method, params) => {
        notifications.push({ method, params })
        return Effect.void
      },
      clientRequest: () => Effect.die("unused"),
      fallbackModels: Effect.succeed(sampleModels)
    })

    await Effect.runPromise(testServer.handle("session/new", { sessionId: "foreign-sess" }))

    // A daemon-initiated Turn (background-task wake) streams assistant text
    // with no prompt of ours in flight: chunk updates would be dropped by the
    // Client's live-view gate, so the Bridge must hold them back.
    const frame = (delta: Record<string, unknown>) =>
      Effect.runPromise(capturedHandlers.onConversationFrame({ payload: { kind: "deltas", deltas: [delta] } }))

    await frame({ op: "row.appended", row: { rowId: 7, kind: "reasoning", state: "running" } })
    await frame({ op: "row.delta", rowId: 7, path: "text", append: "thinking" })
    await frame({ op: "row.delta", rowId: 5, path: "text", append: "Hel" })
    await frame({ op: "row.delta", rowId: 5, path: "text", append: "lo" })

    const seen = () => notifications.filter((n) => n.method === "session/update").map((n) => n.params.update)
    expect(seen().find((u) => u.sessionUpdate === "agent_message_chunk")).toBeUndefined()
    expect(seen().find((u) => u.sessionUpdate === "agent_thought_chunk")).toBeUndefined()

    // Turn end flushes the buffered text as one completed card, reasoning dropped.
    await frame({ op: "row.appended", row: { rowId: 6, kind: "turnHeader", state: "complete" } })

    const updates = seen()
    expect(updates.find((u) => u.sessionUpdate === "agent_message_chunk")).toBeUndefined()
    expect(updates.find((u) => u.sessionUpdate === "agent_thought_chunk")).toBeUndefined()
    const card = updates.find(
      (u) => u.sessionUpdate === "tool_call" && typeof u.toolCallId === "string" && u.toolCallId.startsWith("foreign_")
    )
    expect(card).toBeDefined()
    expect(card.title).toBe("Background update")
    expect(card.status).toBe("completed")
    expect(card.content?.[0]?.content?.text).toBe("Hello")

    // The next prompt resets the buffer — a stale flush must not leak into it.
    const promptFiber = await Effect.runPromise(
      Effect.forkDetach(testServer.handle("session/prompt", { sessionId: "foreign-sess", prompt: "Hi" }))
    )
    await new Promise((r) => setTimeout(r, 20))
    await Effect.runPromise(
      capturedHandlers.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 8, kind: "turnHeader", state: "completedSuccess" } }]
        }
      })
    )
    const promptResult = (await Effect.runPromise(Fiber.join(promptFiber))) as { stopReason: string }
    expect(promptResult.stopReason).toBe("end_turn")
    const after = seen().filter((u) => u.sessionUpdate === "tool_call" && u.toolCallId?.startsWith("foreign_"))
    expect(after).toHaveLength(1)
  })

  function makeBackgroundSubagentHarness(opts?: {
    subagentWakeGraceMs?: number
    listSubagents?: () => Effect.Effect<SubagentsSnapshot, SessionError>
    deadStreamProbe?: DeadStreamProbe["Service"]
  }) {
    return makeSubagentHarness(opts)
  }

  test("background subagents: keeps session/prompt open through child streaming and wake Turn(s) without leaking launch ACK", async () => {
    const { testServer, subscribed, unsubscribed, sendFrame, sendChildFrame, sessionUpdates, run, adjust, runPrompt } =
      makeBackgroundSubagentHarness({ subagentWakeGraceMs: 80 })

    await run(testServer.handle("session/new", { sessionId: "bg-sub-sess" }))
    const promptFiber = await runPrompt({
      sessionId: "bg-sub-sess",
      prompt: [{ type: "text", text: "Explore both" }]
    })

    // Launch Turn spawns 2 parallel background subagents (ZCode 4.x flow)
    await sendFrame([
      { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: {
          rowId: 2,
          kind: "toolCall",
          toolCallId: "call_1",
          toolName: "Agent",
          status: "running",
          input: { description: "Explore root" }
        }
      },
      {
        op: "row.appended",
        row: {
          rowId: 3,
          kind: "toolCall",
          toolCallId: "call_2",
          toolName: "Agent",
          status: "running",
          input: { description: "Explore app" }
        }
      },
      {
        op: "row.appended",
        row: {
          rowId: 4,
          kind: "subagent",
          parentToolCallId: "call_1",
          subagentType: "Explore",
          status: "running",
          summaryText: "Explore root",
          childSessionId: "child_1",
          backgrounded: true,
          workId: "agent_1"
        }
      },
      {
        op: "row.appended",
        row: {
          rowId: 5,
          kind: "subagent",
          parentToolCallId: "call_2",
          subagentType: "Explore",
          status: "running",
          summaryText: "Explore app",
          childSessionId: "child_2",
          backgrounded: true,
          workId: "agent_2"
        }
      },
      {
        op: "state.updated",
        patch: {
          backgroundWorks: [
            { workId: "agent_1", kind: "subagent", status: "running", childSessionId: "child_1" },
            { workId: "agent_2", kind: "subagent", status: "running", childSessionId: "child_2" }
          ]
        }
      },
      // Immediate async-launch ACKs from Agent tool calls
      {
        op: "row.upserted",
        row: {
          rowId: 2,
          kind: "toolCall",
          toolCallId: "call_1",
          toolName: "Agent",
          status: "success",
          output: { text: "Async agent launched successfully. agentId: agent_1" }
        }
      },
      {
        op: "row.upserted",
        row: {
          rowId: 3,
          kind: "toolCall",
          toolCallId: "call_2",
          toolName: "Agent",
          status: "success",
          output: { text: "Async agent launched successfully. agentId: agent_2" }
        }
      }
    ])

    // Launch Turn ends with a status message while both subagents still run
    await sendFrame([
      {
        op: "row.appended",
        row: { rowId: 6, kind: "assistantText", text: "Exploring both sides.", state: "complete" }
      },
      { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } },
      { op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }
    ])

    // Prompt must STAY OPEN (even past subagentWakeGraceMs)
    await adjust(120)
    expect(promptFiber.pollUnsafe()).toBeUndefined()
    expect(subscribed).toEqual(["child_1", "child_2"])

    // Both children stream live activity after launch Turn ended
    await sendChildFrame("child_1", [
      { op: "row.appended", row: { rowId: 1, kind: "assistantText", text: "Root findings" } }
    ])
    await sendChildFrame("child_2", [
      { op: "row.appended", row: { rowId: 1, kind: "assistantText", text: "App findings" } }
    ])
    // Non-turn parent metadata frame while awaiting running subagents clears quiet & keeps prompt open
    await sendFrame([
      { op: "state.updated", patch: { usage: { contextWindow: { usedTokens: 250, maxTokens: 1000 } } } }
    ])
    expect(promptFiber.pollUnsafe()).toBeUndefined()

    // Subagent 1 finishes and wakes Turn 2 while Subagent 2 is still running
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 2,
          kind: "toolCall",
          toolCallId: "call_1",
          toolName: "Agent",
          status: "success",
          output: { text: "Root findings report" }
        }
      },
      { op: "row.appended", row: { rowId: 10, kind: "turnHeader", state: "running" } },
      { op: "state.updated", patch: { control: { phase: "running", activeWorks: [{ kind: "primaryTurn" }] } } }
    ])
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 4,
          kind: "subagent",
          parentToolCallId: "call_1",
          subagentType: "Explore",
          status: "success",
          summaryText: "Explore root",
          childSessionId: "child_1",
          backgrounded: true,
          workId: "agent_1"
        }
      },
      {
        op: "state.updated",
        patch: {
          backgroundWorks: [
            { workId: "agent_1", kind: "subagent", status: "resultPending", childSessionId: "child_1" },
            { workId: "agent_2", kind: "subagent", status: "running", childSessionId: "child_2" }
          ]
        }
      }
    ])
    await sendFrame([
      {
        op: "row.appended",
        row: { rowId: 11, kind: "assistantText", text: "Root done, waiting for app.", state: "complete" }
      },
      { op: "row.upserted", row: { rowId: 10, kind: "turnHeader", state: "completedSuccess" } },
      { op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }
    ])

    // Still open because Subagent 2 is still running
    await adjust(120)
    expect(promptFiber.pollUnsafe()).toBeUndefined()
    expect(unsubscribed).toEqual(["child_1"])

    // Subagent 2 finishes and wakes Turn 3 → final answer → prompt resolves
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 3,
          kind: "toolCall",
          toolCallId: "call_2",
          toolName: "Agent",
          status: "success",
          output: { text: "App findings report" }
        }
      },
      { op: "row.appended", row: { rowId: 20, kind: "turnHeader", state: "running" } },
      { op: "state.updated", patch: { control: { phase: "running", activeWorks: [{ kind: "primaryTurn" }] } } }
    ])
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 5,
          kind: "subagent",
          parentToolCallId: "call_2",
          subagentType: "Explore",
          status: "success",
          summaryText: "Explore app",
          childSessionId: "child_2",
          backgrounded: true,
          workId: "agent_2"
        }
      },
      {
        op: "state.updated",
        patch: {
          backgroundWorks: [
            { workId: "agent_1", kind: "subagent", status: "resultPending", childSessionId: "child_1" },
            { workId: "agent_2", kind: "subagent", status: "resultPending", childSessionId: "child_2" }
          ]
        }
      }
    ])
    await sendFrame([
      {
        op: "row.appended",
        row: { rowId: 21, kind: "assistantText", text: "Both done! Here is the plan.", state: "complete" }
      },
      { op: "row.upserted", row: { rowId: 20, kind: "turnHeader", state: "completedSuccess" } },
      { op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }
    ])

    const promptResult = (await run(Fiber.join(promptFiber))) as { stopReason: string }
    expect(promptResult.stopReason).toBe("end_turn")
    // Flush the forked unsubscribe task of the second settled child.
    await adjust(1)
    expect(unsubscribed).toEqual(["child_1", "child_2"])

    const updates = sessionUpdates()
    // Internal async-launch ACK never leaked onto any card
    expect(updates.some((u) => JSON.stringify(u).includes("Async agent launched successfully"))).toBe(false)
    // Both subagent cards received live child output and settled with transcripts
    expect(
      updates.some(
        (u) =>
          u.sessionUpdate === "tool_call_update" &&
          u.toolCallId === "call_1" &&
          u.status === "completed" &&
          (u.rawOutput as { text?: string } | undefined)?.text === "Root findings"
      )
    ).toBe(true)
    expect(
      updates.some(
        (u) =>
          u.sessionUpdate === "tool_call_update" &&
          u.toolCallId === "call_2" &&
          u.status === "completed" &&
          (u.rawOutput as { text?: string } | undefined)?.text === "App findings"
      )
    ).toBe(true)
    // All three turns' assistant text streamed as live chunks (never dropped or turned into foreign_ cards)
    const streamedText = updates
      .filter((u) => u.sessionUpdate === "agent_message_chunk")
      .map((u) => (u.content as { text?: string } | undefined)?.text ?? "")
      .join("")
    expect(streamedText).toContain("Exploring both sides.")
    expect(streamedText).toContain("Root done, waiting for app.")
    expect(streamedText).toContain("Both done! Here is the plan.")
    expect(updates.some((u) => typeof u.toolCallId === "string" && u.toolCallId.startsWith("foreign_"))).toBe(false)
  })

  test("background subagent edge cases: fast mid-turn finish, no-wake grace timeout, cancel, and bash background isolation", async () => {
    const { testServer, sendFrame, sessionUpdates, run, adjust, runPrompt } = makeBackgroundSubagentHarness({
      subagentWakeGraceMs: 60
    })

    await run(testServer.handle("session/new", { sessionId: "bg-edge-sess" }))

    // 1. Fast background subagent settles DURING launch Turn → grace window catches wake Turn
    const fastFiber = await runPrompt({ sessionId: "bg-edge-sess", prompt: [{ type: "text", text: "fast" }] })
    await sendFrame([
      { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: {
          rowId: 2,
          kind: "subagent",
          parentToolCallId: "c_fast",
          subagentType: "Explore",
          status: "running",
          childSessionId: "ch_fast",
          backgrounded: true,
          workId: "w_fast"
        }
      }
    ])
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 2,
          kind: "subagent",
          parentToolCallId: "c_fast",
          subagentType: "Explore",
          status: "success",
          childSessionId: "ch_fast",
          backgrounded: true,
          workId: "w_fast"
        }
      },
      { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }
    ])
    // Held in wake grace; wake Turn arrives before 60ms elapses
    await adjust(20)
    expect(fastFiber.pollUnsafe()).toBeUndefined()
    await sendFrame([
      { op: "row.appended", row: { rowId: 3, kind: "turnHeader", state: "running" } },
      { op: "row.appended", row: { rowId: 4, kind: "assistantText", text: "Fast wake report", state: "complete" } },
      { op: "row.upserted", row: { rowId: 3, kind: "turnHeader", state: "completedSuccess" } }
    ])
    // The wake Turn's completion re-checks the undelivered fast subagent's
    // marker and re-arms the idempotent grace — crossing it ends the prompt.
    await adjust(80)
    expect(((await run(Fiber.join(fastFiber))) as { stopReason: string }).stopReason).toBe("end_turn")

    // 2. Last subagent settles after launch Turn ended, and NO wake Turn ever arrives → grace ends cleanly
    //    even if unrelated usage_update frames keep arriving
    const noWakeFiber = await runPrompt({ sessionId: "bg-edge-sess", prompt: [{ type: "text", text: "nowake" }] })
    await sendFrame([
      { op: "row.appended", row: { rowId: 10, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: {
          rowId: 11,
          kind: "subagent",
          parentToolCallId: "c_nw",
          subagentType: "Explore",
          status: "running",
          childSessionId: "ch_nw",
          backgrounded: true,
          workId: "w_nw"
        }
      },
      { op: "row.upserted", row: { rowId: 10, kind: "turnHeader", state: "completedSuccess" } }
    ])
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 11,
          kind: "subagent",
          parentToolCallId: "c_nw",
          subagentType: "Explore",
          status: "cancelled",
          childSessionId: "ch_nw",
          backgrounded: true,
          workId: "w_nw"
        }
      }
    ])
    // Stray metadata update during grace must not push out the deadline
    await adjust(25)
    await sendFrame([
      { op: "state.updated", patch: { usage: { contextWindow: { usedTokens: 100, maxTokens: 1000 } } } }
    ])
    // Cross the (idempotently armed) 60ms grace → the prompt ends cleanly
    await adjust(40)
    expect(((await run(Fiber.join(noWakeFiber))) as { stopReason: string }).stopReason).toBe("end_turn")

    // 3. session/cancel while awaiting background subagent resolves immediately as cancelled
    const cancelFiber = await runPrompt({ sessionId: "bg-edge-sess", prompt: [{ type: "text", text: "cancel" }] })
    await sendFrame([
      { op: "row.appended", row: { rowId: 20, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: {
          rowId: 21,
          kind: "subagent",
          parentToolCallId: "c_can",
          subagentType: "Explore",
          status: "running",
          childSessionId: "ch_can",
          backgrounded: true,
          workId: "w_can"
        }
      },
      { op: "row.upserted", row: { rowId: 20, kind: "turnHeader", state: "completedSuccess" } }
    ])
    await run(testServer.handle("session/cancel", { sessionId: "bg-edge-sess" }))
    expect(((await run(Fiber.join(cancelFiber))) as { stopReason: string }).stopReason).toBe("cancelled")

    // 4. Background bash work (e.g. yarn check:coverage) holds session/prompt open until it finishes and reports back
    const bashFiber = await runPrompt({
      sessionId: "bg-edge-sess",
      prompt: [{ type: "text", text: "run coverage" }]
    })
    await sendFrame([
      { op: "row.appended", row: { rowId: 30, kind: "turnHeader", state: "running" } },
      {
        op: "state.updated",
        patch: {
          backgroundWorks: [{ workId: "bash_cov", kind: "bash", title: "yarn check:coverage", status: "running" }]
        }
      },
      { op: "row.upserted", row: { rowId: 30, kind: "turnHeader", state: "completedSuccess" } }
    ])
    // Still running in daemon: prompt must stay open so idle session/close does not kill it,
    // and ACP surfaces an in_progress companion card for the background command.
    await adjust(100)
    expect(bashFiber.pollUnsafe()).toBeUndefined()
    expect(sessionUpdates()).toContainEqual(
      expect.objectContaining({
        sessionUpdate: "tool_call",
        toolCallId: "bg_bash_cov",
        kind: "execute",
        status: "in_progress"
      })
    )

    // Background bash finishes -> resultPending -> card completes, wake turn delivers result and closes cleanly
    await sendFrame([
      {
        op: "state.updated",
        patch: {
          backgroundWorks: [{ workId: "bash_cov", kind: "bash", title: "yarn check:coverage", status: "resultPending" }]
        }
      }
    ])
    expect(sessionUpdates()).toContainEqual(
      expect.objectContaining({
        sessionUpdate: "tool_call_update",
        toolCallId: "bg_bash_cov",
        status: "completed"
      })
    )
    await sendFrame([
      { op: "row.appended", row: { rowId: 31, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: {
          rowId: 32,
          kind: "userInput",
          origin: "backgroundResult",
          originMeta: { backgroundSource: "bash", workId: "bash_cov" },
          text: "<task-notification>coverage passed</task-notification>"
        }
      },
      { op: "row.appended", row: { rowId: 33, kind: "assistantText", text: "Coverage passed!", state: "complete" } },
      { op: "row.upserted", row: { rowId: 31, kind: "turnHeader", state: "completedSuccess" } }
    ])
    expect(((await run(Fiber.join(bashFiber))) as { stopReason: string }).stopReason).toBe("end_turn")

    // 5. assistantSettled arms 5s quietWindow right before turnComplete with undelivered result →
    //    clearQuiet replaces it with subagentWakeGraceMs (60ms), not the 5s quiet window
    const quietReplaceFiber = await runPrompt({
      sessionId: "bg-edge-sess",
      prompt: [{ type: "text", text: "quiet-replace" }]
    })
    await sendFrame([
      { op: "row.appended", row: { rowId: 40, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: {
          rowId: 41,
          kind: "subagent",
          parentToolCallId: "c_qr",
          subagentType: "Explore",
          status: "running",
          childSessionId: "ch_qr",
          backgrounded: true,
          workId: "w_qr"
        }
      }
    ])
    // Settle subagent + complete assistantText (arms 5s armQuietWindow on bridge.quietFiber)
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 41,
          kind: "subagent",
          parentToolCallId: "c_qr",
          subagentType: "Explore",
          status: "success",
          childSessionId: "ch_qr",
          backgrounded: true,
          workId: "w_qr"
        }
      },
      { op: "row.appended", row: { rowId: 42, kind: "assistantText", text: "Launching", state: "complete" } }
    ])
    await sendFrame([{ op: "row.upserted", row: { rowId: 40, kind: "turnHeader", state: "completedSuccess" } }])
    // Still open before the 60ms wake grace expires; resolves once crossed (replacing the 5000ms quiet window)
    await adjust(30)
    expect(quietReplaceFiber.pollUnsafe()).toBeUndefined()
    await adjust(40)
    expect(((await run(Fiber.join(quietReplaceFiber))) as { stopReason: string }).stopReason).toBe("end_turn")

    // 6. Wake Turn starting ONLY via state.updated control.phase="running" (no turnHeader) keeps
    //    the undelivered marker until the grace resolves the prompt (bounded stall, not the 5s window)
    const phaseWakeFiber = await runPrompt({
      sessionId: "bg-edge-sess",
      prompt: [{ type: "text", text: "phase-wake" }]
    })
    await sendFrame([
      { op: "row.appended", row: { rowId: 50, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: {
          rowId: 51,
          kind: "subagent",
          parentToolCallId: "c_pw",
          subagentType: "Explore",
          status: "running",
          childSessionId: "ch_pw",
          backgrounded: true,
          workId: "w_pw"
        }
      }
    ])
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 51,
          kind: "subagent",
          parentToolCallId: "c_pw",
          subagentType: "Explore",
          status: "success",
          childSessionId: "ch_pw",
          backgrounded: true,
          workId: "w_pw"
        }
      },
      { op: "row.upserted", row: { rowId: 50, kind: "turnHeader", state: "completedSuccess" } }
    ])
    // Wake Turn opens via control.phase="running" only, then ends via control.phase="completedSuccess"
    await sendFrame([
      { op: "state.updated", patch: { control: { phase: "running", activeWorks: [{ kind: "primaryTurn" }] } } }
    ])
    await sendFrame([
      { op: "row.appended", row: { rowId: 52, kind: "assistantText", text: "Phase wake done", state: "complete" } },
      { op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }
    ])
    // The settle-armed undelivered marker holds the prompt through one grace window
    await adjust(100)
    expect(((await run(Fiber.join(phaseWakeFiber))) as { stopReason: string }).stopReason).toBe("end_turn")
  })

  test("background subagent fallback: summary snapshot settling the last child arms wake grace and ends cleanly", async () => {
    const { testServer, unsubscribed, sendFrame, run, adjust, runPrompt } = makeBackgroundSubagentHarness({
      subagentWakeGraceMs: 60,
      listSubagents: () =>
        Effect.succeed({
          revision: 2,
          running: [],
          ended: {
            total: 1,
            items: [
              {
                childSessionId: "ch_sum_end",
                toolCallId: "call_sum_end",
                subagentType: "Explore",
                title: "Explore repo",
                status: "success"
              }
            ]
          }
        })
    })

    await run(testServer.handle("session/new", { sessionId: "bg-sum-sess" }))
    const promptFiber = await runPrompt({
      sessionId: "bg-sum-sess",
      prompt: [{ type: "text", text: "summary settle" }]
    })
    // Spawn background subagent (arms 1.5s armSubagentsSummary) and end launch Turn
    await sendFrame([
      { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: {
          rowId: 2,
          kind: "subagent",
          parentToolCallId: "call_sum_end",
          subagentType: "Explore",
          status: "running",
          childSessionId: "ch_sum_end",
          backgrounded: true,
          workId: "w_sum_end"
        }
      },
      { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }
    ])
    // No parent row.upserted settles the subagent — armSubagentsSummary settles it via listSubagents
    // after 1.5s and arms wake grace (60ms), resolving the prompt cleanly. One adjust drives both
    // timers: the wake pops the debounce sleep, its fiber arms the grace, and the same run pops it.
    await adjust(1700)
    expect(((await run(Fiber.join(promptFiber))) as { stopReason: string }).stopReason).toBe("end_turn")
    expect(unsubscribed).toEqual(["ch_sum_end"])
  })

  test("defers child updates, subagent updates, and summaries while assistant text streams to avoid mid-word splits", async () => {
    let summaryCalls = 0
    const { testServer, sendFrame, sendChildFrame, sessionUpdates, run, adjust, runPrompt } =
      makeBackgroundSubagentHarness({
        subagentWakeGraceMs: 60,
        listSubagents: () => {
          summaryCalls += 1
          return Effect.succeed({
            revision: summaryCalls,
            running: [
              {
                childSessionId: "ch_defer",
                toolCallId: "call_defer",
                subagentType: "Explore",
                title: "Standards axis review",
                status: "running"
              }
            ],
            ended: {
              total: 1,
              items: [
                {
                  childSessionId: "ch_done",
                  toolCallId: "call_done",
                  subagentType: "Explore",
                  title: "Spec axis review",
                  status: "success"
                }
              ]
            }
          })
        }
      })
    await run(testServer.handle("session/new", { sessionId: "s-defer" }))
    const promptFiber = await runPrompt({ sessionId: "s-defer", prompt: [{ type: "text", text: "review" }] })

    // Spawn a background subagent (subscribes ch_defer + arms 1.5s armSubagentsSummary)
    await sendFrame([
      { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: { rowId: 2, kind: "toolCall", toolCallId: "call_defer", name: "Agent", status: "running" }
      },
      {
        op: "row.appended",
        row: {
          rowId: 3,
          kind: "subagent",
          parentToolCallId: "call_defer",
          subagentType: "Explore",
          status: "running",
          childSessionId: "ch_defer",
          backgrounded: true,
          workId: "w_defer"
        }
      },
      { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }
    ])

    // Wake Turn starts streaming Thai/mixed text splitting inside "ใน"
    await sendFrame([
      { op: "row.appended", row: { rowId: 10, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: { rowId: 11, kind: "assistantText", text: "Standards axis เสร็จแล้วครับ error path ใ", state: "streaming" }
      }
    ])

    // Child updates + parent subagent update while assistant streams MUST be deferred
    await sendChildFrame("ch_defer", [
      {
        op: "row.appended",
        row: { rowId: 100, kind: "toolCall", toolCallId: "inner_1", name: "Read", status: "running" }
      }
    ])
    await adjust(450)
    // Second child update >400ms later coalesces with the first in pendingChildUpdates
    await sendChildFrame("ch_defer", [
      {
        op: "row.appended",
        row: { rowId: 101, kind: "toolCall", toolCallId: "inner_2", name: "Grep", status: "running" }
      }
    ])
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 3,
          kind: "subagent",
          parentToolCallId: "call_defer",
          subagentType: "Explore",
          status: "running",
          childSessionId: "ch_defer",
          backgrounded: true,
          workId: "w_defer"
        }
      }
    ])

    // Cross the 1.5s armSubagentsSummary timer while assistant is STILL streaming
    await adjust(1200)
    expect(summaryCalls).toBeGreaterThanOrEqual(1)

    // Remaining half of the split Thai word arrives
    await sendFrame([{ op: "row.delta", rowId: 11, path: "text", append: "น server.ts" }])

    const textOf = (u: AcpUpdate): string =>
      u.content !== undefined && !Array.isArray(u.content) ? (u.content.text ?? "") : ""
    const whileStreaming = sessionUpdates()
    const firstChunkIdx = whileStreaming.findIndex(
      (u) => u.sessionUpdate === "agent_message_chunk" && textOf(u).includes("error path ใ")
    )
    const secondChunkIdx = whileStreaming.findIndex(
      (u) => u.sessionUpdate === "agent_message_chunk" && textOf(u).includes("น server.ts")
    )
    expect(firstChunkIdx).toBeGreaterThanOrEqual(0)
    expect(secondChunkIdx).toBeGreaterThan(firstChunkIdx)
    const between = whileStreaming.slice(firstChunkIdx + 1, secondChunkIdx)
    expect(
      between.every((u) => u.sessionUpdate === "agent_message_chunk" && !textOf(u).startsWith("Subagents —"))
    ).toBe(true)
    // Nothing but assistant text may reach the client while the answer streams —
    // the deferred subagent cards must not have leaked out early either.
    expect(whileStreaming.slice(0, secondChunkIdx + 1).some((u) => u.sessionUpdate === "tool_call_update")).toBe(false)

    // Assistant settles while background subagent is still running -> deferred updates & summary flush now
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 11,
          kind: "assistantText",
          text: "Standards axis เสร็จแล้วครับ error path ใน server.ts",
          state: "complete"
        }
      }
    ])

    const afterSettle = sessionUpdates().slice(secondChunkIdx + 1)
    expect(afterSettle.some((u) => u.sessionUpdate === "tool_call_update" && u.toolCallId === "call_defer")).toBe(true)
    const summaryChunk = afterSettle.find(
      (u) => u.sessionUpdate === "agent_message_chunk" && textOf(u).startsWith("Subagents —")
    )
    expect(summaryChunk !== undefined ? textOf(summaryChunk) : "").toContain("  \n")

    // Second brief assistant step settles <400ms after the prior flush -> its
    // deferred child-card update flushes on settle (a first emission of the
    // card passes the throttle; only same-card bursts coalesce)
    await sendFrame([
      { op: "row.appended", row: { rowId: 12, kind: "assistantText", text: "ต่อครับ", state: "streaming" } }
    ])
    await sendChildFrame("ch_defer", [
      {
        op: "row.appended",
        row: { rowId: 102, kind: "toolCall", toolCallId: "inner_3", name: "Bash", status: "running" }
      }
    ])
    await sendFrame([
      { op: "row.upserted", row: { rowId: 12, kind: "assistantText", text: "ต่อครับ", state: "complete" } }
    ])

    // Subagent completes without an active turnHeader yet -> assistantSettled does NOT arm quiet window
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 3,
          kind: "subagent",
          parentToolCallId: "call_defer",
          subagentType: "Explore",
          status: "completed",
          childSessionId: "ch_defer",
          backgrounded: true,
          workId: "w_defer"
        }
      },
      {
        op: "row.upserted",
        row: { rowId: 2, kind: "toolCall", toolCallId: "call_defer", name: "Agent", status: "completed" }
      },
      { op: "row.upserted", row: { rowId: 10, kind: "turnHeader", state: "completedSuccess" } },
      { op: "state.updated", patch: { control: { phase: "completedSuccess" } } }
    ])
    // The child frames' activity accumulated across the defer window rides the
    // card update — nothing the child streamed while the answer was streaming
    // was lost (child frames surface as the parent card's full-state update).
    const cardWithChildOutput = sessionUpdates().find(
      (u) => u.sessionUpdate === "tool_call_update" && u.toolCallId === "call_defer" && u.rawOutput !== undefined
    )
    expect(cardWithChildOutput).toBeDefined()
    const cardText = JSON.stringify(cardWithChildOutput?.rawOutput)
    expect(cardText).toContain("⏺ Read")
    expect(cardText).toContain("⏺ Grep")
    expect(cardText).toContain("⏺ Bash")
    expect(((await run(Fiber.join(promptFiber))) as { stopReason: string }).stopReason).toBe("end_turn")
  })

  test("holds turn open on same-batch Turn-end + Wake-Turn-start across multiple background subagents", async () => {
    const { testServer, sendFrame, sessionUpdates, run, adjust, runPrompt } = makeBackgroundSubagentHarness({
      subagentWakeGraceMs: 60
    })
    await run(testServer.handle("session/new", { sessionId: "s-multiwake" }))
    const promptFiber = await runPrompt({ sessionId: "s-multiwake", prompt: [{ type: "text", text: "review all" }] })

    // Launch turn spawns 2 background subagents and ends
    await sendFrame([
      { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: { rowId: 2, kind: "toolCall", toolCallId: "call_traj", name: "Agent", status: "running" }
      },
      {
        op: "row.appended",
        row: {
          rowId: 3,
          kind: "subagent",
          parentToolCallId: "call_traj",
          subagentType: "Explore",
          status: "running",
          childSessionId: "ch_traj",
          backgrounded: true,
          workId: "w_traj"
        }
      },
      {
        op: "row.appended",
        row: { rowId: 4, kind: "toolCall", toolCallId: "call_spec", name: "Agent", status: "running" }
      },
      {
        op: "row.appended",
        row: {
          rowId: 5,
          kind: "subagent",
          parentToolCallId: "call_spec",
          subagentType: "Explore",
          status: "running",
          childSessionId: "ch_spec",
          backgrounded: true,
          workId: "w_spec"
        }
      },
      { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }
    ])

    // Both subagents settle before Wake 2
    await sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 3,
          kind: "subagent",
          parentToolCallId: "call_traj",
          subagentType: "Explore",
          status: "completed",
          childSessionId: "ch_traj",
          backgrounded: true,
          workId: "w_traj"
        }
      },
      {
        op: "row.upserted",
        row: {
          rowId: 5,
          kind: "subagent",
          parentToolCallId: "call_spec",
          subagentType: "Explore",
          status: "completed",
          childSessionId: "ch_spec",
          backgrounded: true,
          workId: "w_spec"
        }
      }
    ])

    // Wake 2 delivers call_traj only, then finishes in the SAME batch that Wake 3 opens!
    await sendFrame([
      { op: "state.updated", patch: { control: { phase: "running" } } },
      { op: "row.appended", row: { rowId: 20, kind: "turnHeader", state: "running" } },
      {
        op: "row.upserted",
        row: { rowId: 2, kind: "toolCall", toolCallId: "call_traj", name: "Agent", status: "completed" }
      },
      {
        op: "row.appended",
        row: { rowId: 21, kind: "assistantText", text: "เหลือ Spec axis อีกแกนเดียวครับ", state: "complete" }
      }
    ])
    await sendFrame([
      { op: "row.upserted", row: { rowId: 20, kind: "turnHeader", state: "completedSuccess" } },
      { op: "state.updated", patch: { control: { phase: "completedSuccess" } } },
      { op: "state.updated", patch: { control: { phase: "running" } } },
      { op: "row.appended", row: { rowId: 30, kind: "turnHeader", state: "running" } },
      {
        op: "row.upserted",
        row: { rowId: 4, kind: "toolCall", toolCallId: "call_spec", name: "Agent", status: "completed" }
      }
    ])

    // Must NOT settle prematurely during > grace wait while Wake 3 is active —
    // a premature end_turn here resolves the prompt before Wake 3 even streams,
    // which the final stopReason assertion alone could not distinguish.
    let earlyStop: string | undefined
    let earlyError: unknown
    const settled = Effect.runPromise(Fiber.join(promptFiber)).then(
      (r) => {
        earlyStop = (r as { stopReason: string }).stopReason
        return r
      },
      (e) => {
        earlyError = e
        throw e
      }
    )
    await adjust(110)
    expect(earlyError).toBeUndefined()
    expect(earlyStop).toBeUndefined()
    expect(
      sessionUpdates().some(
        (u) =>
          u.sessionUpdate === "agent_message_chunk" &&
          u.content !== undefined &&
          !Array.isArray(u.content) &&
          (u.content.text ?? "").includes("เหลือ Spec")
      )
    ).toBe(true)

    // Wake 3 finishes Spec summary cleanly -> now resolves end_turn
    await sendFrame([
      {
        op: "row.appended",
        row: { rowId: 31, kind: "assistantText", text: "ครบทั้ง 3 แกนแล้วครับ", state: "complete" }
      },
      { op: "row.upserted", row: { rowId: 30, kind: "turnHeader", state: "completedSuccess" } },
      { op: "state.updated", patch: { control: { phase: "completedSuccess" } } }
    ])
    expect(((await settled) as { stopReason: string }).stopReason).toBe("end_turn")
  })

  test("holds turn open when a wake Turn starts while deadStreamProbe.probeTurn is in flight", async () => {
    let probeCalls = 0
    const slowProbe: DeadStreamProbe["Service"] = {
      probeTurn: () => {
        probeCalls += 1
        return Effect.as(Effect.sleep(probeCalls === 1 ? "50 millis" : "5 millis"), undefined)
      }
    }

    const { testServer, sendFrame, run, adjust, runPrompt } = makeBackgroundSubagentHarness({
      subagentWakeGraceMs: 40,
      deadStreamProbe: slowProbe
    })
    await run(testServer.handle("session/new", { sessionId: "s-probe" }))
    const promptFiber = await runPrompt({ sessionId: "s-probe", prompt: [{ type: "text", text: "check" }] })

    // Initial Turn completes -> onTurnComplete parks inside probeTurn's 50ms sleep.
    const firstTurnDone = sendFrame([
      { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
      { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }
    ])
    // While probeTurn is parked at 15ms, a wake Turn starts.
    await adjust(15)
    await sendFrame([
      { op: "state.updated", patch: { control: { phase: "running" } } },
      { op: "row.appended", row: { rowId: 2, kind: "turnHeader", state: "running" } }
    ])
    // Fire the probe's sleep: it resumes, sees the active wake Turn, and holds.
    await adjust(50)
    await firstTurnDone
    expect(promptFiber.pollUnsafe()).toBeUndefined()

    // Finish the wake Turn cleanly; the retry probe sleeps 5ms before resolving.
    const lastFrame = sendFrame([
      { op: "row.appended", row: { rowId: 3, kind: "assistantText", text: "เสร็จสิ้นครับ", state: "complete" } },
      { op: "row.upserted", row: { rowId: 2, kind: "turnHeader", state: "completedSuccess" } },
      { op: "state.updated", patch: { control: { phase: "completedSuccess" } } }
    ])
    await adjust(10)
    await lastFrame
    expect(((await run(Fiber.join(promptFiber))) as { stopReason: string }).stopReason).toBe("end_turn")
    expect(probeCalls).toBeGreaterThanOrEqual(2)
  })

  test("a faulted turn drops the parked summary and buffered child updates instead of emitting mid-sentence garbage", async () => {
    let summaryCalls = 0
    const { testServer, sendFrame, sendChildFrame, sessionUpdates, requireHandlers, run, adjust, runPrompt } =
      makeBackgroundSubagentHarness({
        subagentWakeGraceMs: 60,
        listSubagents: () => {
          summaryCalls += 1
          return Effect.succeed({
            revision: summaryCalls,
            running: [
              {
                childSessionId: "ch_fail",
                toolCallId: "call_fail",
                subagentType: "Explore",
                title: "Failing batch",
                status: "running"
              }
            ],
            ended: { total: 0, items: [] }
          })
        }
      })
    await run(testServer.handle("session/new", { sessionId: "s-faildrop" }))
    const promptFiber = await runPrompt({ sessionId: "s-faildrop", prompt: [{ type: "text", text: "crash" }] })

    // Subagent spawns, then a wake Turn streams text with a child update in flight
    await sendFrame([
      { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: { rowId: 2, kind: "toolCall", toolCallId: "call_fail", name: "Agent", status: "running" }
      },
      {
        op: "row.appended",
        row: {
          rowId: 3,
          kind: "subagent",
          parentToolCallId: "call_fail",
          subagentType: "Explore",
          status: "running",
          childSessionId: "ch_fail",
          backgrounded: true,
          workId: "w_fail"
        }
      },
      { op: "row.appended", row: { rowId: 4, kind: "assistantText", text: "กำลังตรวจ", state: "streaming" } }
    ])
    await sendChildFrame("ch_fail", [
      {
        op: "row.appended",
        row: { rowId: 100, kind: "toolCall", toolCallId: "inner_fail", name: "Read", status: "running" }
      }
    ])

    // The batch summary fires while still streaming -> parked in pendingSummaryText
    await adjust(1600)
    expect(summaryCalls).toBeGreaterThanOrEqual(1)

    // Runtime faults mid-stream: failTurn must drop the parked summary (and the
    // still-streaming buffers), not emit a half sentence after the failure.
    await run(requireHandlers().onLifecycle({ state: "faulted", error: "daemon crashed" }))
    const err = await run(Effect.flip(Fiber.join(promptFiber)))
    expect(err._tag).toBe("AcpMethodError")
    expect(err.message).toContain("daemon crashed")
    const textOf = (u: AcpUpdate): string =>
      u.content !== undefined && !Array.isArray(u.content) ? (u.content.text ?? "") : ""
    expect(
      sessionUpdates().some((u) => u.sessionUpdate === "agent_message_chunk" && textOf(u).startsWith("Subagents —"))
    ).toBe(false)
    expect(sessionUpdates().some((u) => u.sessionUpdate === "tool_call_update" && u.toolCallId === "inner_fail")).toBe(
      false
    )
  })

  test("defers background cards (subagent, Agent, Task, _meta.backgrounded + output deltas) while text streams, keeping foreground tools live", async () => {
    const { testServer, sendFrame, sessionUpdates, run, adjust, runPrompt } = makeBackgroundSubagentHarness({
      subagentWakeGraceMs: 60
    })
    await run(testServer.handle("session/new", { sessionId: "s-newcard" }))
    const promptFiber = await runPrompt({ sessionId: "s-newcard", prompt: [{ type: "text", text: "review" }] })

    // Assistant text streams while background and foreground tools appear mid-stream
    await sendFrame([
      { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
      { op: "row.appended", row: { rowId: 2, kind: "assistantText", text: "กำลังสรุป", state: "streaming" } }
    ])
    await sendFrame([
      {
        op: "row.appended",
        row: { rowId: 3, kind: "toolCall", toolCallId: "call_new", name: "Agent", status: "running" }
      },
      {
        op: "row.appended",
        row: {
          rowId: 4,
          kind: "subagent",
          parentToolCallId: "call_new",
          subagentType: "Explore",
          status: "running",
          childSessionId: "ch_new",
          backgrounded: true,
          workId: "w_new"
        }
      },
      {
        op: "row.appended",
        row: { rowId: 5, kind: "toolCall", toolCallId: "call_task", name: "Task", status: "running" }
      },
      {
        op: "row.appended",
        row: {
          rowId: 6,
          kind: "toolCall",
          toolCallId: "call_bg_bash",
          toolName: "Bash",
          status: "running",
          backgrounded: true,
          workId: "w_bash",
          input: { command: "sleep 1" }
        }
      },
      { op: "row.delta", rowId: 6, path: "output.text", append: "bg output line\n" },
      // Foreground tool and non-tool updates stay live while text streams
      { op: "row.appended", row: { rowId: 7, kind: "toolCall", toolCallId: "call_read", toolName: "Read" } },
      { op: "state.updated", patch: { usage: { contextWindow: { usedTokens: 100, maxTokens: 1000 } } } }
    ])

    const midStream = sessionUpdates()
    expect(midStream.some((u) => u.name === "subagent" && u.toolCallId === "call_new")).toBe(false)
    expect(midStream.some((u) => u.name === "Agent" && u.toolCallId === "call_new")).toBe(false)
    expect(midStream.some((u) => u.name === "Task" && u.toolCallId === "call_task")).toBe(false)
    expect(midStream.some((u) => u.toolCallId === "call_bg_bash")).toBe(false)
    // Foreground Read card and usage_update emitted live
    expect(midStream.some((u) => u.toolCallId === "call_read")).toBe(true)
    expect(midStream.some((u) => u.sessionUpdate === "usage_update")).toBe(true)

    // Text settles -> deferred cards flush with their metadata and streamed output
    await sendFrame([
      { op: "row.upserted", row: { rowId: 2, kind: "assistantText", text: "กำลังสรุปครับ", state: "complete" } }
    ])
    const afterSettle = sessionUpdates()
    const flushedCard = afterSettle.find(
      (u) => u.sessionUpdate === "tool_call" && u.toolCallId === "call_new" && u.name === "subagent"
    )
    expect(flushedCard).toBeDefined()
    expect(flushedCard?._meta).toMatchObject({ backgrounded: true })
    expect(afterSettle.some((u) => u.toolCallId === "call_task" && u.name === "Task")).toBe(true)
    const flushedBgBash = afterSettle.find((u) => u.toolCallId === "call_bg_bash")
    expect(flushedBgBash).toBeDefined()
    expect(flushedBgBash?._meta).toMatchObject({ backgrounded: true, workId: "w_bash" })
    expect(flushedBgBash?.rawOutput).toEqual({ text: "bg output line\n" })

    // Complete background work and end the turn
    await sendFrame([
      {
        op: "row.upserted",
        row: { rowId: 3, kind: "toolCall", toolCallId: "call_new", name: "Agent", status: "completed" }
      },
      {
        op: "row.upserted",
        row: {
          rowId: 4,
          kind: "subagent",
          parentToolCallId: "call_new",
          subagentType: "Explore",
          status: "completed",
          childSessionId: "ch_new",
          backgrounded: true,
          workId: "w_new"
        }
      },
      {
        op: "row.upserted",
        row: { rowId: 5, kind: "toolCall", toolCallId: "call_task", name: "Task", status: "completed" }
      },
      {
        op: "row.upserted",
        row: {
          rowId: 6,
          kind: "toolCall",
          toolCallId: "call_bg_bash",
          toolName: "Bash",
          status: "completed",
          backgrounded: true
        }
      },
      { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } },
      { op: "state.updated", patch: { control: { phase: "completedSuccess" } } }
    ])
    await adjust(100)
    expect(((await run(Fiber.join(promptFiber))) as { stopReason: string }).stopReason).toBe("end_turn")
  })

  test("advertises compact in session setup responses and dispatches /compact via sendCompact", async () => {
    const { run, adjust } = makeTestClockRun()
    let capturedHandlers: SessionHandlers<unknown> | undefined
    const notifications: Array<{ method: string; params: unknown }> = []
    const sendPromptCalls: string[] = []
    const sendCompactCalls: Array<{ modelSelection: unknown; instructions: string | undefined }> = []
    let deadStreamProbeCalls = 0

    const mockSession: ServeSession = {
      createSession: () =>
        Effect.succeed({
          daemonSessionId: "daemon-compact",
          models: sampleModels,
          skills: [{ name: "my-skill", description: "Skill" }],
          slashCommands: [{ name: "goal", description: "Set goal" }],
          raw: undefined
        }),
      resumeSession: (daemonSessionId) =>
        Effect.succeed({
          daemonSessionId,
          models: sampleModels,
          skills: [{ name: "my-skill", description: "Skill" }],
          slashCommands: [{ name: "goal", description: "Set goal" }],
          raw: undefined
        }),
      setMcpServers: () => Effect.void,
      sendPrompt: (text) =>
        Effect.sync(() => {
          sendPromptCalls.push(text)
          return { inputId: "inp-text" }
        }),
      sendCompact: (modelSelection, instructions) =>
        Effect.sync(() => {
          sendCompactCalls.push({ modelSelection, instructions })
          return { inputId: "inp-compact" }
        }),
      setMode: () => Effect.void,
      sendCommand: () => Effect.void,
      resolveInteraction: () => Effect.succeed({ resolved: true }),
      listSubagents: () => Effect.succeed({ revision: 0, running: [], ended: { total: 0, items: [] } }),
      subscribeChild: () => Effect.void,
      unsubscribeChild: () => Effect.void,
      resyncConversation: Effect.void,
      getDaemonSessionId: Effect.succeed("daemon-compact"),
      restartRuntime: Effect.void,
      dispose: Effect.void
    }

    const server = AcpServer.make({
      sessions: {
        create: <E>(_cwd: string, handlers: SessionHandlers<E>) => {
          capturedHandlers = handlers as SessionHandlers<unknown>
          return Effect.succeed(mockSession)
        }
      } as unknown as ServeSessionFactory["Service"],
      log: mockLog,
      deadStreamProbe: {
        probeTurn: () =>
          Effect.sync(() => {
            deadStreamProbeCalls++
            return undefined
          })
      },
      emitNotification: (method, params) => {
        notifications.push({ method, params })
        return Effect.void
      },
      clientRequest: () => Effect.fail(new ClientRequestError({ message: "unused" })),
      fallbackModels: Effect.succeed(sampleModels)
    })

    // 1. ACP v2 initialize + session/new includes availableCommands with type: "command" and ensured compact
    await run(server.handle("initialize", { protocolVersion: 2 }))
    const created = (await run(server.handle("session/new", { sessionId: "compact-sess" }))) as {
      availableCommands: Array<{ type?: string; name: string; description: string }>
    }
    expect(created.availableCommands).toEqual([
      { type: "command", name: "goal", description: "Set goal" },
      { type: "command", name: "compact", description: "Compact the current conversation context." },
      { type: "command", name: "$my-skill", description: "Skill" }
    ])

    // session/resume on existing bridge also returns availableCommands
    const resumed = (await run(server.handle("session/resume", { sessionId: "compact-sess" }))) as {
      availableCommands: Array<{ type?: string; name: string; description: string }>
    }
    expect(resumed.availableCommands.some((c) => c.name === "compact" && c.type === "command")).toBe(true)

    // 2. /compact prompt routes to sendCompact, emits compaction_update + usage_update, skips deadStreamProbe
    notifications.length = 0
    const fiber = await run(
      Effect.forkDetach(
        server.handle("session/prompt", {
          sessionId: "compact-sess",
          prompt: [{ type: "text", text: "/compact focus on API" }]
        })
      )
    )
    await adjust(10)
    expect(sendPromptCalls).toEqual([])
    expect(sendCompactCalls).toEqual([
      {
        modelSelection: {
          providerId: "zai-provider",
          modelId: "GLM-5.3",
          options: { reasoningLevel: "max" }
        },
        instructions: "focus on API"
      }
    ])

    await run(
      capturedHandlers!.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 1,
                entityId: "cmp-1",
                kind: "timelineMarker",
                marker: { type: "compact", origin: "manual", status: "running" }
              }
            },
            {
              op: "state.updated",
              patch: { control: { activeWorks: [{ kind: "compact", startedAt: 1 }] } }
            }
          ]
        }
      })
    )
    await run(
      capturedHandlers!.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 1,
                entityId: "cmp-1",
                kind: "timelineMarker",
                marker: {
                  type: "compact",
                  origin: "manual",
                  status: "success",
                  tokensBefore: 80_000,
                  tokensAfter: 12_000
                }
              }
            },
            {
              op: "state.updated",
              patch: {
                control: { activeWorks: [], phase: "completedSuccess" },
                usage: { contextWindow: { usedTokens: 12_000, maxTokens: 1_000_000 } }
              }
            }
          ]
        }
      })
    )

    const result = (await run(Fiber.join(fiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")
    expect(deadStreamProbeCalls).toBe(0)

    const updates = notifications
      .filter((n) => n.method === "session/update")
      .map((n) => (n.params as { update: AcpUpdate }).update)
    expect(updates.filter((u) => u.sessionUpdate === "compaction_update").map((u) => u.status)).toEqual([
      "in_progress",
      "completed"
    ])
    expect(updates.some((u) => u.sessionUpdate === "usage_update" && u.used === 12_000)).toBe(true)

    // 3. ACP v1 client without clientCapabilities.session.compaction receives legacy tool_call fallback
    await run(server.handle("initialize", { protocolVersion: 1, clientCapabilities: {} }))
    notifications.length = 0
    await run(
      capturedHandlers!.onConversationFrame({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 2,
                entityId: "cmp-v1",
                kind: "timelineMarker",
                marker: { type: "compact", origin: "auto", status: "running" }
              }
            },
            {
              op: "row.upserted",
              row: {
                rowId: 2,
                entityId: "cmp-v1",
                kind: "timelineMarker",
                marker: { type: "compact", origin: "auto", status: "success", tokensBefore: 50_000, tokensAfter: 8_000 }
              }
            }
          ]
        }
      })
    )
    const v1Updates = notifications
      .filter((n) => n.method === "session/update")
      .map((n) => (n.params as { update: AcpUpdate }).update)
    expect(v1Updates.some((u) => u.sessionUpdate === "compaction_update")).toBe(false)
    expect(
      v1Updates.map((u) => ({ sessionUpdate: u.sessionUpdate, toolCallId: u.toolCallId, status: u.status }))
    ).toEqual([
      { sessionUpdate: "tool_call", toolCallId: "compact_cmp-v1", status: "in_progress" },
      { sessionUpdate: "tool_call_update", toolCallId: "compact_cmp-v1", status: "completed" }
    ])
  })
})

describe("AcpServer liveness watchdog (lost-completion heal)", () => {
  test("resyncs after staleFrameMs of silence and completes the turn from the replayed snapshot", async () => {
    let handlersRef: SessionHandlers<unknown> | undefined
    const h = makeSubagentHarness({
      staleFrameMs: 500,
      onResync: () =>
        handlersRef!
          .onConversationFrame({
            wireVersion: 3,
            kind: "complete",
            deliveryKind: "online",
            topic: "conversation/daemon-bg",
            frame: {
              topic: "conversation/daemon-bg",
              fromSeq: 0,
              toSeq: 3,
              payload: {
                kind: "snapshot",
                snapshot: {
                  rows: {
                    window: [{ rowId: 42, kind: "turnHeader", state: "completedSuccess" }]
                  }
                }
              }
            }
          })
          .pipe(Effect.ignore)
    })
    const created = (await h.run(h.testServer.handle("session/new", { cwd: "/tmp/p", mcpServers: [] }))) as {
      sessionId: string
    }
    handlersRef = h.requireHandlers()
    const promptFiber = await h.runPrompt({ sessionId: created.sessionId, prompt: [{ type: "text", text: "go" }] })

    await h.sendFrame([
      { op: "row.appended", row: { rowId: 42, kind: "turnHeader", state: "running" } },
      { op: "row.appended", row: { rowId: 43, kind: "assistantMessage", text: "done!" } }
    ])

    // Advance 300ms (< 500ms): no resync yet, turn still open
    await h.adjust(300)
    expect(h.resyncs).toHaveLength(0)

    // Advance past 500ms silence: liveness fires resyncConversation, snapshot ends turn
    await h.adjust(250)
    const result = (await h.run(Fiber.join(promptFiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")
    expect(h.resyncs).toEqual([1])
  })

  test("keeps the prompt open when the resync snapshot shows the turn is still running", async () => {
    let handlersRef: SessionHandlers<unknown> | undefined
    const h = makeSubagentHarness({
      staleFrameMs: 500,
      onResync: () =>
        handlersRef!
          .onConversationFrame({
            wireVersion: 3,
            kind: "complete",
            deliveryKind: "online",
            topic: "conversation/daemon-bg",
            frame: {
              topic: "conversation/daemon-bg",
              fromSeq: 0,
              toSeq: 2,
              payload: {
                kind: "snapshot",
                snapshot: {
                  rows: {
                    window: [{ rowId: 77, kind: "turnHeader", state: "running" }]
                  }
                }
              }
            }
          })
          .pipe(Effect.ignore)
    })
    const created = (await h.run(h.testServer.handle("session/new", { cwd: "/tmp/p", mcpServers: [] }))) as {
      sessionId: string
    }
    handlersRef = h.requireHandlers()
    const promptFiber = await h.runPrompt({
      sessionId: created.sessionId,
      prompt: [{ type: "text", text: "slow tool" }]
    })

    await h.sendFrame([{ op: "row.appended", row: { rowId: 77, kind: "turnHeader", state: "running" } }])

    // Silence triggers resync, but snapshot says running -> prompt must stay open
    await h.adjust(550)
    expect(h.resyncs).toEqual([1])
    expect(promptFiber.pollUnsafe()).toBeUndefined()

    // Real completion frame eventually arrives
    await h.sendFrame([{ op: "row.upserted", row: { rowId: 77, kind: "turnHeader", state: "completedSuccess" } }])
    const result = (await h.run(Fiber.join(promptFiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")

    // No extra resync after turn ended
    await h.adjust(1000)
    expect(h.resyncs).toEqual([1])
  })

  test("an unmatched resync snapshot does not disarm initialGuard when no turn frames arrived", async () => {
    let handlersRef: SessionHandlers<unknown> | undefined
    const h = makeSubagentHarness({
      staleFrameMs: 400,
      turnTimeoutMs: 1000,
      onResync: () =>
        handlersRef!
          .onConversationFrame({
            wireVersion: 3,
            kind: "complete",
            deliveryKind: "online",
            topic: "conversation/daemon-bg",
            frame: {
              topic: "conversation/daemon-bg",
              fromSeq: 0,
              toSeq: 1,
              payload: {
                kind: "snapshot",
                snapshot: {
                  rows: {
                    window: [{ rowId: 1, kind: "turnHeader", sourceCommandId: "older-turn", state: "completedSuccess" }]
                  }
                }
              }
            }
          })
          .pipe(Effect.ignore)
    })
    const created = (await h.run(h.testServer.handle("session/new", { cwd: "/tmp/p", mcpServers: [] }))) as {
      sessionId: string
    }
    handlersRef = h.requireHandlers()
    const promptFiber = await h.runPrompt({ sessionId: created.sessionId, prompt: [{ type: "text", text: "dead" }] })

    // 400ms -> resync runs and receives unmatched snapshot
    await h.adjust(450)
    expect(h.resyncs).toEqual([1])

    // Advancing past turnTimeoutMs (1000ms total) still fires initialGuard timeout
    await h.adjust(600)
    const exit = await h.run(Fiber.await(promptFiber))
    expect(exit._tag).toBe("Failure")
  })
})

describe("AcpServer ACP v2 turn state lifecycle", () => {
  const rawUpdates = (h: ReturnType<typeof makeSubagentHarness>) =>
    h.notifications
      .filter((n) => n.method === "session/update")
      .map((n) => (n.params as { update: Record<string, unknown> }).update)

  test("v2 emits user_message + state_update(running -> idle with stopReason & usage) and ignores foreign turns", async () => {
    const h = makeSubagentHarness()
    await h.run(h.testServer.handle("initialize", { protocolVersion: 2 }))
    const created = (await h.run(h.testServer.handle("session/new", { cwd: "/tmp/p", mcpServers: [] }))) as {
      sessionId: string
    }

    const promptFiber = await h.runPrompt({ sessionId: created.sessionId, prompt: [{ type: "text", text: "hi" }] })
    await h.adjust(10)

    const acceptedUpdates = rawUpdates(h)
    expect(acceptedUpdates).toContainEqual({ sessionUpdate: "user_message", messageId: "inp-bg" })
    expect(acceptedUpdates).toContainEqual({ sessionUpdate: "state_update", state: "running" })

    await h.sendFrame([
      { op: "row.appended", row: { rowId: 1, kind: "turnHeader", sourceCommandId: "inp-bg", state: "running" } },
      {
        op: "state.updated",
        patch: { usage: { cumulative: { inputTokens: 120, outputTokens: 30, cacheReadTokens: 10 } } }
      },
      { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }
    ])

    const result = (await h.run(Fiber.join(promptFiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")

    const finalUpdates = rawUpdates(h)
    expect(finalUpdates.at(-1)).toEqual({
      sessionUpdate: "state_update",
      state: "idle",
      stopReason: "end_turn",
      usage: {
        totalTokens: 150,
        inputTokens: 120,
        outputTokens: 30,
        cachedReadTokens: 10,
        cachedWriteTokens: 0
      }
    })

    // Foreign turn (no active session/prompt): never emits user_message, and wraps
    // the foreign turn in a single running -> idle state_update transition around the flushed card.
    const beforeForeign = rawUpdates(h).length
    await h.sendFrame([
      { op: "row.appended", row: { rowId: 2, kind: "turnHeader", state: "running" } },
      { op: "row.appended", row: { rowId: 3, kind: "assistantText", text: "wake", completed: true } },
      { op: "row.upserted", row: { rowId: 2, kind: "turnHeader", state: "completedSuccess" } }
    ])
    const foreignUpdates = rawUpdates(h).slice(beforeForeign)
    expect(foreignUpdates.some((u) => u.sessionUpdate === "user_message")).toBe(false)
    expect(foreignUpdates.map((u) => u.sessionUpdate)).toEqual(["state_update", "tool_call", "state_update"])
    expect(foreignUpdates[0]).toEqual({ sessionUpdate: "state_update", state: "running" })
    expect(foreignUpdates[2]).toMatchObject({ sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" })
  })

  test("agent chunk updates carry the zcode row entityId as ACP messageId so a new row starts a new segment", async () => {
    const h = makeSubagentHarness()
    await h.run(h.testServer.handle("initialize", { protocolVersion: 2 }))
    const created = (await h.run(h.testServer.handle("session/new", { cwd: "/tmp/p", mcpServers: [] }))) as {
      sessionId: string
    }

    const promptFiber = await h.runPrompt({ sessionId: created.sessionId, prompt: [{ type: "text", text: "hi" }] })
    await h.adjust(10)

    // Turn opens with the pre-retry reasoning row.
    await h.sendFrame([
      { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", sourceCommandId: "inp-bg", state: "running" } },
      {
        op: "row.upserted",
        row: { rowId: 10, kind: "reasoning", entityId: "msg_pre", text: "pre ", state: "streaming" }
      }
    ])
    // Assistant text streams, then a fresh reasoning row arrives (as a dead-stream
    // retry does) and is deferred until the turn settles.
    await h.sendFrame([
      {
        op: "row.upserted",
        row: { rowId: 11, kind: "assistantText", entityId: "msg_ans", text: "answer", state: "streaming" }
      },
      {
        op: "row.upserted",
        row: { rowId: 20, kind: "reasoning", entityId: "msg_retry", text: "retry reasoning", state: "streaming" }
      }
    ])
    await h.sendFrame([{ op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }])
    const result = (await h.run(Fiber.join(promptFiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")

    const chunks = rawUpdates(h).filter(
      (u) => u.sessionUpdate === "agent_thought_chunk" || u.sessionUpdate === "agent_message_chunk"
    )
    expect(chunks).toEqual([
      {
        sessionUpdate: "agent_thought_chunk",
        messageId: "msg_pre",
        content: { type: "text", text: "pre " }
      },
      {
        sessionUpdate: "agent_message_chunk",
        messageId: "msg_ans",
        content: { type: "text", text: "answer" }
      },
      {
        sessionUpdate: "agent_thought_chunk",
        messageId: "msg_retry",
        content: { type: "text", text: "retry reasoning" }
      }
    ])
  })

  test("v2 holds a multi-tool foreign wake turn in one running -> idle span instead of per-tool micro-turns", async () => {
    const h = makeSubagentHarness()
    await h.run(h.testServer.handle("initialize", { protocolVersion: 2 }))
    const created = (await h.run(h.testServer.handle("session/new", { cwd: "/tmp/p", mcpServers: [] }))) as {
      sessionId: string
    }

    // 1. Empty idle snapshot when no foreign turn is open must not emit state_update
    await h.sendSnapshotFrame([{ rowId: 1, kind: "turnHeader", state: "completedSuccess" }])
    expect(rawUpdates(h).some((u) => u.sessionUpdate === "state_update")).toBe(false)

    // 2. Multi-frame foreign turn: running emitted once at start, multiple tool updates stream inside it, idle emitted once at end
    const beforeWake = rawUpdates(h).length
    await h.sendFrame([
      { op: "row.appended", row: { rowId: 10, kind: "turnHeader", state: "running" } },
      {
        op: "row.appended",
        row: { rowId: 11, kind: "toolCall", toolCallId: "wake_t1", toolName: "Read", status: "running" }
      }
    ])
    await h.adjust(50)
    await h.sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 11,
          kind: "toolCall",
          toolCallId: "wake_t1",
          toolName: "Read",
          status: "success",
          output: { text: "ok" }
        }
      }
    ])
    await h.adjust(50)
    await h.sendFrame([
      {
        op: "row.appended",
        row: {
          rowId: 12,
          kind: "toolCall",
          toolCallId: "wake_t2",
          toolName: "Bash",
          status: "success",
          output: { text: "done" }
        }
      },
      { op: "row.upserted", row: { rowId: 10, kind: "turnHeader", state: "completedSuccess" } }
    ])

    const wakeUpdates = rawUpdates(h).slice(beforeWake)
    expect(wakeUpdates.some((u) => u.sessionUpdate === "user_message")).toBe(false)
    expect(wakeUpdates.filter((u) => u.sessionUpdate === "state_update")).toEqual([
      { sessionUpdate: "state_update", state: "running" },
      { sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" }
    ])
    expect(wakeUpdates[0]).toEqual({ sessionUpdate: "state_update", state: "running" })
    expect(wakeUpdates.at(-1)).toEqual({ sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" })

    // 3. session/cancel, daemon fault, unloaded, and onClosed settle an open foreign turn with idle
    await h.sendFrame([{ op: "row.appended", row: { rowId: 20, kind: "turnHeader", state: "running" } }])
    await h.run(h.testServer.handle("session/cancel", { sessionId: created.sessionId }))
    expect(rawUpdates(h).at(-1)).toEqual({ sessionUpdate: "state_update", state: "idle", stopReason: "cancelled" })

    await h.sendFrame([{ op: "row.appended", row: { rowId: 21, kind: "turnHeader", state: "running" } }])
    await h.run(h.requireHandlers().onLifecycle({ state: "faulted", error: "wake crash" }))
    expect(rawUpdates(h).at(-1)).toEqual({
      sessionUpdate: "state_update",
      state: "idle",
      stopReason: "error",
      error: { code: -32603, message: "Daemon error: wake crash" }
    })

    await h.sendFrame([{ op: "row.appended", row: { rowId: 22, kind: "turnHeader", state: "running" } }])
    await h.run(h.requireHandlers().onLifecycle({ state: "unloaded" }))
    expect(rawUpdates(h).at(-1)).toEqual({ sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" })

    await h.sendFrame([{ op: "row.appended", row: { rowId: 23, kind: "turnHeader", state: "running" } }])
    await h.run(h.requireHandlers().onClosed("eof"))
    expect(rawUpdates(h).at(-1)).toEqual({ sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" })
  })

  test("v2 emits idle state_update with cancelled / error stopReason on cancel, fault, and timeout", async () => {
    // 1. session/cancel -> cancelled
    const hCancel = makeSubagentHarness()
    await hCancel.run(hCancel.testServer.handle("initialize", { protocolVersion: 2 }))
    const s1 = (await hCancel.run(hCancel.testServer.handle("session/new", { cwd: "/tmp/p", mcpServers: [] }))) as {
      sessionId: string
    }
    const cancelFiber = await hCancel.runPrompt({ sessionId: s1.sessionId, prompt: [{ type: "text", text: "hi" }] })
    await hCancel.run(hCancel.testServer.handle("session/cancel", { sessionId: s1.sessionId }))
    const cancelRes = (await hCancel.run(Fiber.join(cancelFiber))) as { stopReason: string }
    expect(cancelRes.stopReason).toBe("cancelled")
    expect(rawUpdates(hCancel).at(-1)).toEqual({
      sessionUpdate: "state_update",
      state: "idle",
      stopReason: "cancelled"
    })

    // 2. daemon fault -> error
    const hFault = makeSubagentHarness()
    await hFault.run(hFault.testServer.handle("initialize", { protocolVersion: 2 }))
    const s2 = (await hFault.run(hFault.testServer.handle("session/new", { cwd: "/tmp/p", mcpServers: [] }))) as {
      sessionId: string
    }
    const faultFiber = await hFault.runPrompt({ sessionId: s2.sessionId, prompt: [{ type: "text", text: "hi" }] })
    await hFault.run(hFault.requireHandlers().onLifecycle({ state: "faulted", error: "boom" }))
    const faultExit = await hFault.run(Fiber.await(faultFiber))
    expect(faultExit._tag).toBe("Failure")
    expect(rawUpdates(hFault).at(-1)).toEqual({
      sessionUpdate: "state_update",
      state: "idle",
      stopReason: "error",
      error: { code: -32603, message: "Daemon error: boom" }
    })

    // 3. initialGuard timeout -> error
    const hTimeout = makeSubagentHarness({ turnTimeoutMs: 500 })
    await hTimeout.run(hTimeout.testServer.handle("initialize", { protocolVersion: 2 }))
    const s3 = (await hTimeout.run(hTimeout.testServer.handle("session/new", { cwd: "/tmp/p", mcpServers: [] }))) as {
      sessionId: string
    }
    const timeoutFiber = await hTimeout.runPrompt({ sessionId: s3.sessionId, prompt: [{ type: "text", text: "hi" }] })
    await hTimeout.adjust(550)
    const timeoutExit = await hTimeout.run(Fiber.await(timeoutFiber))
    expect(timeoutExit._tag).toBe("Failure")
    expect(rawUpdates(hTimeout).at(-1)).toEqual({
      sessionUpdate: "state_update",
      state: "idle",
      stopReason: "error",
      error: { code: -32603, message: "Turn timed out: no response received from daemon within 500ms" }
    })

    // 4. daemon turn failure (e.g. quota / rate limit) -> error carries exact message + structured data
    const futureReset = new Date(Date.now() + 2 * 60 * 60 * 1000)
    futureReset.setUTCMilliseconds(0)
    const futureResetIso = futureReset.toISOString()
    const cst = new Date(futureReset.getTime() + 8 * 60 * 60 * 1000).toISOString().slice(0, 19).replace("T", " ")
    const quotaMessage = `[1308][Usage limit reached for 5 hour. Your limit will reset at ${cst}]`
    const hQuota = makeSubagentHarness()
    await hQuota.run(hQuota.testServer.handle("initialize", { protocolVersion: 2 }))
    const s4 = (await hQuota.run(hQuota.testServer.handle("session/new", { cwd: "/tmp/p", mcpServers: [] }))) as {
      sessionId: string
    }
    const quotaFiber = await hQuota.runPrompt({ sessionId: s4.sessionId, prompt: [{ type: "text", text: "hi" }] })
    await hQuota.sendFrame([
      {
        op: "state.updated",
        patch: {
          control: {
            phase: "error",
            lastError: {
              message: quotaMessage,
              code: "model_rate_limited",
              attribution: {
                reason: "rate_limited",
                statusCode: 429,
                providerErrorCode: "1308",
                retryable: false
              }
            }
          }
        }
      }
    ])
    const quotaExit = await hQuota.run(Fiber.await(quotaFiber))
    expect(quotaExit._tag).toBe("Failure")
    expect(rawUpdates(hQuota).at(-1)).toEqual({
      sessionUpdate: "state_update",
      state: "idle",
      stopReason: "error",
      error: {
        code: -32603,
        message: quotaMessage,
        data: {
          class: "usage_limit",
          code: "model_rate_limited",
          reason: "rate_limited",
          statusCode: 429,
          providerErrorCode: "1308",
          retryable: false,
          resetAt: futureResetIso
        }
      }
    })

    // 5. foreign turn failure -> idle error carries exact message
    const beforeForeign = rawUpdates(hQuota).length
    await hQuota.sendFrame([{ op: "row.appended", row: { rowId: 30, kind: "turnHeader", state: "running" } }])
    await hQuota.sendFrame([
      {
        op: "row.upserted",
        row: {
          rowId: 30,
          kind: "turnHeader",
          state: "failed",
          error: { message: quotaMessage, code: "1308" }
        }
      }
    ])
    const foreignUpdates = rawUpdates(hQuota).slice(beforeForeign)
    expect(foreignUpdates).toEqual([
      { sessionUpdate: "state_update", state: "running" },
      {
        sessionUpdate: "state_update",
        state: "idle",
        stopReason: "error",
        error: {
          code: -32603,
          message: quotaMessage,
          data: {
            class: "usage_limit",
            code: "1308",
            resetAt: futureResetIso
          }
        }
      }
    ])
  })

  test("v1 client receives no user_message or state_update across prompt lifecycle", async () => {
    const h = makeSubagentHarness({ turnTimeoutMs: 500 })
    await h.run(h.testServer.handle("initialize", { protocolVersion: 1 }))
    const created = (await h.run(h.testServer.handle("session/new", { cwd: "/tmp/p", mcpServers: [] }))) as {
      sessionId: string
    }

    const p1 = await h.runPrompt({ sessionId: created.sessionId, prompt: [{ type: "text", text: "hi" }] })
    await h.sendFrame([{ op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }])
    await h.run(Fiber.join(p1))

    const p2 = await h.runPrompt({ sessionId: created.sessionId, prompt: [{ type: "text", text: "cancel" }] })
    await h.run(h.testServer.handle("session/cancel", { sessionId: created.sessionId }))
    await h.run(Fiber.join(p2))

    const p3 = await h.runPrompt({ sessionId: created.sessionId, prompt: [{ type: "text", text: "timeout" }] })
    await h.adjust(550)
    await h.run(Fiber.await(p3))

    await h.sendFrame([
      { op: "row.appended", row: { rowId: 2, kind: "turnHeader", state: "running" } },
      { op: "row.appended", row: { rowId: 3, kind: "assistantText", text: "wake", completed: true } },
      { op: "row.upserted", row: { rowId: 2, kind: "turnHeader", state: "completedSuccess" } }
    ])

    expect(rawUpdates(h).some((u) => u.sessionUpdate === "user_message" || u.sessionUpdate === "state_update")).toBe(
      false
    )
  })

  test("session/new returns daemonSessionId and session/load after session/close calls resumeSession", async () => {
    const createCalls: unknown[] = []
    const resumeCalls: Array<{ daemonSessionId: string; mcpServers: unknown }> = []
    const sentPrompts: Array<{ sessionId: string; text: string }> = []
    let disposeCount = 0
    let sessionSeq = 0

    const makeMockServer = () =>
      AcpServer.make({
        sessions: {
          create: () => {
            let boundId = ""
            return Effect.succeed({
              ...mockSessionInstance,
              createSession: (_modelSel: unknown, mcpServers?: readonly McpServer[]) => {
                sessionSeq += 1
                boundId = `sess_daemon_${sessionSeq}`
                createCalls.push({ boundId, mcpServers })
                return Effect.succeed({
                  daemonSessionId: boundId,
                  models: sampleModels,
                  currentModel: "zai-provider/GLM-5.3",
                  skills: [],
                  currentMode: "build",
                  raw: undefined
                })
              },
              resumeSession: (daemonSessionId: string, mcpServers?: readonly McpServer[]) => {
                boundId = daemonSessionId
                resumeCalls.push({ daemonSessionId, mcpServers })
                return Effect.succeed({
                  daemonSessionId,
                  models: sampleModels,
                  currentModel: "zai-provider/GLM-5.3",
                  skills: [],
                  currentMode: "build",
                  raw: undefined
                })
              },
              sendPrompt: (text: string) =>
                Effect.sync(() => {
                  sentPrompts.push({ sessionId: boundId, text })
                  return { inputId: `inp-${sentPrompts.length}` }
                }),
              dispose: Effect.sync(() => {
                disposeCount += 1
              })
            } as unknown as ServeSession)
          }
        },
        log: mockLog,
        emitNotification: () => Effect.void,
        clientRequest: () => Effect.die(new Error("not implemented")),
        fallbackModels: Effect.succeed(sampleModels)
      })

    const server1 = makeMockServer()
    const mcpServers = [
      {
        type: "http" as const,
        name: "t3-code",
        url: "http://127.0.0.1:51234"
      }
    ]

    // 1. session/new without explicit sessionId adopts daemonSessionId
    const newRes = (await Effect.runPromise(server1.handle("session/new", { cwd: "/tmp/workspace", mcpServers }))) as {
      sessionId: string
    }
    expect(newRes.sessionId).toBe("sess_daemon_1")
    expect(createCalls).toHaveLength(1)
    expect(resumeCalls).toHaveLength(0)

    // 2. session/close unloads the session from bridgeSessions
    await Effect.runPromise(server1.handle("session/close", { sessionId: "sess_daemon_1" }))
    expect(disposeCount).toBe(1)

    // 3. session/load after session/close resumes the same daemon session instead of creating a new one
    const reloadedRes = (await Effect.runPromise(
      server1.handle("session/load", { cwd: "/tmp/workspace", sessionId: "sess_daemon_1", mcpServers })
    )) as { sessionId: string }
    expect(reloadedRes.sessionId).toBe("sess_daemon_1")
    expect(createCalls).toHaveLength(1)
    expect(resumeCalls).toEqual([{ daemonSessionId: "sess_daemon_1", mcpServers }])

    // 4. session/resume on a brand-new bridge process also resumes the daemon session
    const server2 = makeMockServer()
    const resumedRes = (await Effect.runPromise(
      server2.handle("session/resume", { cwd: "/tmp/workspace", sessionId: "sess_daemon_1", mcpServers })
    )) as { sessionId: string }
    expect(resumedRes.sessionId).toBe("sess_daemon_1")
    expect(createCalls).toHaveLength(1)
    expect(resumeCalls).toHaveLength(2)
    expect(resumeCalls[1]).toEqual({ daemonSessionId: "sess_daemon_1", mcpServers })

    // 5. Missing sessionId on session/load or session/resume fails with AcpMethodError (-32602, not -32000 authRequired)
    const missingErr = await Effect.runPromise(Effect.flip(server2.handle("session/load", { cwd: "/tmp/workspace" })))
    expect(missingErr.message).toContain("session/load requires sessionId")
    expect(missingErr.code).toBe(-32602)

    // 6. Failed resume disposes the ServeSession, reports -32002 (resource not found, never -32000), and does not register it
    const failingServer = AcpServer.make({
      sessions: {
        create: () =>
          Effect.succeed({
            ...mockSessionInstance,
            resumeSession: () => Effect.fail(new SessionError({ message: "Session not found: sess_missing" })),
            dispose: Effect.sync(() => {
              disposeCount += 1
            })
          } as unknown as ServeSession)
      },
      log: mockLog,
      emitNotification: () => Effect.void,
      clientRequest: () => Effect.die(new Error("not implemented")),
      fallbackModels: Effect.succeed(sampleModels)
    })
    const disposeBeforeFail = disposeCount
    const resumeErr = await Effect.runPromise(
      Effect.flip(failingServer.handle("session/load", { cwd: "/tmp/workspace", sessionId: "sess_missing" }))
    )
    expect(resumeErr.message).toContain("Session not found: sess_missing")
    expect(resumeErr.code).toBe(-32002)
    expect(disposeCount).toBe(disposeBeforeFail + 1)
    const promptAfterFail = await Effect.runPromise(
      Effect.flip(failingServer.handle("session/prompt", { sessionId: "sess_missing", prompt: ["hi"] }))
    )
    expect(promptAfterFail.message).toContain("unknown session sess_missing")
    expect(promptAfterFail.code).toBe(-32002)
  })

  test("session/resume and session/load handle legacy non-daemon UUIDs and unresumable sessions with persisted aliases", async () => {
    const tmpDir = fsSync.mkdtempSync(path.join(os.tmpdir(), "zcode-acp-alias-"))
    const aliasesPath = path.join(tmpDir, "aliases.json")
    try {
      const bunFs = await Effect.runPromise(FileSystem.pipe(Effect.provide(BunFileSystem.layer)))
      const events: Array<{ op: "create" | "resume"; id?: string; promptFor?: string }> = []
      let seq = 0

      const makeAliasedServer = (opts?: { failResumeIds?: Record<string, string> }) => {
        let activeDaemonId = ""
        const serve = {
          ...mockSessionInstance,
          getDaemonSessionId: Effect.sync(() => (activeDaemonId === "" ? undefined : activeDaemonId)),
          createSession: () =>
            Effect.sync(() => {
              seq += 1
              const id = `sess_fresh_${seq}`
              activeDaemonId = id
              events.push({ op: "create", id })
              return {
                daemonSessionId: id,
                models: sampleModels,
                currentModel: "zai/GLM-4.7",
                currentMode: "build",
                raw: {}
              }
            }),
          resumeSession: (daemonSessionId: string) => {
            const failMsg = opts?.failResumeIds?.[daemonSessionId]
            if (failMsg !== undefined) {
              events.push({ op: "resume", id: daemonSessionId })
              return Effect.fail(new SessionError({ message: failMsg }))
            }
            activeDaemonId = daemonSessionId
            events.push({ op: "resume", id: daemonSessionId })
            return Effect.succeed({
              daemonSessionId,
              models: sampleModels,
              currentModel: "zai/GLM-4.7",
              currentMode: "build",
              raw: {}
            })
          },
          sendPrompt: (text: string) =>
            Effect.sync(() => {
              events.push({ op: "resume", id: activeDaemonId, promptFor: text })
              return { inputId: `in-${seq}` }
            }),
          dispose: Effect.void
        } as unknown as ServeSession
        return AcpServer.make({
          sessions: { create: () => Effect.succeed(serve) },
          log: mockLog,
          emitNotification: () => Effect.void,
          clientRequest: () => Effect.die(new Error("not implemented")),
          fallbackModels: Effect.succeed(sampleModels),
          fs: bunFs,
          sessionAliasesPath: aliasesPath
        })
      }

      // 1. Pre-v0.7.4 legacy bare UUID (no sess_ prefix) skips resumeSession, creates sess_fresh_1,
      //    returns legacyUuid as sessionId, and persists alias legacyUuid -> sess_fresh_1
      const legacyUuid = "9dd6e707-cdf1-40d5-977c-675bbad5147d"
      const server1 = makeAliasedServer()
      const firstOpen = (await Effect.runPromise(
        server1.handle("session/resume", { cwd: "/tmp/openbot", sessionId: legacyUuid })
      )) as { sessionId: string }
      expect(firstOpen.sessionId).toBe(legacyUuid)
      expect(events).toEqual([{ op: "create", id: "sess_fresh_1" }])

      // 2. Next bridge process (new AcpServer reading persisted aliases.json) resumes sess_fresh_1!
      events.length = 0
      const server2 = makeAliasedServer()
      const secondOpen = (await Effect.runPromise(
        server2.handle("session/resume", { cwd: "/tmp/openbot", sessionId: legacyUuid })
      )) as { sessionId: string }
      expect(secondOpen.sessionId).toBe(legacyUuid)
      expect(events).toEqual([{ op: "resume", id: "sess_fresh_1" }])

      // 3. If the aliased session later loses lineage, it falls back cleanly and refreshes alias -> sess_fresh_2
      events.length = 0
      const server3 = makeAliasedServer({ failResumeIds: { sess_fresh_1: "project.session-lineage-invalid" } })
      const thirdOpen = (await Effect.runPromise(
        server3.handle("session/load", { cwd: "/tmp/openbot", sessionId: legacyUuid })
      )) as { sessionId: string }
      expect(thirdOpen.sessionId).toBe(legacyUuid)
      expect(events).toEqual([
        { op: "resume", id: "sess_fresh_1" },
        { op: "create", id: "sess_fresh_2" }
      ])
      expect(JSON.parse(fsSync.readFileSync(aliasesPath, "utf8"))[legacyUuid]).toBe("sess_fresh_2")

      // 4. Unpersisted sess_... session on session/resume (project.session-lineage-invalid or not found)
      //    recovers via createSession instead of failing OpenBot delivery
      events.length = 0
      const server4 = makeAliasedServer({
        failResumeIds: {
          sess_empty_openbot: "project.session-lineage-invalid",
          sess_missing_openbot: "Session not found: sess_missing_openbot"
        }
      })
      const recoveredEmpty = (await Effect.runPromise(
        server4.handle("session/resume", { cwd: "/tmp/openbot", sessionId: "sess_empty_openbot" })
      )) as { sessionId: string }
      expect(recoveredEmpty.sessionId).toBe("sess_empty_openbot")
      const recoveredMissing = (await Effect.runPromise(
        server4.handle("session/resume", { cwd: "/tmp/openbot", sessionId: "sess_missing_openbot" })
      )) as { sessionId: string }
      expect(recoveredMissing.sessionId).toBe("sess_missing_openbot")
      expect(events).toEqual([
        { op: "resume", id: "sess_empty_openbot" },
        { op: "create", id: "sess_fresh_3" },
        { op: "resume", id: "sess_missing_openbot" },
        { op: "create", id: "sess_fresh_4" }
      ])

      // 5. Malformed aliases file on disk is tolerated without failing session open
      fsSync.writeFileSync(aliasesPath, "{not-valid-json")
      events.length = 0
      const server5 = makeAliasedServer()
      const tolerated = (await Effect.runPromise(
        server5.handle("session/load", { cwd: "/tmp/openbot", sessionId: "legacy-after-corrupt" })
      )) as { sessionId: string }
      expect(tolerated.sessionId).toBe("legacy-after-corrupt")
      expect(events).toEqual([{ op: "create", id: "sess_fresh_5" }])
      expect(JSON.parse(fsSync.readFileSync(aliasesPath, "utf8"))["legacy-after-corrupt"]).toBe("sess_fresh_5")
    } finally {
      fsSync.rmSync(tmpDir, { recursive: true, force: true })
    }
  })

  test("session/load snapshot prevents row.upserted on historical assistant rows from repeating in the next turn", async () => {
    const notifications: Array<{ method: string; params: unknown }> = []
    let onFrame: ((payload: unknown) => Effect.Effect<void>) | undefined

    const mockSessions: ServeSessionFactory["Service"] = {
      create: (_cwd, handlers) =>
        Effect.sync(() => {
          onFrame = (payload) => handlers.onConversationFrame(payload).pipe(Effect.ignore)
          return {
            ...mockSessionInstance,
            resumeSession: (sessionId) =>
              Effect.gen(function* () {
                if (onFrame) {
                  yield* onFrame({
                    payload: {
                      kind: "snapshot",
                      snapshot: {
                        control: { phase: "completedSuccess", activeWorks: [] },
                        rows: {
                          window: [
                            {
                              rowId: 500,
                              turnId: "t27",
                              kind: "turnHeader",
                              sourceCommandId: "cmd-27",
                              state: "completedSuccess"
                            },
                            {
                              rowId: 501,
                              turnId: "t27",
                              kind: "assistantText",
                              text: "สถานะตอนนี้: yarn test:changed ผ่านแล้ว",
                              state: "complete",
                              actions: { canRetry: true, canFork: true }
                            }
                          ]
                        }
                      }
                    }
                  })
                }
                return { daemonSessionId: sessionId, models: [], skills: [], raw: {} }
              }),
            sendPrompt: () => Effect.succeed({ inputId: "cmd-28" }),
            getDaemonSessionId: Effect.succeed("sess_load_dedup")
          }
        })
    }

    const server = AcpServer.make({
      sessions: mockSessions,
      log: mockLog,
      emitNotification: (method, params) =>
        Effect.sync(() => {
          notifications.push({ method, params })
        }),
      clientRequest: () => Effect.succeed({}),
      fallbackModels: Effect.succeed([{ providerId: "zhipu", modelId: "glm-5", name: "GLM-5" }]),
      turnTimeoutMs: 5_000
    })

    await Effect.runPromise(server.handle("initialize", { protocolVersion: 2 }))
    await Effect.runPromise(server.handle("session/load", { cwd: "/tmp/proj", sessionId: "sess_load_dedup" }))

    notifications.length = 0
    const promptFiber = Effect.runFork(
      server.handle("session/prompt", {
        sessionId: "sess_load_dedup",
        prompt: [{ type: "text", text: "เสร็จยัง?" }]
      })
    )
    await new Promise((r) => setTimeout(r, 20))

    // Daemon starts turn 28 and emits row.upserted for row 501 (clearing canRetry) before turn 28 outputs anything
    await Effect.runPromise(
      onFrame!({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: { rowId: 502, turnId: "t28", kind: "turnHeader", sourceCommandId: "cmd-28", state: "running" }
            },
            {
              op: "row.upserted",
              row: {
                rowId: 501,
                turnId: "t27",
                kind: "assistantText",
                text: "สถานะตอนนี้: yarn test:changed ผ่านแล้ว",
                state: "complete",
                actions: { canFork: true }
              }
            },
            {
              op: "row.appended",
              row: { rowId: 503, turnId: "t28", kind: "reasoning", text: "Checking...", state: "complete" }
            },
            {
              op: "row.appended",
              row: { rowId: 504, turnId: "t28", kind: "assistantText", text: "ยังครับ", state: "complete" }
            },
            { op: "row.upserted", row: { rowId: 502, turnId: "t28", kind: "turnHeader", state: "completedSuccess" } }
          ]
        }
      })
    )

    const result = (await Effect.runPromise(Fiber.join(promptFiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")

    const assistantTexts = notifications
      .map((n) => (n.params as { update?: { sessionUpdate?: string; content?: { text?: string } } }).update)
      .filter((u) => u?.sessionUpdate === "agent_message_chunk")
      .map((u) => u?.content?.text)
    expect(assistantTexts).toEqual(["ยังครับ"])
  })
})
