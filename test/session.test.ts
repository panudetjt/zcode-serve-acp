import { describe, expect, test } from "bun:test"
import * as BunSocket from "@effect/platform-bun/BunSocket"
import { Deferred, Effect, Fiber, Latch, Layer } from "effect"
import { Log } from "../src/log.ts"
import { BridgeExit } from "../src/serve/bridge.ts"
import { Daemon } from "../src/serve/daemon.ts"
import { ServeSessionFactory } from "../src/serve/session.ts"
import { decodeRpcMessage, encodeRpcMessage, MSG } from "../src/serve/wire.ts"

// These tests expect loopback http/sse servers to pass through untouched.
// Pin the stdio relay to "not installed" so the outcome does not depend on
// whether scripts/install.sh has run on this machine.
process.env.ZCODE_SERVE_ACP_HTTP2STDIO_NODE = "/nonexistent/zcode-relay-test/node.exe"
process.env.ZCODE_SERVE_ACP_HTTP2STDIO_SCRIPT = "/nonexistent/zcode-relay-test/mcp-stdio-relay.mjs"

// Recovery must never fire in the plain lifecycle tests — a fake that dies
// loudly (instead of exiting the test process) keeps that honest.
const fakeBridgeExit = BridgeExit.of({
  exit: (reason) => Effect.die(new Error(`BridgeExit requested in test: ${reason}`))
})

describe("ServeSession lifecycle and operations", () => {
  test("full session lifecycle: createSession, sendPrompt, setMode, resolveInteraction, sendCommand, frame filtering, and dispose", async () => {
    const framesReceived: any[] = []
    const lifecyclesReceived: any[] = []
    const childFramesReceived: Array<{ childId: string; frame: any }> = []
    const serverCalls: Array<{ channel: string; method: string; arg: any }> = []

    const frameDone = Deferred.makeUnsafe<void>()
    const lifecycleDone = Deferred.makeUnsafe<void>()
    const childFrameDone = Deferred.makeUnsafe<void>()
    let framesListenId: number | undefined

    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("Not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          const type = decoded.header[0]
          const id = decoded.header[1] as number
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string

          if (type === MSG.Promise) {
            const arg = (decoded.body as any[])?.[0]
            serverCalls.push({ channel, method, arg })

            if (channel === "project" && method === "saveProject") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { project: { id: "p-42" } }))
            } else if (channel === "zcode-agent" && method === "initialize") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { ok: true }))
            } else if (channel === "zcode-session" && method === "createSession") {
              ws.send(
                encodeRpcMessage([MSG.PromiseSuccess, id], {
                  sessionId: "daemon-sess-99",
                  session: { sessionId: "daemon-sess-99", mode: "plan" },
                  settings: {
                    model: {
                      current: { ref: { providerId: "zai", modelId: "glm-5" } },
                      available: [
                        {
                          ref: { providerId: "zai", modelId: "glm-5" },
                          label: "GLM 5",
                          providerLabel: "Z.AI",
                          contextWindow: 128000,
                          reasoning: { levels: [{ value: "max", label: "Max" }], defaultLevel: "max" }
                        }
                      ]
                    }
                  },
                  slashCommands: [{ name: "reset", description: "Reset chat" }, { name: "" }]
                })
              )
            } else if (channel === "zcode-agent" && method === "subscribeConversationV4") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { subscribed: true }))
              if (arg?.sessionId === "child-sess-1" && framesListenId !== undefined) {
                // Child frame routed by topic; another session's frame stays dropped.
                ws.send(
                  encodeRpcMessage([MSG.EventFire, framesListenId], {
                    topic: "conversation/child-sess-1",
                    update: "child-token"
                  })
                )
                ws.send(
                  encodeRpcMessage([MSG.EventFire, framesListenId], {
                    topic: "conversation/other-sess",
                    update: "still-ignored"
                  })
                )
              }
            } else if (channel === "zcode-agent" && method === "unsubscribeConversationV4") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { unsubscribed: true }))
            } else if (channel === "zcode-agent" && method === "listSessionSubagents") {
              ws.send(
                encodeRpcMessage([MSG.PromiseSuccess, id], {
                  revision: 7,
                  childSessionIds: ["child-sess-1"],
                  running: [
                    {
                      childSessionId: "child-sess-1",
                      toolCallId: "agent-tc-1",
                      subagentType: "Explore",
                      title: "Scan repo",
                      status: "running"
                    },
                    { childSessionId: "no-type-or-status" }
                  ],
                  ended: {
                    total: 2,
                    items: [
                      { childSessionId: "child-sess-0", subagentType: "general", title: "Done", status: "success" }
                    ]
                  }
                })
              )
            } else if (channel === "zcode-agent" && method === "helloConversationV4") {
              // the issue #5 pre-flight probe — must round-trip for the
              // liveness check to pass
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { hello: true }))
            } else if (channel === "skills" && method === "list") {
              ws.send(
                encodeRpcMessage([MSG.PromiseSuccess, id], {
                  skills: [
                    { name: " test-skill ", description: " a test skill ", path: "/path/to/skill", enabled: true },
                    { name: "disabled-skill", enabled: false }
                  ]
                })
              )
            } else if (channel === "zcode-agent" && method === "sendPrompt") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { ok: true }))
            } else if (channel === "zcode-agent" && method === "setMode") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { ok: true }))
            } else if (channel === "zcode-agent" && method === "sendConversationCommandV4") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { commandResult: "done" }))
            } else if (channel === "zcode-agent" && method === "stopSessionRuntime") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
            }
          } else if (type === MSG.EventListen) {
            const eventName = decoded.header[3] as string
            if (eventName === "onDynamicConversationFrame") {
              framesListenId = id
              // Push matching frame
              ws.send(
                encodeRpcMessage([MSG.EventFire, id], {
                  topic: "conversation/daemon-sess-99",
                  update: "token"
                })
              )
              // Push non-matching frame (should be ignored by filter)
              ws.send(
                encodeRpcMessage([MSG.EventFire, id], {
                  topic: "conversation/other-sess",
                  update: "ignored"
                })
              )
            } else if (eventName === "onDynamicSessionLifecycle") {
              // Push matching lifecycle
              ws.send(
                encodeRpcMessage([MSG.EventFire, id], {
                  sessionId: "daemon-sess-99",
                  state: "idle"
                })
              )
              // Push non-matching lifecycle (should be ignored)
              ws.send(
                encodeRpcMessage([MSG.EventFire, id], {
                  sessionId: "other-sess",
                  state: "busy"
                })
              )
            }
          }
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      // connect is an Effect-valued property (lazy-effect fix), not a method.
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 12345, state: "ready", version: "3.18.2", pid: 123 },
        token: "daemon-token",
        wsPath: "/ws/host"
      }),
      // the watchdog reads this on every channel dispatch — same daemon as
      // `connect` so the memoized connection stays valid
      readStatus: Effect.succeed({
        host: "localhost",
        port: server.port ?? 12345,
        state: "ready",
        version: "3.18.2",
        pid: 123
      }),
      getCapability: () => Effect.succeed("mock-cap-token")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/test/workspace", {
        onConversationFrame: (frame) =>
          Effect.sync(() => {
            framesReceived.push(frame)
            Deferred.doneUnsafe(frameDone, Effect.void)
          }),
        onChildFrame: (childId, frame) =>
          Effect.sync(() => {
            childFramesReceived.push({ childId, frame })
            Deferred.doneUnsafe(childFrameDone, Effect.void)
          }),
        onLifecycle: (lc) =>
          Effect.sync(() => {
            lifecyclesReceived.push(lc)
            Deferred.doneUnsafe(lifecycleDone, Effect.void)
          }),
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })

      // 1. Calling prompt or mode before createSession fails
      const errPre = yield* Effect.flip(session.sendPrompt("hello"))
      expect(errPre._tag).toBe("SessionError")
      expect(errPre.message).toContain("call createSession first")

      // 2. createSession
      const created = yield* session.createSession({ providerId: "zai", modelId: "glm-5" })
      expect(created.daemonSessionId).toBe("daemon-sess-99")
      expect(created.currentMode).toBe("plan")
      expect(created.currentModel).toBe("zai/glm-5")
      expect(created.models.length).toBe(1)
      expect(created.models[0]?.modelId).toBe("glm-5")
      expect(created.slashCommands?.length).toBe(1)
      expect(created.slashCommands?.[0]?.name).toBe("reset")
      expect(created.skills?.length).toBe(1)
      expect(created.skills?.[0]?.name).toBe("test-skill")

      // Wait for conversation frame and lifecycle events to be processed
      yield* Deferred.await(frameDone)
      yield* Deferred.await(lifecycleDone)

      expect(framesReceived.length).toBe(1)
      expect((framesReceived[0] as any).update).toBe("token")

      expect(lifecyclesReceived.length).toBe(1)
      expect((lifecyclesReceived[0] as any).state).toBe("idle")

      // 2b. subscribeChild → child-topic frames routed to onChildFrame;
      // frames of never-subscribed sessions stay dropped.
      yield* session.subscribeChild("child-sess-1")
      yield* Deferred.await(childFrameDone)
      expect(childFramesReceived.length).toBe(1)
      expect(childFramesReceived[0]?.childId).toBe("child-sess-1")
      expect((childFramesReceived[0]?.frame as any)?.update).toBe("child-token")
      // idempotent: a second subscribe for the same child makes no extra RPC
      const callsBefore = serverCalls.filter((c) => c.method === "subscribeConversationV4").length
      yield* session.subscribeChild("child-sess-1")
      expect(serverCalls.filter((c) => c.method === "subscribeConversationV4").length).toBe(callsBefore)

      // 2c. listSubagents decodes the snapshot tolerantly (bad entry dropped)
      const snapshot = yield* session.listSubagents(20)
      expect(snapshot.revision).toBe(7)
      expect(snapshot.running.length).toBe(1)
      expect(snapshot.running[0]?.childSessionId).toBe("child-sess-1")
      expect(snapshot.running[0]?.toolCallId).toBe("agent-tc-1")
      expect(snapshot.ended.total).toBe(2)
      expect(snapshot.ended.items[0]?.title).toBe("Done")

      // 3. sendPrompt with model and attachments
      const promptRes = yield* session.sendPrompt(
        "Generate tests",
        { providerId: "zai", modelId: "glm-5", options: { reasoningLevel: "max" } },
        [{ kind: "file", filename: "test.ts", mimeType: "text/plain" }]
      )
      expect(typeof promptRes.inputId).toBe("string")
      const sendTextCall = serverCalls.find(
        (c) => c.method === "sendConversationCommandV4" && (c.arg as any)?.envelope?.type === "sendText"
      )
      expect(sendTextCall).toBeDefined()
      expect((sendTextCall?.arg as any)?.envelope?.payload?.text).toBe("Generate tests")
      expect((sendTextCall?.arg as any)?.envelope?.payload?.attachments).toEqual([
        { kind: "file", filename: "test.ts", mimeType: "text/plain" }
      ])
      expect((sendTextCall?.arg as any)?.envelope?.payload?.modelSelection).toEqual({
        providerId: "zai",
        modelId: "glm-5",
        options: { reasoningLevel: "max" }
      })

      // 4. setMode
      yield* session.setMode("code")

      // 5. resolveInteraction
      const resolveRes = yield* session.resolveInteraction("inter-1", { choice: "yes" })
      expect(resolveRes).toEqual({ commandResult: "done" })

      // 6. sendCommand
      const cmdRes = yield* session.sendCommand("customCommand", { foo: "bar" }, "exec-1")
      expect(cmdRes).toEqual({ commandResult: "done" })

      // 7. dispose — best-effort unsubscribe of the subscribed child and stop daemon runtime
      yield* session.dispose
      expect(
        serverCalls.some(
          (c) => c.method === "unsubscribeConversationV4" && (c.arg as any)?.sessionId === "child-sess-1"
        )
      ).toBe(true)
      const stopCall = serverCalls.find((c) => c.method === "stopSessionRuntime")
      expect(stopCall).toBeDefined()
      expect(stopCall?.arg).toEqual({
        sessionId: "daemon-sess-99",
        workspacePath: "/test/workspace",
        workspaceIdentity: "/test/workspace"
      })
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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
  })

  test("createSession error cases: saveProject failure and invalid createSession payload", async () => {
    let saveFails: boolean | string = false
    let initFails = false
    let createFails: boolean | string = false
    let subFails = false
    let skillsFails = false

    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("Not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          const type = decoded.header[0]
          const id = decoded.header[1] as number
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string

          if (type === MSG.Promise) {
            if (channel === "project" && method === "saveProject") {
              if (saveFails === "reject") {
                ws.send(encodeRpcMessage([MSG.PromiseError, id, "save rejected"]))
              } else if (saveFails === true) {
                ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {})) // missing project id
              } else {
                ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], "proj-bare-id"))
              }
            } else if (channel === "zcode-agent" && method === "initialize") {
              if (initFails) {
                ws.send(encodeRpcMessage([MSG.PromiseError, id, "init rejected"]))
              } else {
                ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
              }
            } else if (channel === "zcode-session" && method === "createSession") {
              if (createFails === "throwShape") {
                ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], "not-an-object"))
              } else if (createFails === true) {
                ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {})) // missing sessionId
              } else {
                ws.send(
                  encodeRpcMessage([MSG.PromiseSuccess, id], {
                    sessionId: "s1",
                    settings: { model: { current: { ref: { modelId: "bare-model-id" } } } }
                  })
                )
              }
            } else if (channel === "zcode-agent" && method === "subscribeConversationV4") {
              if (subFails) {
                ws.send(encodeRpcMessage([MSG.PromiseError, id, "sub rejected"]))
              } else {
                ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
              }
            } else if (channel === "skills" && method === "list") {
              if (skillsFails) {
                ws.send(encodeRpcMessage([MSG.PromiseError, id, "skills rejected"]))
              } else {
                ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], []))
              }
            } else {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
            }
          }
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      // connect is an Effect-valued property (lazy-effect fix), not a method.
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 12345, state: "ready", version: "3.18.2", pid: 123 },
        token: "tok",
        wsPath: "/ws/host"
      }),
      readStatus: Effect.succeed({
        host: "localhost",
        port: server.port ?? 12345,
        state: "ready",
        version: "3.18.2",
        pid: 123
      }),
      getCapability: () => Effect.succeed("cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory

      // 1. saveProject fails to return id
      saveFails = true
      const session1 = yield* factory.create("/ws1", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      const errSave = yield* Effect.flip(session1.createSession())
      expect(errSave._tag).toBe("SessionError")
      expect(errSave.message).toContain("cannot resolve a zcode server project")
      yield* session1.dispose

      // 2. createSession fails to return sessionId
      saveFails = false
      createFails = true
      const session2 = yield* factory.create("/ws2", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      const errCreate = yield* Effect.flip(session2.createSession())
      expect(errCreate._tag).toBe("SessionError")
      expect(errCreate.message).toContain("createSession returned no sessionId")
      yield* session2.dispose

      // 3. saveProject RPC rejected with error
      saveFails = "reject"
      createFails = false
      const session3 = yield* factory.create("/ws3", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      const errSaveReject = yield* Effect.flip(session3.createSession())
      expect(errSaveReject._tag).toBe("SessionError")
      yield* session3.dispose

      // 4. createSession returning malformed shape (throws in decodeCreateSessionShape)
      saveFails = false
      createFails = "throwShape"
      const session4 = yield* factory.create("/ws4", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      const errCreateThrow = yield* Effect.flip(session4.createSession())
      expect(errCreateThrow._tag).toBe("SessionError")
      yield* session4.dispose

      // 5. tolerated failures: initFails, subFails, skillsFails, and bare modelId
      saveFails = false
      createFails = false
      initFails = true
      subFails = true
      skillsFails = true
      const session5 = yield* factory.create("/ws5", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      const successRes = yield* session5.createSession()
      expect(successRes.daemonSessionId).toBe("s1")
      expect(successRes.currentModel).toBe("bare-model-id")
      yield* session5.dispose
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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
  })

  test("dispose stays total when the app's onClosed handler fails", async () => {
    const warnings: string[] = []

    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("Not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          if (decoded.header[0] !== MSG.Promise) return
          const id = decoded.header[1] as number
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string
          const body =
            channel === "project" && method === "saveProject"
              ? { project: { id: "p-1" } }
              : channel === "zcode-session" && method === "createSession"
                ? { sessionId: "sess-1" }
                : {}
          ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], body))
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 12345, state: "ready", version: "3.18.2", pid: 1 },
        token: "tok",
        wsPath: "/ws/host"
      }),
      readStatus: Effect.succeed({
        host: "localhost",
        port: server.port ?? 12345,
        state: "ready",
        version: "3.18.2",
        pid: 1
      }),
      getCapability: () => Effect.succeed("cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/test/workspace", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed({}),
        // The channel close surfaces this failure through `onClose`; dispose
        // must warn and still complete (never propagate it).
        onClosed: () => Effect.fail(new Error("onClose failed on purpose"))
      })
      yield* session.createSession()
      yield* session.dispose
      expect(warnings.some((w) => w.includes("channel close failed during dispose"))).toBe(true)
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
      Effect.provide(Layer.succeed(BridgeExit, fakeBridgeExit)),
      Effect.provide(BunSocket.layerWebSocketConstructor),
      Effect.provide(
        Layer.succeed(
          Log,
          Log.of({
            debug: () => Effect.void,
            debugSync: () => undefined,
            warnSync: (...parts) => void warnings.push(parts.map(String).join(" ")),
            warn: (...parts) => Effect.sync(() => void warnings.push(parts.map(String).join(" ")))
          })
        )
      ),
      Effect.scoped
    )

    try {
      await Effect.runPromise(prog)
    } finally {
      server.stop(true)
    }
  })
})

describe("ServeSession teardown edge", () => {
  test("dispose after the daemon socket died still runs the listener disposers' fallback", async () => {
    let closeServer: (() => void) | undefined
    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("Not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          if (decoded.header[0] === MSG.Promise) {
            const id = decoded.header[1] as number
            const channel = decoded.header[2] as string
            const method = decoded.header[3] as string
            const body =
              channel === "project" && method === "saveProject"
                ? { project: { id: "p-dump" } }
                : channel === "zcode-session" && method === "createSession"
                  ? { sessionId: "daemon-dump-1" }
                  : {}
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], body))
          }
        }
      }
    })
    closeServer = () => server.stop(true)

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 0, state: "ready" },
        token: "tok",
        wsPath: "/ws/host"
      }),
      readStatus: Effect.succeed({ host: "localhost", port: server.port ?? 0, state: "ready" }),
      getCapability: () => Effect.succeed("cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/dispose/ws", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      yield* session.createSession() // subscribes — two listener disposers registered
      // Kill the socket out from under the channel, let the pump settle it.
      closeServer!()
      yield* Effect.promise(() => new Promise((r) => setTimeout(r, 150)))
      // Disposers now write into a settled channel → their writes fail and are
      // swallowed inside the disposer itself; dispose must still complete.
      yield* session.dispose
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
      Effect.provide(Layer.succeed(BridgeExit, fakeBridgeExit)),
      Effect.provide(BunSocket.layerWebSocketConstructor),
      Effect.provide(Log.layerQuiet),
      Effect.scoped
    )

    await Effect.runPromise(prog)
  })

  test("listSubagents fails with SessionError on malformed RPC response, and subscribeChild handles in-flight unsubscribe", async () => {
    const listSubagentsResponse: any = "not an object"
    const serverCalls: string[] = []

    const server = Bun.serve({
      port: 0,
      fetch(req, s) {
        if (s.upgrade(req)) return undefined
        return new Response("Upgrade failed", { status: 400 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          const type = decoded.header[0]
          const id = decoded.header[1] as number
          if (type === MSG.Promise) {
            const channel = decoded.header[2] as string
            const method = decoded.header[3] as string
            serverCalls.push(method)
            if (channel === "project" && method === "saveProject") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { project: { id: "p-42" } }))
            } else if (channel === "zcode-agent" && method === "initialize") {
              ws.send(
                encodeRpcMessage([MSG.PromiseSuccess, id], {
                  workspace: { workspacePath: "/test", workspaceIdentity: "id" }
                })
              )
            } else if (channel === "zcode-session" && method === "createSession") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { sessionId: "sess-123" }))
            } else if (channel === "zcode-agent" && method === "subscribeConversationV4") {
              setTimeout(() => {
                ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { subscribed: true }))
              }, 15)
            } else if (channel === "zcode-agent" && method === "unsubscribeConversationV4") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { unsubscribed: true }))
            } else if (channel === "zcode-agent" && method === "listSessionSubagents") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], listSubagentsResponse))
            } else {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
            }
          }
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 0, state: "ready" },
        token: "tok",
        wsPath: "/ws"
      }),
      readStatus: Effect.succeed({ host: "localhost", port: server.port ?? 0, state: "ready" }),
      getCapability: () => Effect.succeed("cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/ws", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      yield* session.createSession()

      // Malformed listSubagents response
      const err = yield* Effect.flip(session.listSubagents(20))
      expect(err._tag).toBe("SessionError")

      // In-flight subscribe followed immediately by unsubscribe
      const fiber = yield* Effect.forkDetach(session.subscribeChild("child-race"))
      yield* Effect.yieldNow
      yield* session.unsubscribeChild("child-race")
      yield* Fiber.join(fiber)
      expect(serverCalls).toContain("subscribeConversationV4")
      expect(serverCalls).toContain("unsubscribeConversationV4")

      yield* session.dispose
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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
  })

  test("createSession formats and forwards mcpServers; setMcpServers only remembers them", async () => {
    const serverCalls: Array<{ channel: string; method: string; arg: unknown }> = []

    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("Not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          const type = decoded.header[0]
          const id = decoded.header[1] as number
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string

          if (type === MSG.Promise) {
            const arg = (decoded.body as unknown[])?.[0]
            serverCalls.push({ channel, method, arg })

            if (channel === "project" && method === "saveProject") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { project: { id: "p-mcp" } }))
            } else if (channel === "zcode-agent" && method === "initialize") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { ok: true }))
            } else if (channel === "zcode-session" && method === "createSession") {
              ws.send(
                encodeRpcMessage([MSG.PromiseSuccess, id], {
                  sessionId: "daemon-sess-mcp-99",
                  session: { sessionId: "daemon-sess-mcp-99", mode: "plan" },
                  settings: {
                    model: {
                      current: { ref: { providerId: "zai", modelId: "glm-5" } },
                      available: [{ ref: { providerId: "zai", modelId: "glm-5" } }]
                    }
                  }
                })
              )
            } else if (channel === "zcode-agent" && method === "subscribeConversationV4") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { subscribed: true }))
            } else if (channel === "skills" && method === "list") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { skills: [] }))
            } else {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
            }
          }
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 0, state: "ready" },
        token: "tok",
        wsPath: "/ws"
      }),
      readStatus: Effect.succeed({ host: "localhost", port: server.port ?? 0, state: "ready" }),
      getCapability: () => Effect.succeed("cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/ws/mcp", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })

      const mcpInput = [
        {
          type: "http" as const,
          name: "t3-code",
          url: "http://127.0.0.1:4000",
          headers: [{ name: "Authorization", value: "Bearer secret" }]
        },
        {
          type: "stdio" as const,
          name: "cli-srv",
          command: "/bin/srv",
          args: ["--opt"],
          env: [{ name: "KEY", value: "VAL" }]
        }
      ]

      yield* session.createSession(undefined, mcpInput)

      const createCall = serverCalls.find((c) => c.channel === "zcode-session" && c.method === "createSession")
      expect(createCall).toBeDefined()
      const createArg = createCall?.arg as { mcpServers?: unknown } | undefined
      expect(createArg?.mcpServers).toEqual([
        {
          name: "t3-code",
          type: "http",
          url: "http://127.0.0.1:4000",
          headers: [{ name: "Authorization", value: "Bearer secret" }],
          isolation: "session",
          alwaysLoad: true
        },
        {
          name: "cli-srv",
          command: "/bin/srv",
          args: ["--opt"],
          env: [{ name: "KEY", value: "VAL" }],
          isolation: "session",
          alwaysLoad: true
        }
      ])

      // setMcpServers only remembers the list, and an empty one is no change
      // (issue #26): a live runtime keeps the servers it was created with, so
      // nothing is sent until a Turn puts a changed list into the runtime
      // (test/mcp-toolset.test.ts).
      const callsBefore = serverCalls.length
      yield* session.setMcpServers([
        {
          type: "http" as const,
          name: "t3-code-new",
          url: "http://127.0.0.1:4001"
        }
      ])
      yield* session.setMcpServers([])
      expect(serverCalls.length).toBe(callsBefore)

      yield* session.dispose
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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
  })

  test("sendPrompt falls back to legacy sendPrompt when sendConversationCommandV4 fails with RpcError", async () => {
    const serverCalls: Array<{ channel: string; method: string; arg: any }> = []

    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("Not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          const type = decoded.header[0]
          const id = decoded.header[1] as number
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string

          if (type === MSG.Promise) {
            const arg = (decoded.body as any[])?.[0]
            serverCalls.push({ channel, method, arg })

            if (channel === "project" && method === "saveProject") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { project: { id: "p-42" } }))
            } else if (channel === "zcode-agent" && method === "initialize") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { ok: true }))
            } else if (channel === "zcode-session" && method === "createSession") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { sessionId: "daemon-sess-fallback" }))
            } else if (channel === "zcode-agent" && method === "subscribeConversationV4") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { subscribed: true }))
            } else if (channel === "zcode-agent" && method === "helloConversationV4") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { hello: true }))
            } else if (channel === "skills" && method === "list") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { skills: [] }))
            } else if (channel === "zcode-agent" && method === "sendConversationCommandV4") {
              // Simulate older daemon rejecting sendConversationCommandV4 (unknown method)
              ws.send(encodeRpcMessage([MSG.PromiseError, id, "Unknown method sendConversationCommandV4"]))
            } else if (channel === "zcode-agent" && method === "sendPrompt") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { ok: true }))
            } else if (channel === "zcode-agent" && method === "stopSessionRuntime") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
            }
          }
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 12345, state: "ready", version: "3.17.0", pid: 999 },
        token: "tok",
        wsPath: "/ws/host"
      }),
      readStatus: Effect.succeed({
        host: "localhost",
        port: server.port ?? 12345,
        state: "ready",
        version: "3.17.0",
        pid: 999
      }),
      getCapability: () => Effect.succeed("mock-cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/test/workspace", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })

      yield* session.createSession()

      const promptRes = yield* session.sendPrompt("Fallback prompt text", undefined, undefined)
      expect(typeof promptRes.inputId).toBe("string")

      // Both methods were called in order: v4 first, then fallback to sendPrompt
      const v4Call = serverCalls.find((c) => c.method === "sendConversationCommandV4")
      const legacyCall = serverCalls.find((c) => c.method === "sendPrompt")

      expect(v4Call).toBeDefined()
      expect(legacyCall).toBeDefined()
      expect((v4Call?.arg as any)?.envelope?.payload?.text).toBe("Fallback prompt text")
      expect((legacyCall?.arg as any)?.content).toBe("Fallback prompt text")
      expect((legacyCall?.arg as any)?.inputId).toBe(promptRes.inputId)

      yield* session.dispose
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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
  })

  test("sendPrompt falls back to legacy sendPrompt when sendConversationCommandV4 returns failed ACK", async () => {
    const serverCalls: Array<{ channel: string; method: string; arg: unknown }> = []
    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return undefined
        return new Response("Upgrade failed", { status: 400 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          const type = decoded.header[0]
          const id = decoded.header[1] as number
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string

          if (type === MSG.Promise) {
            const arg = (decoded.body as any[])?.[0]
            serverCalls.push({ channel, method, arg })

            if (channel === "project" && method === "saveProject") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { project: { id: "p-43" } }))
            } else if (channel === "zcode-agent" && method === "initialize") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { ok: true }))
            } else if (channel === "zcode-session" && method === "createSession") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { sessionId: "sess-fallback-ack" }))
            } else if (channel === "zcode-agent" && method === "subscribeConversationV4") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { subscribed: true }))
            } else if (channel === "zcode-agent" && method === "helloConversationV4") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { hello: true }))
            } else if (channel === "skills" && method === "list") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { skills: [] }))
            } else if (channel === "zcode-agent" && method === "sendConversationCommandV4") {
              // Simulate daemon returning a failed ACK (e.g. SQLite foreign key or admission failure)
              ws.send(
                encodeRpcMessage([MSG.PromiseSuccess, id], {
                  status: "failed",
                  reasonCode: "fault.command.executionFailed",
                  message: "FOREIGN KEY constraint failed"
                })
              )
            } else if (channel === "zcode-agent" && method === "sendPrompt") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { ok: true }))
            } else if (channel === "zcode-agent" && method === "stopSessionRuntime") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
            }
          }
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 12345, state: "ready", version: "3.19.0", pid: 999 },
        token: "tok",
        wsPath: "/ws/host"
      }),
      readStatus: Effect.succeed({
        host: "localhost",
        port: server.port ?? 12345,
        state: "ready",
        version: "3.19.0",
        pid: 999
      }),
      getCapability: () => Effect.succeed("mock-cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/test/workspace", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })

      yield* session.createSession()

      const promptRes = yield* session.sendPrompt("Fallback prompt text on failed ack", undefined, undefined)
      expect(typeof promptRes.inputId).toBe("string")

      // Both methods were called in order: v4 first, then fallback to sendPrompt
      const v4Call = serverCalls.find((c) => c.method === "sendConversationCommandV4")
      const legacyCall = serverCalls.find((c) => c.method === "sendPrompt")

      expect(v4Call).toBeDefined()
      expect(legacyCall).toBeDefined()
      expect((v4Call?.arg as any)?.envelope?.payload?.text).toBe("Fallback prompt text on failed ack")
      expect((legacyCall?.arg as any)?.content).toBe("Fallback prompt text on failed ack")
      expect((legacyCall?.arg as any)?.inputId).toBe(promptRes.inputId)

      yield* session.dispose
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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
  })

  test("sendCompact sends v4 compact command and falls back to legacy compactSession on RpcError", async () => {
    const serverCalls: Array<{ method: string; arg: unknown }> = []
    let v4Behavior: "accept" | "reject-lock" | "rpc-error" = "accept"

    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("Not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          const type = decoded.header[0]
          const id = decoded.header[1] as number
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string
          const arg = Array.isArray(decoded.body) ? decoded.body[0] : undefined

          if (type === MSG.Promise) {
            serverCalls.push({ method, arg })
            if (channel === "project" && method === "saveProject") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { id: "proj-compact" }))
            } else if (channel === "zcode-session" && method === "createSession") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { sessionId: "sess-compact" }))
            } else if (channel === "zcode-agent" && method === "sendConversationCommandV4") {
              if (v4Behavior === "rpc-error") {
                ws.send(encodeRpcMessage([MSG.PromiseError, id, "Method not found"]))
              } else if (v4Behavior === "reject-lock") {
                ws.send(
                  encodeRpcMessage([MSG.PromiseSuccess, id], {
                    status: "rejected",
                    reasonCode: "guard.compactOperationLock",
                    message: "Compact is already running"
                  })
                )
              } else {
                ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { status: "accepted" }))
              }
            } else if (channel === "zcode-agent" && method === "compactSession") {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { response: "ok" }))
            } else {
              ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
            }
          }
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 12345, state: "ready", version: "3.19.0", pid: 999 },
        token: "tok",
        wsPath: "/ws/host"
      }),
      readStatus: Effect.succeed({
        host: "localhost",
        port: server.port ?? 12345,
        state: "ready",
        version: "3.19.0",
        pid: 999
      }),
      getCapability: () => Effect.succeed("mock-cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/test/workspace", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      yield* session.createSession()

      // 1. Happy path: v4 command envelope type="compact"
      const res1 = yield* session.sendCompact({ providerId: "zai", modelId: "glm-5" })
      expect(typeof res1.inputId).toBe("string")
      const v4Call = serverCalls.find(
        (c) => c.method === "sendConversationCommandV4" && (c.arg as any)?.envelope?.type === "compact"
      )
      expect(v4Call).toBeDefined()
      expect((v4Call?.arg as any)?.envelope?.payload?.modelSelection).toEqual({
        providerId: "zai",
        modelId: "glm-5"
      })

      // 2. Ack rejection (e.g. compactOperationLock) fails with SessionError and does not retry legacy
      v4Behavior = "reject-lock"
      const lockErr = yield* Effect.flip(session.sendCompact())
      expect(lockErr._tag).toBe("SessionError")
      expect(serverCalls.some((c) => c.method === "compactSession")).toBe(false)

      // 3. RpcError on v4 falls back to legacy compactSession with instructions
      v4Behavior = "rpc-error"
      const res3 = yield* session.sendCompact(undefined, "keep types")
      expect(typeof res3.inputId).toBe("string")
      const legacyCall = serverCalls.find((c) => c.method === "compactSession")
      expect(legacyCall).toBeDefined()
      expect((legacyCall?.arg as any)?.instructions).toBe("keep types")

      yield* session.dispose
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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
  })

  test("dispose tolerates stopSessionRuntime rejection and skips it before createSession", async () => {
    const serverCalls: string[] = []
    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("Not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          if (decoded.header[0] !== MSG.Promise) return
          const id = decoded.header[1] as number
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string
          serverCalls.push(method)
          if (channel === "project" && method === "saveProject") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { project: { id: "p-stop" } }))
          } else if (channel === "zcode-session" && method === "createSession") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { sessionId: "sess-stop-err" }))
          } else if (channel === "zcode-agent" && method === "stopSessionRuntime") {
            ws.send(encodeRpcMessage([MSG.PromiseError, id, "runtime already stopped"]))
          } else {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
          }
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 0, state: "ready" },
        token: "tok",
        wsPath: "/ws"
      }),
      readStatus: Effect.succeed({ host: "localhost", port: server.port ?? 0, state: "ready" }),
      getCapability: () => Effect.succeed("cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const unattached = yield* factory.create("/test/unattached", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      yield* unattached.dispose
      expect(serverCalls).not.toContain("stopSessionRuntime")

      const attached = yield* factory.create("/test/attached", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      yield* attached.createSession()
      yield* attached.dispose
      // The channel is settled now: a second dispose must not stop again.
      yield* attached.dispose
      expect(serverCalls.filter((method) => method === "stopSessionRuntime").length).toBe(1)
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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
  })

  test("resyncConversation registers frame listener before subscribeConversationV4 and delivers snapshot; no-op after dispose", async () => {
    let framesListenId: number | undefined
    let subscribeCount = 0
    let unsubscribeCount = 0
    const receivedFrames: unknown[] = []
    const order: string[] = []

    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("Not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          const type = decoded.header[0]
          const id = decoded.header[1] as number

          if (type === MSG.EventListen) {
            const eventName = decoded.header[3] as string
            order.push(`listen:${eventName}`)
            if (eventName === "onDynamicConversationFrame") {
              framesListenId = id
            }
            return
          }
          if (type === MSG.EventDispose) {
            if (id === framesListenId) framesListenId = undefined
            return
          }
          if (type !== MSG.Promise) return
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string
          order.push(`call:${method}`)
          if (channel === "project" && method === "saveProject") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { project: { id: "p-resync" } }))
          } else if (channel === "zcode-session" && method === "createSession") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { sessionId: "sess-resync" }))
          } else if (channel === "zcode-agent" && method === "helloConversationV4") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { hello: true }))
          } else if (channel === "zcode-agent" && method === "unsubscribeConversationV4") {
            unsubscribeCount += 1
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
          } else if (channel === "zcode-agent" && method === "subscribeConversationV4") {
            subscribeCount += 1
            // Emit the snapshot DURING subscribeConversationV4 (before PromiseSuccess),
            // matching real daemon behavior: requires EventListen to already be active.
            if (framesListenId !== undefined) {
              ws.send(
                encodeRpcMessage([MSG.EventFire, framesListenId], {
                  topic: "conversation/sess-resync",
                  frame: {
                    topic: "conversation/sess-resync",
                    fromSeq: 0,
                    toSeq: subscribeCount,
                    payload: { kind: "snapshot", snapshot: { seq: subscribeCount, rows: { window: [] } } }
                  }
                })
              )
            }
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { subscribed: true }))
          } else {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
          }
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 0, state: "ready" },
        token: "tok",
        wsPath: "/ws"
      }),
      readStatus: Effect.succeed({ host: "localhost", port: server.port ?? 0, state: "ready" }),
      getCapability: () => Effect.succeed("cap")
    }

    const prog = Effect.gen(function* () {
      const firstFrame = Latch.makeUnsafe()
      const secondFrame = Latch.makeUnsafe()
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/test/resync", {
        onConversationFrame: (payload) =>
          Effect.sync(() => {
            receivedFrames.push(payload)
            if (receivedFrames.length === 1) firstFrame.openUnsafe()
            if (receivedFrames.length === 2) secondFrame.openUnsafe()
          }),
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      yield* session.createSession()
      // createSession forks subscribeConversation detached: wait for the initial snapshot delivery.
      yield* firstFrame.await.pipe(Effect.timeout("2 seconds"))
      expect(subscribeCount).toBe(1)
      expect(receivedFrames).toHaveLength(1)
      expect(order.indexOf("listen:onDynamicConversationFrame")).toBeLessThan(
        order.indexOf("call:subscribeConversationV4")
      )

      // Resync unsubscribes, registers fresh listener before subscribeConversationV4, and receives snapshot 2
      yield* session.resyncConversation
      yield* secondFrame.await.pipe(Effect.timeout("2 seconds"))
      expect(unsubscribeCount).toBe(1)
      expect(subscribeCount).toBe(2)
      expect(receivedFrames).toHaveLength(2)

      // After dispose, resyncConversation is a safe no-op
      yield* session.dispose
      yield* session.resyncConversation
      expect(subscribeCount).toBe(2)
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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
  })

  test("resyncConversation and unsubscribeChild forward remembered ack.subscriptionId to unsubscribeConversationV4", async () => {
    let subSeq = 0
    const unsubCalls: Array<Record<string, unknown>> = []

    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("Not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          const type = decoded.header[0]
          const id = decoded.header[1] as number
          if (type !== MSG.Promise) return
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string
          const arg = ((decoded.body as unknown[])?.[0] ?? {}) as Record<string, unknown>

          if (channel === "project" && method === "saveProject") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { project: { id: "p-subid" } }))
          } else if (channel === "zcode-session" && method === "createSession") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { sessionId: "sess-subid" }))
          } else if (channel === "zcode-agent" && method === "subscribeConversationV4") {
            subSeq += 1
            ws.send(
              encodeRpcMessage([MSG.PromiseSuccess, id], {
                ack: { subscriptionId: `sub_${arg["sessionId"]}_${subSeq}` }
              })
            )
          } else if (channel === "zcode-agent" && method === "unsubscribeConversationV4") {
            unsubCalls.push(arg)
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
          } else {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { hello: true }))
          }
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 0, state: "ready" },
        token: "tok",
        wsPath: "/ws"
      }),
      readStatus: Effect.succeed({ host: "localhost", port: server.port ?? 0, state: "ready" }),
      getCapability: () => Effect.succeed("cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/test/subid", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      yield* session.createSession()
      // Let detached initial subscribe complete before resyncing
      yield* Effect.yieldNow
      yield* session.subscribeChild("child-subid")
      // Concurrent resyncs serialize and pass the prior ack.subscriptionId cleanly
      yield* Effect.all([session.resyncConversation, session.resyncConversation], { concurrency: 2 })
      yield* session.unsubscribeChild("child-subid")
      yield* session.dispose
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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

    expect(unsubCalls.map((c) => [c["sessionId"], c["subscriptionId"]])).toEqual([
      ["sess-subid", "sub_sess-subid_1"],
      ["sess-subid", "sub_sess-subid_3"],
      ["child-subid", "sub_child-subid_2"]
    ])
  })

  test("resyncConversation reconnects once when preflight fails without double-subscribing", async () => {
    let connections = 0
    let subscribeCount = 0
    let dropOnSecondHello = false

    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("Not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          connections += 1
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          if (decoded.header[0] !== MSG.Promise) return
          const id = decoded.header[1] as number
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string
          if (channel === "project" && method === "saveProject") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { project: { id: "p-reconn" } }))
          } else if (channel === "zcode-session" && method === "createSession") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { sessionId: "sess-reconn" }))
          } else if (channel === "zcode-agent" && method === "helloConversationV4") {
            if (dropOnSecondHello) {
              dropOnSecondHello = false
              ws.close()
              return
            }
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { hello: true }))
          } else if (channel === "zcode-agent" && method === "subscribeConversationV4") {
            subscribeCount += 1
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { subscribed: true }))
          } else {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
          }
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 0, state: "ready" },
        token: "tok",
        wsPath: "/ws"
      }),
      readStatus: Effect.succeed({ host: "localhost", port: server.port ?? 0, state: "ready" }),
      getCapability: () => Effect.succeed("cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/test/resync-reconn", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      yield* session.createSession()
      expect(connections).toBe(1)
      expect(subscribeCount).toBe(1)

      // Next preflight fails (socket drops mid-hello): reconnects and replayAfterReconnect subscribes once
      dropOnSecondHello = true
      yield* session.resyncConversation
      expect(connections).toBe(2)
      expect(subscribeCount).toBe(2)
      yield* session.dispose
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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
  })

  test("resumeSession calls zcode-session.resumeSession, subscribes conversation, and avoids re-asserting MCP when already minted", async () => {
    const rpcCalls: Array<{ channel: string; method: string; arg: unknown }> = []
    let lifecycleState: { state: string; generation: number } = { state: "unloaded", generation: 1 }

    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("Not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, msg) {
          const raw = typeof msg === "string" ? Buffer.from(msg) : new Uint8Array(msg)
          const decoded = decodeRpcMessage(raw)
          if (decoded.header[0] !== MSG.Promise) return
          const id = decoded.header[1] as number
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string
          const arg = Array.isArray(decoded.body) ? decoded.body[0] : undefined
          rpcCalls.push({ channel, method, arg })

          if (channel === "project" && method === "saveProject") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { project: { id: "proj-resume" } }))
          } else if (channel === "zcode-agent" && method === "getSessionLifecycle") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], lifecycleState))
          } else if (channel === "zcode-session" && method === "resumeSession") {
            // Simulates resuming an unloaded runtime: mints generation 2
            lifecycleState = { state: "ready", generation: 2 }
            ws.send(
              encodeRpcMessage([MSG.PromiseSuccess, id], {
                sessionId: "sess_resumed_1",
                session: { sessionId: "sess_resumed_1", mode: "build" },
                settings: {
                  model: {
                    current: { ref: { providerId: "zai", modelId: "GLM-5.3" } },
                    available: [{ ref: { providerId: "zai", modelId: "GLM-5.3" }, label: "GLM 5.3" }]
                  }
                }
              })
            )
          } else if (channel === "zcode-agent" && method === "subscribeConversationV4") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { subscribed: true }))
          } else if (channel === "zcode-agent" && method === "sendPrompt") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { inputId: "inp-resumed" }))
          } else {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
          }
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 0, state: "ready" },
        token: "tok",
        wsPath: "/ws"
      }),
      readStatus: Effect.succeed({ host: "localhost", port: server.port ?? 0, state: "ready" }),
      getCapability: () => Effect.succeed("cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/test/resume", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: () => Effect.void,
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      const resumed = yield* session.resumeSession("sess_resumed_1", [
        { type: "http", name: "t3-code", url: "http://127.0.0.1:51234" }
      ])
      expect(resumed.daemonSessionId).toBe("sess_resumed_1")
      expect(resumed.currentMode).toBe("build")
      expect(resumed.models).toHaveLength(1)
      expect(yield* session.getDaemonSessionId).toBe("sess_resumed_1")

      // Next sendPrompt should not stop/re-resume because resumeSession already minted generation 2
      const promptRes = yield* session.sendPrompt("follow-up")
      expect(promptRes.inputId.length).toBeGreaterThan(0)
      expect(rpcCalls.some((c) => c.channel === "zcode-agent" && c.method === "sendConversationCommandV4")).toBe(true)

      const resumeCalls = rpcCalls.filter((c) => c.channel === "zcode-session" && c.method === "resumeSession")
      expect(resumeCalls).toHaveLength(1)
      expect(resumeCalls[0]?.arg).toMatchObject({
        sessionId: "sess_resumed_1",
        workspacePath: "/test/resume",
        workspaceIdentity: "/test/resume"
      })
      expect(rpcCalls.some((c) => c.method === "createSession")).toBe(false)
      expect(rpcCalls.some((c) => c.channel === "project" && c.method === "saveProject")).toBe(false)
      expect(rpcCalls.some((c) => c.method === "stopSessionRuntime")).toBe(false)
      expect(
        rpcCalls.some(
          (c) =>
            c.channel === "zcode-agent" &&
            c.method === "subscribeConversationV4" &&
            (c.arg as { sessionId?: string }).sessionId === "sess_resumed_1"
        )
      ).toBe(true)

      yield* session.dispose
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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
  })

  test("resyncConversation reports unloaded/faulted lifecycle when runtime stopped silently", async () => {
    let lifecycleState = "ready"
    const lifecycleEvents: unknown[] = []

    const server = Bun.serve({
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return
        return new Response("not found", { status: 404 })
      },
      websocket: {
        open(ws) {
          ws.send(encodeRpcMessage([MSG.Initialize]))
        },
        message(ws, message) {
          const raw = typeof message === "string" ? Buffer.from(message) : new Uint8Array(message)
          const decoded = decodeRpcMessage(raw)
          if (decoded.header[0] !== MSG.Promise) return
          const id = decoded.header[1] as number
          const channel = decoded.header[2] as string
          const method = decoded.header[3] as string
          if (channel === "project" && (method === "findProject" || method === "saveProject")) {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { project: { id: "p-life", path: "/test/life" } }))
            return
          }
          if (channel === "zcode-session" && method === "createSession") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { sessionId: "sess-life" }))
            return
          }
          if (channel === "zcode-agent" && method === "getSessionLifecycle") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { state: lifecycleState, generation: 1 }))
            return
          }
          if (channel === "zcode-agent" && method === "subscribeConversationV4") {
            ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], { ok: true }))
            return
          }
          ws.send(encodeRpcMessage([MSG.PromiseSuccess, id], {}))
        }
      }
    })

    const mockDaemon: Daemon["Service"] = {
      connect: Effect.succeed({
        status: { host: "localhost", port: server.port ?? 0, state: "ready" },
        token: "tok",
        wsPath: "/ws"
      }),
      readStatus: Effect.succeed({ host: "localhost", port: server.port ?? 0, state: "ready" }),
      getCapability: () => Effect.succeed("cap")
    }

    const prog = Effect.gen(function* () {
      const factory = yield* ServeSessionFactory
      const session = yield* factory.create("/test/life", {
        onConversationFrame: () => Effect.void,
        onChildFrame: () => Effect.void,
        onLifecycle: (p) =>
          Effect.sync(() => {
            lifecycleEvents.push(p)
          }),
        onRequest: () => Effect.succeed(undefined),
        onClosed: () => Effect.void
      })
      yield* session.createSession()
      lifecycleState = "unloaded"
      yield* session.resyncConversation
      expect(lifecycleEvents).toEqual([{ state: "unloaded" }])
      yield* session.dispose
    }).pipe(
      Effect.provide(ServeSessionFactory.layerNoDeps),
      Effect.provide(Layer.succeed(Daemon, mockDaemon)),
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
  })
})
