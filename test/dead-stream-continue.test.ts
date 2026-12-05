import { describe, expect, test } from "bun:test"
import { Effect, Fiber } from "effect"
import { AcpServer } from "../src/acp/server.ts"
import { Log } from "../src/log.ts"
import { RecoveryError } from "../src/errors.ts"
import type { DeadStreamCut, DeadStreamProbe } from "../src/serve/deadstream.ts"
import { ServeSessionFactory, type AvailableModel, type ServeSession } from "../src/serve/session.ts"

/**
 * The dead-stream continuation loop (src/acp/server.ts `onTurnComplete`):
 * a daemon Turn that ends with the last assistant message persisted
 * `finish: "other"` gets one more daemon Turn under the SAME session/prompt,
 * at most AUTO_CONTINUE_CAP times, and the Client sees one streamed answer.
 */

const mockLog: Log["Service"] = {
  debug: () => Effect.void,
  warn: () => Effect.void,
  debugSync: () => {},
  warnSync: () => {}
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

const CUT: DeadStreamCut = { messageId: "msg_cut", finish: "other", textLength: 519 }

/** Probe answers consumed in order; "error" fails typed once. */
type ProbeAnswer = DeadStreamCut | undefined | "error"

const fakeProbe = (answers: ProbeAnswer[]): DeadStreamProbe["Service"] =>
  ({
    probeTurn: () => {
      const next = answers.shift()
      if (next === "error") return Effect.fail(new RecoveryError({ sessionId: "x", message: "store locked" }))
      return Effect.succeed(next)
    }
  }) as unknown as DeadStreamProbe["Service"]

const completedFrame = (): unknown => ({
  payload: {
    kind: "deltas",
    deltas: [{ op: "row.upserted", row: { rowId: 0, kind: "turnHeader", state: "completedSuccess" } }]
  }
})

const runningFrame = (): unknown => ({
  payload: {
    kind: "deltas",
    deltas: [{ op: "row.upserted", row: { rowId: 0, kind: "turnHeader", state: "running" } }]
  }
})

interface RecordedPrompt {
  readonly text: string
  readonly attachments: unknown
}

const wait = (ms: number) => new Promise((r) => setTimeout(r, ms))

/** The captured onConversationFrame, asserted present so each call sites reads flat. */
const emit = (handlers: Record<string, ((payload: unknown) => Effect.Effect<void>) | undefined>, payload: unknown) => {
  const handler = handlers.onConversationFrame
  if (handler === undefined) throw new Error("frame handler not captured")
  return Effect.runPromise(handler(payload))
}

const makeServer = (probe: DeadStreamProbe["Service"] | undefined) => {
  const handlers: Record<string, (payload: unknown) => Effect.Effect<void>> = {}
  const prompts: RecordedPrompt[] = []
  const session = {
    createSession: () =>
      Effect.succeed({
        models: sampleModels,
        currentModel: "zai-provider/GLM-5.3",
        skills: [],
        currentMode: "default"
      }),
    getDaemonSessionId: Effect.succeed("daemon-sess-dead-stream"),
    sendPrompt: (text: string, _modelSelection: unknown, attachments: unknown) =>
      Effect.sync(() => {
        prompts.push({ text, attachments })
        return { inputId: `inp-${prompts.length}` }
      }),
    setMode: () => Effect.void,
    sendCommand: () => Effect.void,
    dispose: Effect.void
  } as unknown as ServeSession

  const server = AcpServer.make({
    sessions: {
      create: (_cwd: string, h: Record<string, (payload: unknown) => Effect.Effect<void>>) => {
        Object.assign(handlers, h)
        return Effect.succeed(session)
      }
    } as unknown as ServeSessionFactory["Service"],
    log: mockLog,
    ...(probe !== undefined ? { deadStreamProbe: probe } : {}),
    emitNotification: () => Effect.void,
    clientRequest: () => Effect.die("unused"),
    fallbackModels: Effect.succeed(sampleModels)
  })
  return { server, handlers, prompts }
}

const startPrompt = async (server: AcpServer["Service"], sessionId: string) =>
  Effect.runPromise(
    Effect.forkDetach(server.handle("session/prompt", { sessionId, prompt: [{ type: "text", text: "ตอบคำถามนี้" }] }))
  )

describe("dead-stream auto-continuation", () => {
  test("a cut turn is continued under the same prompt, then ends clean", async () => {
    const { server, handlers, prompts } = makeServer(fakeProbe([CUT, undefined]))
    await Effect.runPromise(server.handle("session/new", { sessionId: "s1" }))
    const fiber = await startPrompt(server, "s1")
    await wait(20)

    await emit(handlers, completedFrame())
    await wait(30) // the detached continuation fork

    expect(prompts.length).toBe(2)
    expect(prompts[1]!.text).toContain("Resume directly")
    expect(prompts[1]!.attachments).toBeUndefined()

    // The continuation daemon Turn shows life, then completes clean.
    await emit(handlers, runningFrame())
    await emit(handlers, completedFrame())
    await wait(30)

    const result = (await Effect.runPromise(Fiber.join(fiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")
    expect(prompts.length).toBe(2)
  })

  test("a provider that keeps cutting stops at the cap and the turn ends", async () => {
    const { server, handlers, prompts } = makeServer(fakeProbe([CUT, CUT, CUT, CUT, CUT, CUT]))
    await Effect.runPromise(server.handle("session/new", { sessionId: "s2" }))
    const fiber = await startPrompt(server, "s2")
    await wait(20)

    // Rounds 1-3: completion → fork → the continuation Turn's running header
    // clears the in-flight guard. Round 4's completion hits the cap.
    await emit(handlers, completedFrame())
    await wait(30)
    await emit(handlers, runningFrame())
    await emit(handlers, completedFrame())
    await wait(30)
    await emit(handlers, runningFrame())
    await emit(handlers, completedFrame())
    await wait(30)
    await emit(handlers, runningFrame())
    await emit(handlers, completedFrame())
    await wait(30)

    const result = (await Effect.runPromise(Fiber.join(fiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")
    // original + AUTO_CONTINUE_CAP continuations, no more
    expect(prompts.length).toBe(4)
  })

  test("a clean finish never continues", async () => {
    const { server, handlers, prompts } = makeServer(fakeProbe([undefined]))
    await Effect.runPromise(server.handle("session/new", { sessionId: "s3" }))
    const fiber = await startPrompt(server, "s3")
    await wait(20)
    await emit(handlers, completedFrame())
    await wait(30)
    const result = (await Effect.runPromise(Fiber.join(fiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")
    expect(prompts.length).toBe(1)
  })

  test("a probe failure ends the turn instead of continuing", async () => {
    const { server, handlers, prompts } = makeServer(fakeProbe(["error"]))
    await Effect.runPromise(server.handle("session/new", { sessionId: "s4" }))
    const fiber = await startPrompt(server, "s4")
    await wait(20)
    await emit(handlers, completedFrame())
    await wait(30)
    const result = (await Effect.runPromise(Fiber.join(fiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")
    expect(prompts.length).toBe(1)
  })

  test("without the probe configured the turn ends as before", async () => {
    const { server, handlers, prompts } = makeServer(undefined)
    await Effect.runPromise(server.handle("session/new", { sessionId: "s5" }))
    const fiber = await startPrompt(server, "s5")
    await wait(20)
    await emit(handlers, completedFrame())
    await wait(30)
    const result = (await Effect.runPromise(Fiber.join(fiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")
    expect(prompts.length).toBe(1)
  })

  test("a duplicate turn-complete frame during the send gap neither re-forks nor ends early", async () => {
    const { server, handlers, prompts } = makeServer(fakeProbe([CUT, undefined]))
    await Effect.runPromise(server.handle("session/new", { sessionId: "s6" }))
    const fiber = await startPrompt(server, "s6")
    await wait(20)

    await emit(handlers, completedFrame())
    await wait(30)
    expect(prompts.length).toBe(1 + 1) // original + exactly one continuation

    // A re-delivered completion of the OLD turn lands while the continuation
    // is in flight: no second fork, no premature end.
    await emit(handlers, completedFrame())
    await wait(30)
    expect(prompts.length).toBe(2)

    await emit(handlers, runningFrame())
    await emit(handlers, completedFrame())
    await wait(30)
    const result = (await Effect.runPromise(Fiber.join(fiber))) as { stopReason: string }
    expect(result.stopReason).toBe("end_turn")
    expect(prompts.length).toBe(2)
  })
})
