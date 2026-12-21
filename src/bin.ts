#!/usr/bin/env bun
/**
 * zcode-serve-acp — ACP over stdio. Attach a coding-agent client (t3code
 * Local ACP command) to the `zcode serve` daemon. The daemon owns ZCode
 * credentials; this process never reads them.
 *
 * Wire: newline-delimited JSON-RPC on stdin/stdout. Logs go to stderr only
 * (ZCODE_SERVE_ACP_DEBUG=1 for verbose; ZCODE_SERVE_ACP_DUMP=1 dumps the
 * first conversation frame). BunRuntime.runMain installs SIGINT/SIGTERM and
 * interrupts running fibers — the pre-rewrite bridge had no signal handling.
 */
import * as BunFileSystem from "@effect/platform-bun/BunFileSystem"
import * as BunRuntime from "@effect/platform-bun/BunRuntime"
import * as BunSocket from "@effect/platform-bun/BunSocket"
import * as BunStdio from "@effect/platform-bun/BunStdio"
import { Effect, Layer, Stream } from "effect"
import { FetchHttpClient } from "effect/http"
import { Stdio } from "effect/Stdio"
import { FileSystem } from "effect/FileSystem"
import type { PlatformError } from "effect/PlatformError"
import { AcpServer } from "./acp/server.ts"
import { makeTransport, runInboundLoop } from "./acp/transport.ts"
import { notification } from "./jsonrpc.ts"
import { Log } from "./log.ts"
import { fallbackModels } from "./models.ts"
import { BridgeExit } from "./serve/bridge.ts"
import { Daemon } from "./serve/daemon.ts"
import { DeadStreamProbe } from "./serve/deadstream.ts"
import { SessionRecovery } from "./serve/recovery.ts"
import { ServeSessionFactory } from "./serve/session.ts"
import { BunSqlite } from "./serve/sqlite-bun.ts"

const PlatformLayer = Layer.mergeAll(
  Log.layerFromEnv,
  FetchHttpClient.layer,
  BunFileSystem.layer,
  BunSocket.layerWebSocketConstructor,
  BunStdio.layer,
  BunSqlite.layer
)

const Main = Effect.gen(function* () {
  const stdio = yield* Stdio
  const sessions = yield* ServeSessionFactory
  const log = yield* Log
  const fs = yield* FileSystem
  const recovery = yield* SessionRecovery
  const deadStreamProbe = yield* DeadStreamProbe

  // One serialized writer for every outbound frame, plus the pending map for
  // client→server requests we send (permission/elicitation asks). No timeout:
  // every clientRequest waits on a human (reading a plan or reviewing a tool
  // call). A 600s deadline silently auto-denied ExitPlanMode (2026-12-21
  // sess_f5af1d89) and auto-allowed permission prompts.
  const transport = makeTransport({
    write: (line) => Stream.fromIterable([line]).pipe(Stream.run(stdio.stdout())),
    log
  })

  const acp = AcpServer.make({
    sessions,
    log,
    recovery,
    deadStreamProbe,
    emitNotification: (method, params) => transport.writeLine(notification(method, params)),
    clientRequest: transport.clientRequest,
    fallbackModels: fallbackModels.pipe(Effect.provideService(FileSystem, fs)),
    fs
  })

  // Concurrent per-line dispatch: a Turn in flight must not block
  // `session/cancel` or the Client's answer to a permission ask (transport.ts).
  // Ensuring `disposeAll` tears down remaining sessions (and stops their
  // Daemon runtimes) even when the Client closes stdin or signals exit without
  // sending `session/close` or `session/unload`.
  yield* runInboundLoop({ stdin: stdio.stdin, transport, log, handle: acp.handle }).pipe(
    Effect.ensuring(acp.disposeAll)
  )
})

const AppLayer = Layer.mergeAll(
  ServeSessionFactory.layerNoDeps,
  SessionRecovery.layerNoDeps,
  DeadStreamProbe.layerNoDeps
).pipe(Layer.provide(Daemon.layer), Layer.provide(BridgeExit.layer), Layer.provide(PlatformLayer))

const program: Effect.Effect<void, PlatformError, never> = Effect.provide(
  Main,
  Layer.merge(AppLayer, PlatformLayer) as Layer.Layer<
    Stdio | ServeSessionFactory | Log | FileSystem | SessionRecovery | DeadStreamProbe
  >
)

BunRuntime.runMain(program)
