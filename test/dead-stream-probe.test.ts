import { afterEach, beforeEach, describe, expect, test } from "bun:test"
import { Database } from "bun:sqlite"
import * as BunFileSystem from "@effect/platform-bun/BunFileSystem"
import { Cause, Effect, Exit, Layer, Option } from "effect"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"
import { RecoveryError } from "../src/errors.ts"
import { DeadStreamProbe } from "../src/serve/deadstream.ts"
import { BunSqlite } from "../src/serve/sqlite-bun.ts"

/**
 * The daemon's `message`/`part` tables as the live store has them (runtime
 * 4.0.0 — see the provenance block in src/serve/deadstream.ts), on a real
 * temp database.
 */
const STORE_DDL = `
  PRAGMA journal_mode = WAL;
  CREATE TABLE message (
    id text primary key,
    session_id text not null,
    time_created integer not null,
    time_updated integer not null,
    data text not null,
    sequence integer
  );
  CREATE TABLE part (
    id text primary key,
    message_id text not null references message(id) on delete cascade,
    session_id text not null,
    time_created integer not null,
    time_updated integer not null,
    data text not null,
    sequence integer
  );
`

const SESSION = "sess_dead_stream_target"
const T0 = 1_795_000_000_000

/** The error a failed Exit carries (its cause is a Cause, not the error itself). */
const errorOf = (exit: Exit.Exit<unknown, unknown>): unknown =>
  Exit.isFailure(exit) ? Option.getOrUndefined(Cause.findErrorOption(exit.cause)) : undefined

/** A stored assistant message in the daemon's compact-JSON shape. */
const assistantMessage = (fields: {
  finish: string
  completed?: number
  role?: string
  extra?: Record<string, unknown>
}): string =>
  JSON.stringify({
    role: fields.role ?? "assistant",
    time: { created: T0, ...(fields.completed !== undefined ? { completed: fields.completed } : {}) },
    parentID: "msg_user_1",
    modelId: "GLM-5.3-Flash",
    tokens: { total: 0, input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
    finish: fields.finish,
    ...fields.extra
  })

const textPart = (text: string): string => JSON.stringify({ type: "text", text })

const insertMessage = (
  db: Database,
  fields: { id: string; sessionId?: string; data: string; timeCreated?: number }
): void => {
  db.run(`INSERT INTO message (id, session_id, time_created, time_updated, data, sequence) VALUES (?, ?, ?, ?, ?, ?)`, [
    fields.id,
    fields.sessionId ?? SESSION,
    fields.timeCreated ?? T0,
    fields.timeCreated ?? T0,
    fields.data,
    1
  ])
}

const insertPart = (db: Database, fields: { id: string; messageId: string; data: string; sequence?: number }): void => {
  db.run(
    `INSERT INTO part (id, message_id, session_id, time_created, time_updated, data, sequence) VALUES (?, ?, ?, ?, ?, ?, ?)`,
    [fields.id, fields.messageId, SESSION, T0, T0, fields.data, fields.sequence ?? 0]
  )
}

describe("DeadStreamProbe service", () => {
  let tmpDir: string
  let dbPath: string

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "zcode-deadstream-test-"))
    dbPath = path.join(tmpDir, "db.sqlite")
    const db = new Database(dbPath)
    db.run(STORE_DDL)
    db.close()
  })

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true })
  })

  const probeWith = (target: string) =>
    Effect.gen(function* () {
      const probe = yield* DeadStreamProbe
      return yield* probe.probeTurn(SESSION)
    }).pipe(
      Effect.provide(DeadStreamProbe.make({ dbPath: () => target })),
      Effect.provide(Layer.mergeAll(BunSqlite.layer, BunFileSystem.layer))
    )

  test("a stop finish is not a cut", async () => {
    const db = new Database(dbPath)
    insertMessage(db, { id: "msg_a1", data: assistantMessage({ finish: "stop", completed: T0 + 1000 }) })
    db.close()
    expect(await Effect.runPromise(probeWith(dbPath))).toBeUndefined()
  })

  test("finish other with a completed step is the cut, with the last text part's length", async () => {
    const db = new Database(dbPath)
    insertMessage(db, { id: "msg_a1", data: assistantMessage({ finish: "other", completed: T0 + 61_000 }) })
    insertPart(db, { id: "part_t0", messageId: "msg_a1", data: textPart("สวัสดี") })
    insertPart(db, { id: "part_t1", messageId: "msg_a1", data: textPart("ตอบกลางทางที่ถูกตัด"), sequence: 1 })
    db.close()
    const result = await Effect.runPromise(probeWith(dbPath))
    expect(result).toBeDefined()
    expect(result!.messageId).toBe("msg_a1")
    expect(result!.finish).toBe("other")
    expect(result!.textLength).toBe("ตอบกลางทางที่ถูกตัด".length)
  })

  test("a streaming (uncompleted) message and tool-calls finishes are not cuts", async () => {
    const db = new Database(dbPath)
    insertMessage(db, { id: "msg_a0", data: assistantMessage({ finish: "other" }) }) // not completed
    insertMessage(db, {
      id: "msg_a1",
      data: assistantMessage({ finish: "tool-calls", completed: T0 + 500 }),
      timeCreated: T0 + 500
    })
    db.close()
    expect(await Effect.runPromise(probeWith(dbPath))).toBeUndefined()
  })

  test("the newest assistant message decides; other sessions are invisible", async () => {
    const db = new Database(dbPath)
    insertMessage(db, {
      id: "msg_old_cut",
      data: assistantMessage({ finish: "other", completed: T0 + 100 }),
      timeCreated: T0 + 100
    })
    insertMessage(db, {
      id: "msg_new_stop",
      data: assistantMessage({ finish: "stop", completed: T0 + 2000 }),
      timeCreated: T0 + 2000
    })
    insertMessage(db, {
      id: "msg_other_session",
      sessionId: "sess_other",
      data: assistantMessage({ finish: "other", completed: T0 + 5000 }),
      timeCreated: T0 + 5000
    })
    db.close()
    expect(await Effect.runPromise(probeWith(dbPath))).toBeUndefined()
  })

  test("a malformed data document is skipped, not fatal", async () => {
    const db = new Database(dbPath)
    insertMessage(db, { id: "msg_bad", data: "{not json" })
    insertMessage(db, {
      id: "msg_ok",
      data: assistantMessage({ finish: "other", completed: T0 + 100 }),
      timeCreated: T0 + 100
    })
    db.close()
    const result = await Effect.runPromise(probeWith(dbPath))
    expect(result).toBeDefined()
    expect(result!.messageId).toBe("msg_ok")
  })

  test("no assistant messages → no cut", async () => {
    expect(await Effect.runPromise(probeWith(dbPath))).toBeUndefined()
  })

  test("missing store file fails typed with RecoveryError", async () => {
    const exit = await Effect.runPromiseExit(probeWith(path.join(tmpDir, "absent.sqlite")))
    expect(Exit.isFailure(exit)).toBe(true)
    const error = errorOf(exit)
    expect((error as RecoveryError)._tag).toBe("RecoveryError")
  })

  test("an unreadable store file surfaces the driver error as RecoveryError", async () => {
    const garbage = path.join(tmpDir, "garbage.sqlite")
    fs.writeFileSync(garbage, "this is not a database\n")
    const exit = await Effect.runPromiseExit(probeWith(garbage))
    expect(Exit.isFailure(exit)).toBe(true)
    const error = errorOf(exit)
    expect((error as RecoveryError)._tag).toBe("RecoveryError")
    expect((error as RecoveryError).message).toContain(garbage)
  })

  test("empty session id short-circuits", async () => {
    const probe = await Effect.runPromise(
      DeadStreamProbe.pipe(
        Effect.provide(DeadStreamProbe.make({ dbPath: () => dbPath })),
        Effect.provide(Layer.mergeAll(BunSqlite.layer, BunFileSystem.layer))
      )
    )
    expect(await Effect.runPromise(probe.probeTurn("  "))).toBeUndefined()
  })

  test("layerNoDeps resolves the store under ZCODE_DATA_BASE_DIR", async () => {
    const dataDir = path.join(tmpDir, "dataroot")
    const store = path.join(dataDir, ".zcode", "cli", "db", "db.sqlite")
    fs.mkdirSync(path.dirname(store), { recursive: true })
    fs.copyFileSync(dbPath, store)
    const previous = process.env["ZCODE_DATA_BASE_DIR"]
    process.env["ZCODE_DATA_BASE_DIR"] = dataDir
    try {
      const probe = await Effect.runPromise(
        DeadStreamProbe.pipe(
          Effect.provide(DeadStreamProbe.layerNoDeps),
          Effect.provide(Layer.mergeAll(BunSqlite.layer, BunFileSystem.layer))
        )
      )
      const db = new Database(store)
      insertMessage(db, { id: "msg_env", data: assistantMessage({ finish: "other", completed: T0 + 10 }) })
      db.close()
      const result = await Effect.runPromise(probe.probeTurn(SESSION))
      expect(result).toBeDefined()
      expect(result!.messageId).toBe("msg_env")
    } finally {
      if (previous === undefined) delete process.env["ZCODE_DATA_BASE_DIR"]
      else process.env["ZCODE_DATA_BASE_DIR"] = previous
    }
  })
})
