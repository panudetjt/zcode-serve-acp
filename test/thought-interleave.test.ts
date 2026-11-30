/**
 * Regression loop for the "ตอบสั้น ๆ" shredded-message bug (live incident:
 * T3 thread 50c34098, 30 พ.ย. 2026).
 *
 * Wire pattern observed live: the model streams reasoning deltas INTERLEAVED
 * between assistant-text deltas of the same step (row.upserted carries the
 * accumulated text each time). The translator relayed every reasoning suffix
 * as `agent_thought_chunk` immediately, and the Client's adapter closes the
 * streaming assistant segment on every thought chunk — so an 845-char message
 * arrived as ~60 one-line fragments.
 *
 * Contract under test: while an assistant row is actively streaming (has
 * produced a suffix since its last settle), reasoning suffixes must be
 * deferred and flushed at the assistant settle boundary — never between two
 * message chunks of that row. Reasoning that completes BEFORE the assistant
 * starts (the normal pre-text thinking) still streams live.
 */
import { describe, expect, it } from "bun:test"
import { FrameTranslator, type AcpUpdate } from "../src/translate/translator.ts"

const CONV = "conversation/SESSION_ID"

function frameOf(deltas: unknown[]): unknown {
  return {
    wireVersion: 3,
    kind: "complete",
    deliveryKind: "online",
    topic: CONV,
    payload: { kind: "deltas", deltas }
  }
}

function row(op: string, rowId: number, kind: string, text: string, state: string): unknown {
  return {
    op,
    row: {
      rowId,
      turnId: "msg_t1",
      entityId: "msg_a1",
      productTurnId: "msg_t1",
      visibility: "visible",
      createdAt: 1796000000000,
      createdAtSeq: 2,
      kind,
      text,
      state
    }
  }
}

function kindsOf(updates: AcpUpdate[]): string[] {
  return updates.map((u) => u.sessionUpdate)
}

describe("interleaved reasoning vs streaming assistant text", () => {
  it("never emits a thought chunk between message chunks of a streaming assistant row", () => {
    const t = new FrameTranslator(() => {})
    t.startTurn()

    // GLM-style interleave: A → R → A → R → A, then the assistant settles.
    const updates: AcpUpdate[] = []
    updates.push(...t.fold(frameOf([row("row.appended", 10, "assistantText", "", "streaming")])).updates)
    updates.push(...t.fold(frameOf([row("row.upserted", 10, "assistantText", "ตรวจแล้ว — โค้ด", "streaming")])).updates)
    updates.push(...t.fold(frameOf([row("row.appended", 11, "reasoning", "", "streaming")])).updates)
    updates.push(...t.fold(frameOf([row("row.upserted", 11, "reasoning", "โค้ดฝั่งเราถูกต้อง", "streaming")])).updates)
    updates.push(
      ...t.fold(frameOf([row("row.upserted", 10, "assistantText", "ตรวจแล้ว — โค้ด ฝั่งเราครบ", "streaming")])).updates
    )
    updates.push(
      ...t.fold(frameOf([row("row.upserted", 11, "reasoning", "โค้ดฝั่งเราถูกต้อง ต้องอธิบายให้ user", "streaming")]))
        .updates
    )
    updates.push(
      ...t.fold(
        frameOf([row("row.upserted", 10, "assistantText", "ตรวจแล้ว — โค้ด ฝั่งเราครบ ไม่ต้องแก้", "streaming")])
      ).updates
    )
    // settle
    const settle = t.fold(
      frameOf([row("row.upserted", 10, "assistantText", "ตรวจแล้ว — โค้ด ฝั่งเราครบ ไม่ต้องแก้", "complete")])
    )
    updates.push(...settle.updates)

    // The user-visible symptom, asserted at the bridge boundary: within the
    // streamed message, no agent_thought_chunk may sit between two
    // agent_message_chunk updates of the same assistant row.
    const messageIdx: number[] = []
    const thoughtIdx: number[] = []
    updates.forEach((u, i) => {
      if (u.sessionUpdate === "agent_message_chunk") messageIdx.push(i)
      if (u.sessionUpdate === "agent_thought_chunk") thoughtIdx.push(i)
    })
    expect(messageIdx.length).toBeGreaterThan(2)
    const firstMessage = Math.min(...messageIdx)
    const lastMessage = Math.max(...messageIdx)
    for (const ti of thoughtIdx) {
      expect(ti < firstMessage || ti > lastMessage).toBe(true)
    }

    // The message text itself still streams live (chunk per delta, in order).
    const messageText = updates
      .filter((u) => u.sessionUpdate === "agent_message_chunk")
      .map((u) => (u.content as { text: string }).text)
      .join("")
    expect(messageText).toBe("ตรวจแล้ว — โค้ด ฝั่งเราครบ ไม่ต้องแก้")

    // And the reasoning still arrives in full (deferred, then flushed at settle).
    const thoughtText = updates
      .filter((u) => u.sessionUpdate === "agent_thought_chunk")
      .map((u) => (u.content as { text: string }).text)
      .join("")
    expect(thoughtText).toBe("โค้ดฝั่งเราถูกต้อง ต้องอธิบายให้ user")

    // The settle flush must actually carry the deferred reasoning.
    expect(settle.updates.some((u) => u.sessionUpdate === "agent_thought_chunk")).toBe(true)
  })

  it("keeps the same guarantee when text streams as row.delta instead of upserts", () => {
    const t = new FrameTranslator(() => {})
    t.startTurn()

    const delta = (rowId: number, path: string, append: string) => ({
      op: "row.delta",
      rowId,
      path,
      append
    })
    const updates: AcpUpdate[] = []
    // Seed the row kinds, then stream text deltas with reasoning upserts between.
    updates.push(...t.fold(frameOf([row("row.appended", 30, "assistantText", "", "streaming")])).updates)
    updates.push(...t.fold(frameOf([row("row.appended", 31, "reasoning", "", "streaming")])).updates)
    updates.push(...t.fold(frameOf([delta(30, "text", "หัวข้อ")])).updates)
    updates.push(...t.fold(frameOf([row("row.upserted", 31, "reasoning", "คิดสั้น ๆ", "streaming")])).updates)
    updates.push(...t.fold(frameOf([delta(30, "text", "สรุป")])).updates)
    updates.push(...t.fold(frameOf([row("row.upserted", 30, "assistantText", "หัวข้อสรุป", "complete")])).updates)

    const messageIdx: number[] = []
    const thoughtIdx: number[] = []
    updates.forEach((u, i) => {
      if (u.sessionUpdate === "agent_message_chunk") messageIdx.push(i)
      if (u.sessionUpdate === "agent_thought_chunk") thoughtIdx.push(i)
    })
    expect(messageIdx.length).toBeGreaterThan(1)
    for (const ti of thoughtIdx) {
      expect(ti < Math.min(...messageIdx) || ti > Math.max(...messageIdx)).toBe(true)
    }
    const messageText = updates
      .filter((u) => u.sessionUpdate === "agent_message_chunk")
      .map((u) => (u.content as { text: string }).text)
      .join("")
    expect(messageText).toBe("หัวข้อสรุป")
    const thoughtText = updates
      .filter((u) => u.sessionUpdate === "agent_thought_chunk")
      .map((u) => (u.content as { text: string }).text)
      .join("")
    expect(thoughtText).toBe("คิดสั้น ๆ")
  })

  it("still streams reasoning live when it completes before the assistant starts", () => {
    const t = new FrameTranslator(() => {})
    t.startTurn()

    const updates: AcpUpdate[] = []
    updates.push(...t.fold(frameOf([row("row.appended", 20, "reasoning", "", "streaming")])).updates)
    updates.push(...t.fold(frameOf([row("row.upserted", 20, "reasoning", "วางแผนก่อน", "streaming")])).updates)
    updates.push(...t.fold(frameOf([row("row.upserted", 20, "reasoning", "วางแผนก่อน แล้วตอบ", "complete")])).updates)
    updates.push(...t.fold(frameOf([row("row.appended", 21, "assistantText", "", "streaming")])).updates)
    updates.push(...t.fold(frameOf([row("row.upserted", 21, "assistantText", "คำตอบ", "streaming")])).updates)

    // Live thinking before the answer: the thought chunk must already be out
    // before the first message chunk — no deferral in this shape.
    const firstThought = kindsOf(updates).indexOf("agent_thought_chunk")
    const firstMessage = kindsOf(updates).indexOf("agent_message_chunk")
    expect(firstThought).toBeGreaterThanOrEqual(0)
    expect(firstThought).toBeLessThan(firstMessage)
    const messageText = updates
      .filter((u) => u.sessionUpdate === "agent_message_chunk")
      .map((u) => (u.content as { text: string }).text)
      .join("")
    expect(messageText).toBe("คำตอบ")
  })
})
