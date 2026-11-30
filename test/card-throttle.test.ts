/**
 * Subagent-card throttle — the live subagent cards stream full-state
 * `tool_call_update`s per child-output delta (30–70ms apart, 16KB windows).
 * Dropping in-progress intermediates is lossless for the card's final state;
 * this pins the pass/drop policy (see src/acp/card-throttle.ts).
 */
import { describe, expect, it } from "bun:test"
import { SubagentCardThrottle } from "../src/acp/card-throttle.ts"
import type { AcpUpdate } from "../src/translate/translator.ts"

const cardUpdate = (toolCallId: string, status: string): AcpUpdate => ({
  sessionUpdate: "tool_call_update",
  toolCallId,
  title: "Subagent: general-purpose",
  name: "subagent",
  kind: "other",
  status
})

describe("SubagentCardThrottle", () => {
  it("passes non-card updates untouched", () => {
    const throttle = new SubagentCardThrottle()
    expect(throttle.shouldEmit({ sessionUpdate: "agent_message_chunk", content: { type: "text", text: "x" } }, 0)).toBe(
      true
    )
    expect(throttle.shouldEmit({ sessionUpdate: "agent_thought_chunk", content: { type: "text", text: "y" } }, 0)).toBe(
      true
    )
    expect(throttle.shouldEmit({ sessionUpdate: "usage_update", used: 1, size: 10 }, 0)).toBe(true)
  })

  it("passes the first card emission, coalesces the burst, resumes each interval", () => {
    const throttle = new SubagentCardThrottle()
    // 20 child-output deltas at 40ms cadence = one emission per 400ms interval.
    let emitted = 0
    for (let i = 0; i <= 20; i++) {
      if (throttle.shouldEmit(cardUpdate("sub_1", "in_progress"), i * 40)) emitted++
    }
    expect(emitted).toBe(3) // t=0, t=400, t=800
  })

  it("always passes terminal and pending statuses and resets the interval", () => {
    const throttle = new SubagentCardThrottle()
    expect(throttle.shouldEmit(cardUpdate("sub_2", "in_progress"), 0)).toBe(true)
    expect(throttle.shouldEmit(cardUpdate("sub_2", "completed"), 40)).toBe(true)
    expect(throttle.shouldEmit(cardUpdate("sub_2", "failed"), 80)).toBe(true)
    expect(throttle.shouldEmit(cardUpdate("sub_2", "pending"), 120)).toBe(true)
    // Interval restarted at the last terminal emission, not the original one.
    expect(throttle.shouldEmit(cardUpdate("sub_2", "in_progress"), 160)).toBe(true)
    expect(throttle.shouldEmit(cardUpdate("sub_2", "in_progress"), 200)).toBe(false)
  })

  it("throttles cards independently by toolCallId", () => {
    const throttle = new SubagentCardThrottle()
    expect(throttle.shouldEmit(cardUpdate("sub_a", "in_progress"), 0)).toBe(true)
    expect(throttle.shouldEmit(cardUpdate("sub_b", "in_progress"), 40)).toBe(true)
    expect(throttle.shouldEmit(cardUpdate("sub_a", "in_progress"), 80)).toBe(false)
    expect(throttle.shouldEmit(cardUpdate("sub_b", "in_progress"), 80)).toBe(false)
    expect(throttle.shouldEmit(cardUpdate("sub_a", "in_progress"), 400)).toBe(true)
    // sub_b's interval restarted at t=40 — eligible again at t=440, not 400.
    expect(throttle.shouldEmit(cardUpdate("sub_b", "in_progress"), 400)).toBe(false)
    expect(throttle.shouldEmit(cardUpdate("sub_b", "in_progress"), 440)).toBe(true)
  })

  it("passes updates without a toolCallId", () => {
    const throttle = new SubagentCardThrottle()
    expect(throttle.shouldEmit({ sessionUpdate: "tool_call_update", status: "in_progress" }, 0)).toBe(true)
  })
})
