/**
 * Rate-limits live subagent-card `tool_call_update` traffic on the ACP wire.
 *
 * Live incident (T3 thread 50c34098, 30 พ.ย. 2026): while specialist teams
 * streamed, the bridge emitted one full card update per child-output delta —
 * a 16KB moving window (CHILD_OUTPUT_CAP) every 30–70ms, ~400KB/s per active
 * child, straight through the mobile relay.
 *
 * Card updates are full-state (accumulated content + rawOutput), so dropping
 * intermediates is lossless for the card's final state: the completing update
 * carries the child's full activity through (see the translator's
 * settlingChildOutput), and terminal statuses always pass immediately. Only
 * in-progress updates for a card that already emitted within the interval are
 * dropped — at most one card emission per interval per toolCallId.
 *
 * Pure policy: the caller supplies the clock reading (Clock.currentTimeMillis
 * in the server layer), so this stays a plain function of (update, now).
 */
import type { AcpUpdate } from "../translate/translator.ts"

export class SubagentCardThrottle {
  private static readonly MIN_INTERVAL_MS = 400
  private readonly lastEmitAt = new Map<string, number>()

  constructor(private readonly minIntervalMs: number = SubagentCardThrottle.MIN_INTERVAL_MS) {}

  /** Decide one update: `true` → emit now, `false` → coalesce (drop; a later full-state update supersedes it). */
  shouldEmit(update: AcpUpdate, at: number): boolean {
    if (update.sessionUpdate !== "tool_call_update") return true
    if (update.toolCallId === undefined) return true
    if (update.status !== "in_progress") {
      // pending / completed / failed (or unknown) go through immediately, and
      // the next in-progress burst for this card starts its interval fresh.
      this.lastEmitAt.delete(update.toolCallId)
      return true
    }
    const prev = this.lastEmitAt.get(update.toolCallId)
    if (prev === undefined || at - prev >= this.minIntervalMs) {
      this.lastEmitAt.set(update.toolCallId, at)
      return true
    }
    return false
  }
}
