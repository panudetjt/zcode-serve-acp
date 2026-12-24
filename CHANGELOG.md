# Changelog

## v0.7.11 — 2026-12-25

### Bug Fixes
- fix(acp): forward zcode row entityId as ACP messageId on text chunks (b5eb06f) — @panudetjt, CommandCodeBot
- fix(acp): close superseded live channel on reconnect to stop duplicated frames (0494a37) — @panudetjt, CommandCodeBot

## v0.7.10 — 2026-12-21

### Bug Fixes
- fix(acp): remove timeout on human client requests and warn on failures (84bbe82) — @panudetjt

## v0.7.9 — 2026-12-19

### Bug Fixes
- fix(acp): forward error details and quota metadata on idle error updates (936b4a8) — @panudetjt

## v0.7.8 — 2026-12-16

### Bug Fixes
- fix(acp): surface background command cards and forward v4 subscriptionId on unsubscribe (337a8d7) — @panudetjt

## v0.7.7 — 2026-12-16

### Bug Fixes
- fix(acp): deduplicate snapshot rows on load and hold prompt open for background work (3774511) — @panudetjt

## v0.7.6 — 2026-12-15

### Bug Fixes
- fix: recover legacy and unresumable session IDs on session/resume and session/load (f1abc71) — @panudetjt

## v0.7.5 — 2026-12-15

### Bug Fixes
- fix(acp): use standard JSON-RPC error codes instead of -32000 and handle authenticate (a6f2b3d) — @panudetjt

## v0.7.4 — 2026-12-15

### Bug Fixes
- fix(acp): resume existing daemon session on session/load and session/resume (d0fb304) — @panudetjt

## v0.7.3 — 2026-12-14

### Bug Fixes
- fix(acp): keep foreign background wake turns in running state until completion (f9549a4) — @panudetjt

## v0.7.2 — 2026-12-14

### Bug Fixes
- fix(acp): emit v2 user_message and state_update lifecycle notifications (3ed9b7c) — @panudetjt

## v0.7.1 — 2026-12-14

### Bug Fixes
- fix(acp): resync conversation on frame silence to heal lost turn completion (94effa3) — @panudetjt

## v0.7.0 — 2026-12-14

### Features
- feat(acp): advertise session/close and dispose sessions on bridge exit (eb0fb32) — @panudetjt

### Bug Fixes
- fix(session): serialize dispose teardown with the runtime permit (3fd4141) — @panudetjt
- fix(session): stop daemon session runtime on dispose (session/unload) (a2359d6) — @panudetjt

## v0.6.1 — 2026-12-11

### Bug Fixes
- fix(session): fail fast when the channel settles during the restart permit wait (a212e63) — @panudetjt
- fix: avoid deadlock during session runtime recovery (225f168) — @panudetjt

## v0.6.0 — 2026-12-06

### Features
- feat(mcp): relay loopback http/sse MCP servers through a Windows-node stdio bridge (48a4645) — @panudetjt
- feat(acp): implement context compaction support (42cfc34) — @panudetjt

### Bug Fixes
- fix(test,install): fix skipIf syntax and honor relay env override off WSL (51c384a) — @panudetjt
- fix(mcp): hand the stdio relay script to Windows node.exe as a Windows path (2c22799) — @panudetjt

### Chores
- chore(changelog): remove Unreleased section before v0.6.0 release (ce958ed) — @panudetjt

## v0.5.3 — 2026-12-02

### Bug Fixes
- fix(acp): harden wake latch, stalled-turn TTL, deferral predicate, and TestClock lifecycle (e1ed4b0) — @panudetjt
- fix(acp): defer background Agent launch cards mid-stream; TestClock for timing tests (#35, #38) (4814971) — @panudetjt
- fix(translate): latch wake delivery across split frames, TTL on undelivered markers (#36, #37) (bfa5a62) — @panudetjt

### Chores
- chore(release): publish GitHub releases immediately instead of drafts (6d1bd78) — @panudetjt

## v0.5.2 — 2026-12-02

### Bug Fixes
- fix(acp): gate stale-marker clear on user prompts and defer new subagent cards (70b21b2) — @panudetjt
- fix(acp): prevent subagent word splits, summary collapse, and premature wake cutoff (e1bc26f) — @panudetjt

### Tests
- test(acp): strengthen deferred-flush and wake-hold regression gates (81dc13f) — @panudetjt

## v0.5.1 — 2026-12-01

### Bug Fixes
- fix(acp): address PR #33 review findings (wake state, quiet fiber, probe & tests) (b9064cd) — @panudetjt
- fix(acp): keep prompt open while background subagents run and suppress launch ACK (3c9bcc2) — @panudetjt

## v0.5.0 — 2026-12-01

### Features
- feat(acp): support Windows ACP clients through a WSL bridge (1b6a6ae) — @panudetjt
- feat(acp): continue a Turn whose model response was cut by a dead provider stream (bc08011) — @panudetjt
- feat(recovery): auto-recover wedged sessions with orphan pending tool parts (#21) (18a3ee4) — @panudetjt

### Bug Fixes
- fix(acp): leave other distros' UNC paths and detect WSL via /proc (d9b7309) — @panudetjt
- fix(acp): map \\wsl.localhost UNC paths too (4ce0fe9) — @panudetjt
- fix(acp): surface a daemon-initiated Turn's text as a tool card the Client renders while idle (1ac51f2) — @panudetjt
- fix(translate): defer interleaved thought chunks while assistant text streams (638eedf) — @panudetjt
- fix(acp): rekey elicitation answers into the daemon's canonical keys (b200380) — @panudetjt
- fix(session): keep the Client's MCP servers in the session runtime (#26) (0ec03fc) — @panudetjt
- fix(acp): keep stdin flowing while a Turn is in flight (ad91121) — @panudetjt
- fix(recovery): heal orphan tool parts and restart the session runtime (502e87a) — @panudetjt
- fix(session): send resumeSession with the flat workspace fields the daemon reads (a3d49ba) — @panudetjt

### Performance
- perf(acp): coalesce live subagent-card updates to one per 400ms (6c16202) — @panudetjt

### Chores
- style: format thought-interleave test (bun fmt) (e351176) — @panudetjt

## v0.4.3 — 2026-11-23

### Features
- feat(ci): build and attach release binaries to every draft release (d8de96e) — @panudetjt

### Bug Fixes
- fix(models): discover active runtime provider table with highest revision (7d7d5ac) — @panudetjt

### Chores
- style(models): format src/models.ts with bun fmt (1d7f4b9) — @panudetjt

## v0.4.2 — 2026-11-23

### Features
- feat(install): refresh global-agents note and strip hand-added browser note (ecdae57) — @panudetjt

### Chores
- chore(release): format credits with @username for GitHub noreply emails (f84785c) — @panudetjt

## v0.4.1 — 2026-11-22

### Bug Fixes
- fix(serve): fallback to legacy sendPrompt on rejected V4 command ACK (47f15c8) — @panudetjt

## v0.4.0 — 2026-11-22

### Features
- feat: modernize to ZCode V4 sendText command and ACP v2 initialize (#19) (#20) (931062e) — @panudetjt
- feat(install): ship T3 toolset-naming note to daemon global instructions (#18) (6307a60) — @panudetjt
- feat: maintainer release script (mise run release) (#17) (74d5a27) — @panudetjt

### Chores
- chore(fmt): replace standalone oxfmt with built-in bun fmt (Effect dprint style) (#16) (cec5575) — @panudetjt
