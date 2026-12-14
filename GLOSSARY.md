# zcode-serve-acp

An Agent Client Protocol (ACP) bridge that sits between an ACP-speaking coding client (stdio) and the ZCode daemon, so the daemon alone owns credentials and the client never touches secrets.

## Language

**Bridge**:
This process — the translator between a Client and the Daemon. Lives as long as its stdin does.
_Avoid_: proxy, adapter, acp-server

**Client**:
The ACP speaker on the other end of stdio (e.g. T3 Code configured with a "Local ACP command").
_Avoid_: IDE, user, host

**Daemon**:
The `zcode serve` background server (runtime `~/.zcode/server/…`) that owns credentials, sessions, and conversation execution. Never killed by the Bridge.
_Avoid_: server, serve, backend

**Capability token**:
A short-TTL, single-use credential the Bridge fetches to authorize exactly one Channel attach.

**Channel**:
The binary WebSocket RPC connection between Bridge and Daemon, authorized by ingress token + capability token.
_Avoid_: socket, connection

**Wire codec**:
The hand-rolled binary encoding of Channel messages (frame headers, tagged values, varints), reverse-engineered from the daemon's `server-core.js`.

**Conversation frame**:
A daemon-published delta describing changes in one conversation — row appends/upserts, state transitions, pending interactions.
_Avoid_: event, message, delta

**Row**:
One item in the daemon's conversation transcript: assistant text, thought, or tool call.

**Subagent**:
A child agent the Daemon spawns during a Turn. The parent conversation carries a single subagent row (`kind: "subagent"` — status, subagentType, summaryText, optional childSessionId); the child's own activity never appears inline in parent frames.
_Avoid_: agent card, worker

**Child session**:
The Daemon-side conversation behind a Subagent (id = the row's `childSessionId`). The Daemon does not inline child rows, so the Bridge subscribes `conversation/<childSessionId>` itself and folds child frames into the parent's subagent card (`rawOutput`/content).

**Turn**:
One Client prompt plus the Daemon's streamed response, ending in a **Stop reason** (completed / cancelled / failed).
_Avoid_: prompt, request

**Session runtime** (short: runtime):
The Daemon-side machinery a session's Turn runs on. The Daemon makes one when the session is created or resumed, and stops or remakes it on its own (idle eviction, plugin reload); the Bridge stops it when the Client unloads the session. Distinct from the Channel, which can stay up while the runtime comes and goes.
_Avoid_: instance, worker

**Orphan tool part**:
A tool call a crashed Turn left open in the Daemon's conversation store (`state.status` `pending` or `running`, no result). Every later Turn of that runtime fails at request serialisation until the runtime rebuilds its history from the store.
_Avoid_: pending tool part, stuck tool, zombie tool call

**Heal**:
Closing Orphan tool parts in the Daemon's store (`SessionRecovery`) and, when that closed anything, restarting the session's runtime so the Daemon stops sending the model the dangling call. Distinct from channel recovery (issue #5), which reconnects the Bridge to a restarted Daemon.
_Avoid_: recovery (reads as channel recovery), fix, repair

**Pending interaction**:
A Daemon request that needs a human decision, surfacing as either a Permission request or an Elicitation.
_Avoid_: approval, prompt request

**Permission request**:
An allow/deny decision (with selectable outcome options) on a tool call, forwarded to the Client as `session/request_permission`.

**Elicitation**:
A structured form question (AskUserQuestion-style) forwarded to the Client as `elicitation/create` — distinct from a Permission request's allow/deny shape.

## Rewrite contract terms

**Drop-in replacement**:
The rewritten Bridge keeps binary name, env vars, and ACP surface identical, so existing Client config keeps working unmodified.

**Behavior-preserving port**:
A rewrite that changes only the listed known bugs — never the feature set.

## Release

**Release**:
The maintainer-run act of cutting `vX.Y.Z` (`scripts/release.ts` via `mise run release`): CI gates, a `chore: bump version to X.Y.Z` commit carrying the new CHANGELOG.md section, an annotated tag, a push, and a GitHub Release published immediately (no draft — the release CI attaches the binaries minutes later).
_Avoid_: deploy, ship

**Release asset**:
The prebuilt per-target Bridge binary (e.g. `zcode-serve-acp-linux-x64`) that the release script sanity-compiles locally and the release CI attaches to the published Release.
_Avoid_: artifact, build output
