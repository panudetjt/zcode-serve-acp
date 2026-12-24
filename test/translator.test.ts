import { describe, expect, it } from "bun:test"
import {
  extractTurnErrorData,
  FrameTranslator,
  classifyRowKind,
  parseQuotaResetAt
} from "../src/translate/translator.ts"

describe("FrameTranslator", () => {
  it("translates streaming assistant text and settlement", () => {
    const translator = new FrameTranslator(() => {})

    // Chunk 1
    const res1 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: { rowId: 1, kind: "assistantText", text: "Hello", state: "streaming" }
          }
        ]
      }
    })
    expect(res1.updates).toHaveLength(1)
    expect(res1.updates[0]!).toEqual({
      sessionUpdate: "agent_message_chunk",
      content: { type: "text", text: "Hello" }
    })
    expect(res1.assistantSettled).toBe(false)
    expect(res1.turnComplete).toBe(false)

    // Chunk 2 (accumulated)
    const res2 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: { rowId: 1, kind: "assistantText", text: "Hello world!", state: "complete" }
          }
        ]
      }
    })
    expect(res2.updates).toHaveLength(1)
    expect(res2.updates[0]!).toEqual({
      sessionUpdate: "agent_message_chunk",
      content: { type: "text", text: " world!" }
    })
    expect(res2.assistantSettled).toBe(true)
  })

  it("attributes each text chunk to its row's entityId (or rowId fallback)", () => {
    const translator = new FrameTranslator(() => {})
    translator.startTurn()

    // Row upsert carries the entityId; the following row.delta inherits it.
    const first = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: { rowId: 1, kind: "assistantText", entityId: "msg-one", text: "A", state: "streaming" }
          }
        ]
      }
    })
    expect(translator.messageIdFor(first.updates[0]!)).toBe("msg-one")

    const appended = translator.fold({
      payload: { kind: "deltas", deltas: [{ op: "row.delta", rowId: 1, append: "B" }] }
    })
    expect(translator.messageIdFor(appended.updates[0]!)).toBe("msg-one")

    // A different row gets a different messageId — rows without entityId fall back to
    // a stable rowId-derived id.
    const second = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [{ op: "row.upserted", row: { rowId: 2, kind: "assistantText", text: "C", state: "streaming" } }]
      }
    })
    expect(translator.messageIdFor(second.updates[0]!)).toBe("row-2")
    expect(translator.messageIdFor(second.updates[0]!)).not.toBe("msg-one")
  })

  it("handles row.delta op for streaming append", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.delta",
            rowId: 1,
            append: "Chunk text"
          }
        ]
      }
    })
    expect(res.updates).toHaveLength(1)
    expect(res.updates[0]!).toEqual({
      sessionUpdate: "agent_message_chunk",
      content: { type: "text", text: "Chunk text" }
    })
  })

  it("handles row.delta op for reasoning streaming as agent_thought_chunk", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: { rowId: 2, kind: "reasoning", state: "streaming" }
          },
          {
            op: "row.delta",
            rowId: 2,
            append: "Thinking through the problem..."
          }
        ]
      }
    })
    expect(res.updates).toHaveLength(1)
    expect(res.updates[0]!).toEqual({
      sessionUpdate: "agent_thought_chunk",
      content: { type: "text", text: "Thinking through the problem..." }
    })
  })

  it("detects completedSuccess in turnHeader", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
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
    expect(res.turnComplete).toBe(true)
    expect(res.turnFailed).toBe(false)
    expect(res.hasActiveWork).toBe(false)
  })

  it("detects running in turnHeader and marks hasActiveWork true", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: { rowId: 0, kind: "turnHeader", state: "running" }
          }
        ]
      }
    })
    expect(res.turnComplete).toBe(false)
    expect(res.hasActiveWork).toBe(true)
  })

  it("translates subagent rows and tracks active status", () => {
    const translator = new FrameTranslator(() => {})

    // Subagent spawned
    const res1 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 10,
              kind: "subagent",
              subagentType: "general-purpose",
              status: "running",
              summaryText: "Investigating repo dependencies"
            }
          }
        ]
      }
    })

    expect(res1.updates).toHaveLength(1)
    expect(res1.updates[0]!.sessionUpdate).toBe("tool_call")
    expect(res1.updates[0]!.title).toBe("Subagent: general-purpose")
    expect(res1.updates[0]!.content).toEqual([
      { type: "content", content: { type: "text", text: "Investigating repo dependencies" } }
    ])
    expect(res1.hasActiveWork).toBe(true)

    // Subagent progress update
    const res2 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: {
              rowId: 10,
              kind: "subagent",
              subagentType: "general-purpose",
              status: "running",
              summaryText: "Found node_modules in main checkout"
            }
          }
        ]
      }
    })
    expect(res2.updates).toHaveLength(1)
    expect(res2.updates[0]!.sessionUpdate).toBe("tool_call_update")
    expect(res2.updates[0]!.status).toBe("in_progress")
    expect(res2.updates[0]!.content).toEqual([
      { type: "content", content: { type: "text", text: "Found node_modules in main checkout" } }
    ])
    expect(res2.hasActiveWork).toBe(true)

    // Subagent completed
    const res3 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: {
              rowId: 10,
              kind: "subagent",
              subagentType: "general-purpose",
              status: "success",
              summaryText: "Dependencies verified"
            }
          }
        ]
      }
    })
    expect(res3.updates).toHaveLength(1)
    expect(res3.updates[0]!.sessionUpdate).toBe("tool_call_update")
    expect(res3.updates[0]!.status).toBe("completed")
    expect(res3.hasActiveWork).toBe(false)
  })

  it("translates Bash toolCall with command, rawInput, and output content", () => {
    const translator = new FrameTranslator(() => {})
    translator.startTurn()

    // 1. Tool call streaming in
    const res1 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 4,
              kind: "toolCall",
              toolCallId: "call_abc123",
              toolName: "Bash",
              status: "inputStreaming",
              inputText: '{"command":"git log --oneline -15"}',
              input: { command: "git log --oneline -15" }
            }
          }
        ]
      }
    })

    expect(res1.updates).toHaveLength(1)
    expect(res1.updates[0]!.sessionUpdate).toBe("tool_call")
    expect(res1.updates[0]!.toolCallId).toBe("call_abc123")
    expect(res1.updates[0]!.name).toBe("Bash")
    expect(res1.updates[0]!.kind).toBe("execute")
    expect(res1.updates[0]!.title).toBe("git log --oneline -15")
    expect(res1.updates[0]!.status).toBe("pending")
    expect(res1.updates[0]!.rawInput).toEqual({ command: "git log --oneline -15" })
    expect(res1.hasActiveWork).toBe(true)

    // 2. Tool call running
    const res2 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: {
              rowId: 4,
              kind: "toolCall",
              toolCallId: "call_abc123",
              toolName: "Bash",
              status: "running",
              input: { command: "git log --oneline -15" }
            }
          }
        ]
      }
    })

    expect(res2.updates).toHaveLength(1)
    expect(res2.updates[0]!.sessionUpdate).toBe("tool_call_update")
    expect(res2.updates[0]!.status).toBe("in_progress")
    expect(res2.hasActiveWork).toBe(true)

    // 3. Tool call completed with output
    const res3 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: {
              rowId: 4,
              kind: "toolCall",
              toolCallId: "call_abc123",
              toolName: "Bash",
              status: "success",
              input: { command: "git log --oneline -15" },
              output: { text: "ee3706a feat(content-sync)\n1234567 fix" }
            }
          }
        ]
      }
    })

    expect(res3.updates).toHaveLength(1)
    expect(res3.updates[0]!.sessionUpdate).toBe("tool_call_update")
    expect(res3.updates[0]!.status).toBe("completed")
    expect(res3.updates[0]!.content).toEqual([
      { type: "content", content: { type: "text", text: "ee3706a feat(content-sync)\n1234567 fix" } }
    ])
  })

  it("handles backgrounded toolCall and subagent metadata", () => {
    const translator = new FrameTranslator(() => {})

    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 8,
              kind: "toolCall",
              toolCallId: "call_bg1",
              toolName: "Bash",
              status: "running",
              input: { command: "npm run build" },
              backgrounded: true,
              workId: "work_999"
            }
          }
        ]
      }
    })

    expect(res.updates[0]!.title).toBe("[Background] npm run build")
    expect(res.updates[0]!._meta).toEqual({ backgrounded: true, workId: "work_999" })
    expect(res.hasActiveWork).toBe(true)
  })

  it("detects failed state in turnHeader and marks turnFailed with error", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: {
              rowId: 0,
              kind: "turnHeader",
              state: "failed",
              error: { message: "Model request auth is unavailable: account:zai-offpeak-idle-plan" }
            }
          }
        ]
      }
    })
    expect(res.turnComplete).toBe(true)
    expect(res.turnFailed).toBe(true)
    expect(res.errorMessage).toBe("Model request auth is unavailable: account:zai-offpeak-idle-plan")
  })

  it("detects state.updated patch.control.lastError and marks turnFailed", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "state.updated",
            patch: {
              control: {
                lastError: {
                  code: "model_request_auth_missing",
                  message: "Auth missing for model"
                }
              }
            }
          }
        ]
      }
    })
    expect(res.turnComplete).toBe(true)
    expect(res.turnFailed).toBe(true)
    expect(res.errorMessage).toBe("Auth missing for model")
  })

  it("handles row.delta op for streaming tool output (path: output.text)", () => {
    const translator = new FrameTranslator(() => {})
    translator.startTurn()

    // Setup tool call row
    translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 10,
              kind: "toolCall",
              toolCallId: "call_stream_1",
              toolName: "Bash",
              status: "in_progress",
              input: { command: "npm test" }
            }
          }
        ]
      }
    })

    // Stream chunk 1
    const res1 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.delta",
            rowId: 10,
            path: "output.text",
            append: "PASS test/a.test.ts\n"
          }
        ]
      }
    })

    expect(res1.updates).toHaveLength(1)
    expect(res1.updates[0]!.sessionUpdate).toBe("tool_call_update")
    expect(res1.updates[0]!.toolCallId).toBe("call_stream_1")
    expect(res1.updates[0]!.status).toBe("in_progress")
    expect(res1.updates[0]!.rawOutput).toEqual({ text: "PASS test/a.test.ts\n" })
    expect(res1.updates[0]!.content).toEqual([
      { type: "content", content: { type: "text", text: "PASS test/a.test.ts\n" } }
    ])

    // Stream chunk 2
    const res2 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.delta",
            rowId: 10,
            path: "output.text",
            append: "PASS test/b.test.ts\n"
          }
        ]
      }
    })

    expect(res2.updates).toHaveLength(1)
    expect(res2.updates[0]!.sessionUpdate).toBe("tool_call_update")
    expect(res2.updates[0]!.toolCallId).toBe("call_stream_1")
    expect(res2.updates[0]!.rawOutput).toEqual({ text: "PASS test/a.test.ts\nPASS test/b.test.ts\n" })
    expect(res2.updates[0]!.content).toEqual([
      { type: "content", content: { type: "text", text: "PASS test/a.test.ts\nPASS test/b.test.ts\n" } }
    ])

    // Tool finishes: upserted row picks up accumulated streamedOutput if output.text is absent
    const res3 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: {
              rowId: 10,
              kind: "toolCall",
              toolCallId: "call_stream_1",
              toolName: "Bash",
              status: "success"
            }
          }
        ]
      }
    })

    expect(res3.updates).toHaveLength(1)
    expect(res3.updates[0]!.sessionUpdate).toBe("tool_call_update")
    expect(res3.updates[0]!.status).toBe("completed")
    expect(res3.updates[0]!.content).toEqual([
      { type: "content", content: { type: "text", text: "PASS test/a.test.ts\nPASS test/b.test.ts\n" } }
    ])
  })

  it("handles control.phase transitions in state.updated patch", () => {
    const translator = new FrameTranslator(() => {})
    translator.startTurn()

    // 1. Running phase keeps hasActiveWork true
    const res1 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "state.updated",
            patch: {
              control: { phase: "running", activeWorks: [] }
            }
          }
        ]
      }
    })
    expect(res1.turnComplete).toBe(false)
    expect(res1.hasActiveWork).toBe(true)

    // 2. CompletedSuccess marks turnComplete true and clears hasActiveWork
    const res2 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "state.updated",
            patch: {
              control: { phase: "completedSuccess", activeWorks: [] }
            }
          }
        ]
      }
    })
    expect(res2.turnComplete).toBe(true)
    expect(res2.turnFailed).toBe(false)
    expect(res2.hasActiveWork).toBe(false)

    // 3. getLatestActiveToolCallId returns tool id
    translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 5,
              kind: "toolCall",
              toolCallId: "tool_latest_id",
              toolName: "Bash",
              status: "in_progress"
            }
          }
        ]
      }
    })
    expect(translator.getLatestActiveToolCallId()).toBe("tool_latest_id")
  })

  it("handles pendingInteractions in patch and toolCall approvalInteractionId", () => {
    const translator = new FrameTranslator(() => {})
    translator.startTurn()

    // 1. Tool call with approvalInteractionId
    const res1 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 12,
              kind: "toolCall",
              toolCallId: "call_bash_gh_123",
              toolName: "Bash",
              status: "pendingApproval",
              approvalInteractionId: "interact_req_456",
              title: "gh pr view 14"
            }
          }
        ]
      }
    })

    expect(res1.hasActiveWork).toBe(true)
    expect(res1.pendingInteractions).toBeDefined()
    expect(res1.pendingInteractions).toHaveLength(1)
    expect(res1.pendingInteractions![0]!.interactionId).toBe("interact_req_456")
    expect(res1.pendingInteractions![0]!.payload?.toolCallId).toBe("call_bash_gh_123")

    // 2. state.updated patch with pendingInteractions
    const res2 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "state.updated",
            patch: {
              pendingInteractions: [
                {
                  interactionId: "interact_req_789",
                  kind: "permission",
                  payload: {
                    toolName: "Bash",
                    toolCallId: "call_bash_git_999",
                    summary: "Run git status",
                    options: [
                      { optionId: "allow", label: "Allow", kind: "allowOnce" },
                      { optionId: "deny", label: "Deny", kind: "deny" }
                    ]
                  }
                }
              ]
            }
          }
        ]
      }
    })

    expect(res2.hasActiveWork).toBe(true)
    expect(res2.pendingInteractions).toBeDefined()
    expect(res2.pendingInteractions![0]!.interactionId).toBe("interact_req_789")
    expect(res2.pendingInteractions![0]!.payload?.options).toHaveLength(2)
  })

  it("handles AskUserQuestion toolCall as userInput with extracted questions", () => {
    const translator = new FrameTranslator(() => {})
    translator.startTurn()

    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 20,
              kind: "toolCall",
              toolCallId: "call_ask_user_1",
              toolName: "AskUserQuestion",
              status: "pendingApproval",
              approvalInteractionId: "interact_ask_1",
              title: "Ask question",
              input: {
                questions: [
                  {
                    header: "Unblock",
                    question: "Choose a path forward:",
                    multiSelect: false,
                    options: [
                      { label: "Option A", value: "opt_a", description: "First choice" },
                      { label: "Option B", value: "opt_b", description: "Second choice" }
                    ]
                  }
                ]
              }
            }
          }
        ]
      }
    })

    expect(res.hasActiveWork).toBe(true)
    expect(res.pendingInteractions).toBeDefined()
    expect(res.pendingInteractions).toHaveLength(1)
    const item = res.pendingInteractions![0]!
    expect(item.interactionId).toBe("interact_ask_1")
    expect(item!.kind).toBe("userInput")
    expect(item!.payload?.toolName).toBe("AskUserQuestion")
    expect(item!.payload?.questions).toHaveLength(1)
    expect(item!.payload?.questions![0]!.header).toBe("Unblock")
    expect(item!.payload?.questions![0]!.options).toHaveLength(2)
  })

  it("classifyRowKind delegates to classifyToolKind", () => {
    expect(classifyRowKind("bash")).toBe("execute")
    expect(classifyRowKind("read_file")).toBe("read")
  })

  it("handles rawError in payload envelope with string, message, raw json, and circular", () => {
    const translator = new FrameTranslator(() => {})
    const r1 = translator.fold({ payload: { error: "Daemon disconnected" } })
    expect(r1.turnComplete).toBe(true)
    expect(r1.turnFailed).toBe(true)
    expect(r1.errorMessage).toBe("Daemon disconnected")

    const r2 = translator.fold({ payload: { error: { message: "Internal crash" } } })
    expect(r2.errorMessage).toBe("Internal crash")

    const r3 = translator.fold({ payload: { error: { code: 500 } } })
    expect(r3.errorMessage).toBe('{"code":500}')

    const circ: Record<string, unknown> = {}
    circ["self"] = circ
    const r4 = translator.fold({ payload: { error: circ } })
    expect(r4.errorMessage).toBe("unknown daemon error")
  })

  it("reads snapshot pending interactions from envelope", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        snapshot: {
          pendingInteractions: [{ interactionId: "snap_1", kind: "permission", payload: { toolName: "read" } }]
        }
      }
    })
    expect(res.pendingInteractions).toBeDefined()
    expect(res.pendingInteractions).toHaveLength(1)
    expect(res.pendingInteractions![0]!.interactionId).toBe("snap_1")
  })

  it("handles turnPhase completedInterrupted and error in control patch", () => {
    const translator = new FrameTranslator(() => {})
    const res1 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "state.updated",
            patch: { control: { phase: "completedInterrupted" } }
          }
        ]
      }
    })
    expect(res1.turnComplete).toBe(true)
    expect(res1.turnCancelled).toBe(true)

    const res2 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "state.updated",
            patch: { control: { phase: "error", lastError: { message: "Control error" } } }
          }
        ]
      }
    })
    expect(res2.turnComplete).toBe(true)
    expect(res2.turnFailed).toBe(true)
    expect(res2.errorMessage).toBe("Control error")
  })

  it("handles unknown ops and turnHeader cancelled/interrupted state", () => {
    const translator = new FrameTranslator(() => {})
    const res1 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [{ op: "custom.op.ignore" }]
      }
    })
    expect(res1.updates).toHaveLength(0)

    const res2 = translator.fold({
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
    expect(res2.turnComplete).toBe(true)
    expect(res2.turnCancelled).toBe(true)
  })

  it("translates usage row with contextUsed, contextWindow, and token breakdown", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 11,
              kind: "usage",
              contextUsed: 12000,
              contextWindow: 128000,
              totalTokens: 1500,
              inputTokens: 1000,
              outputTokens: 500,
              cacheReadTokens: 300,
              cacheWriteTokens: 100
            }
          }
        ]
      }
    })
    expect(res.updates).toHaveLength(1)
    expect(res.updates[0]!).toEqual({
      sessionUpdate: "usage_update",
      used: 12000,
      size: 128000
    })
    expect(res.usage).toEqual({
      totalTokens: 1500,
      inputTokens: 1000,
      outputTokens: 500,
      cachedReadTokens: 300,
      cachedWriteTokens: 100
    })
  })

  it("handles assistant failure state and explicit error row", () => {
    const translator = new FrameTranslator(() => {})
    const res1 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 12,
              kind: "assistantText",
              text: "Generating...",
              state: "failed",
              error: { message: "Model timeout" }
            }
          }
        ]
      }
    })
    expect(res1.turnComplete).toBe(true)
    expect(res1.turnFailed).toBe(true)
    expect(res1.errorMessage).toBe("Model timeout")

    const res2 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: { rowId: 13, kind: "error", error: { message: "Fatal crash" } }
          }
        ]
      }
    })
    expect(res2.turnComplete).toBe(true)
    expect(res2.turnFailed).toBe(true)
    expect(res2.errorMessage).toBe("Fatal crash")
  })

  it("translates subagent rows lifecycle, backgrounded meta, and tool updates", () => {
    const translator = new FrameTranslator(() => {})
    // Subagent started
    const res1 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 30,
              kind: "subagent",
              status: "in_progress",
              subagentType: "research",
              summaryText: "Researching codebase",
              backgrounded: true,
              workId: "work_sub_1"
            }
          }
        ]
      }
    })
    expect(res1.hasActiveWork).toBe(true)
    expect(res1.updates).toHaveLength(1)
    expect(res1.updates[0]!).toEqual({
      sessionUpdate: "tool_call",
      toolCallId: "sub_work_sub_1",
      title: "Subagent: research",
      name: "subagent",
      kind: "other",
      status: "in_progress",
      content: [{ type: "content", content: { type: "text", text: "Researching codebase" } }],
      _meta: { backgrounded: true, workId: "work_sub_1" }
    })

    // Subagent completed update
    const res2 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.updated",
            row: {
              rowId: 30,
              kind: "subagent",
              status: "completed",
              subagentType: "research",
              summaryText: "Found answer",
              backgrounded: true,
              workId: "work_sub_1"
            }
          }
        ]
      }
    })
    expect(res2.hasActiveWork).toBe(false)
    expect(res2.updates).toHaveLength(1)
    expect(res2.updates[0]!).toEqual({
      sessionUpdate: "tool_call_update",
      toolCallId: "sub_work_sub_1",
      title: "Subagent: research",
      name: "subagent",
      kind: "other",
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "Found answer" } }],
      _meta: { backgrounded: true, workId: "work_sub_1" }
    })
  })

  it("handles toolCall input fallbacks: non-JSON inputText, cmd, file, filePath, description, error output", () => {
    const translator = new FrameTranslator(() => {})

    // 1. Execute tool with raw string inputText (JSON parse fails -> fallback to command)
    const res1 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 40,
              kind: "toolCall",
              toolName: "bash",
              inputText: "ls -la /tmp",
              status: "in_progress"
            }
          }
        ]
      }
    })
    expect(res1.updates).toHaveLength(1)
    const tc1 = res1.updates[0]!
    expect(tc1.sessionUpdate).toBe("tool_call")
    if (tc1.sessionUpdate === "tool_call") {
      expect(tc1.title).toBe("ls -la /tmp")
      expect(tc1.rawInput).toEqual({ command: "ls -la /tmp" })
    }

    // 2. Tool with cmd, filePath, file, description, backgrounded
    const res2 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 41,
              kind: "toolCall",
              name: "custom_cmd",
              input: { cmd: "curl http://localhost" },
              backgrounded: true,
              workId: "work_bg_cmd",
              status: "in_progress"
            }
          },
          {
            op: "row.appended",
            row: {
              rowId: 42,
              kind: "toolCall",
              toolName: "edit",
              input: { filePath: "/src/index.ts" },
              status: "in_progress"
            }
          },
          {
            op: "row.appended",
            row: {
              rowId: 43,
              kind: "toolCall",
              toolName: "reader",
              input: { file: "/docs/readme.md" },
              status: "in_progress"
            }
          },
          {
            op: "row.appended",
            row: {
              rowId: 44,
              kind: "toolCall",
              toolName: "misc",
              input: { description: "Inspect database records" },
              status: "failed",
              error: { message: "Database connection failed" }
            }
          }
        ]
      }
    })
    expect(res2.updates).toHaveLength(4)
    const [u41, u42, u43, u44] = res2.updates
    if (u41?.sessionUpdate === "tool_call") {
      expect(u41.title).toBe("[Background] curl http://localhost")
      expect(u41._meta).toEqual({ backgrounded: true, workId: "work_bg_cmd" })
    }
    if (u42?.sessionUpdate === "tool_call") {
      expect(u42.title).toBe("edit: /src/index.ts")
      expect(u42.locations).toEqual([{ path: "/src/index.ts" }])
    }
    if (u43?.sessionUpdate === "tool_call") {
      expect(u43.title).toBe("reader: /docs/readme.md")
      expect(u43.locations).toEqual([{ path: "/docs/readme.md" }])
    }
    if (u44?.sessionUpdate === "tool_call") {
      expect(u44.title).toBe("Inspect database records")
      expect(u44.content).toEqual([{ type: "content", content: { type: "text", text: "Database connection failed" } }])
    }
  })

  it("merges existing pendingInteractions with matching approvalInteractionId", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        kind: "deltas",
        snapshot: {
          pendingInteractions: [
            {
              interactionId: "interact_existing_1",
              kind: "userInput",
              payload: { toolName: "AskUserQuestion", summary: "Initial question" }
            }
          ]
        },
        deltas: [
          {
            op: "row.appended",
            row: {
              rowId: 50,
              kind: "toolCall",
              toolName: "AskUserQuestion",
              approvalInteractionId: "interact_existing_1",
              input: {
                questions: [{ question: "Do you confirm?", options: [{ label: "Yes", value: "y" }] }]
              }
            }
          }
        ]
      }
    })
    expect(res.pendingInteractions).toBeDefined()
    expect(res.pendingInteractions).toHaveLength(1)
    const merged = res.pendingInteractions![0]!
    expect(merged.interactionId).toBe("interact_existing_1")
    expect(merged.payload?.questions).toHaveLength(1)
    expect(merged.payload?.summary).toBe("Initial question")
  })

  it("records unknown row kind in unknownKinds map", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.appended",
            row: { rowId: 999, kind: "unregisteredSpecialRow", text: "anything" }
          }
        ]
      }
    })
    expect(res.updates).toHaveLength(0)
  })
})

describe("FrameTranslator uncovered-edge coverage", () => {
  it("phase=error without lastError falls back to the default failure message", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [{ op: "state.updated", patch: { control: { phase: "error" } } }]
      }
    })
    expect(res.turnFailed).toBe(true)
    expect(res.turnComplete).toBe(true)
    expect(res.errorMessage).toBe("Turn execution failed in daemon")
  })

  it("subagent row without summaryText produces a tool call without content", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: { rowId: 21, kind: "subagent", subagentType: "researcher", status: "completed" }
          }
        ]
      }
    })
    const tool = res.updates.find((u) => u.sessionUpdate === "tool_call") as
      { title?: string; content?: unknown } | undefined
    expect(tool).toBeDefined()
    expect(tool?.content).toBeUndefined()
    expect(tool?.title).toBe("Subagent: researcher")
  })

  it("merge keeps existing questions when the new input also carries questions", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "state.updated",
            patch: {
              pendingInteractions: [
                {
                  interactionId: "appr-q",
                  kind: "userInput",
                  payload: {
                    toolName: "AskUserQuestion",
                    summary: "Original",
                    questions: [{ header: "H1", question: "Q1?", options: [] }]
                  }
                }
              ]
            }
          },
          {
            op: "row.upserted",
            row: {
              rowId: 31,
              kind: "toolCall",
              toolName: "AskUserQuestion",
              status: "pendingApproval",
              approvalInteractionId: "appr-q",
              input: { questions: [{ header: "H2", question: "Q2?", options: [] }] }
            }
          }
        ]
      }
    })
    expect(res.pendingInteractions).toHaveLength(1)
    const merged = res.pendingInteractions![0]!
    expect(merged.payload?.questions?.[0]?.header).toBe("H1")
    expect(merged.payload?.summary).toBe("Original")
  })

  it("toolCall input with a path keys the title and locations off it", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: {
              rowId: 41,
              kind: "toolCall",
              toolName: "read",
              status: "completed",
              input: { path: "/tmp/f.txt" }
            }
          }
        ]
      }
    })
    const tool = res.updates.find((u) => u.sessionUpdate === "tool_call") as
      { title?: string; locations?: Array<{ path: string }> } | undefined
    expect(tool?.title).toBe("read: /tmp/f.txt")
    expect(tool?.locations).toEqual([{ path: "/tmp/f.txt" }])
  })

  it("debug flag logs unknown row kinds when constructed with ZCODE_SERVE_ACP_DEBUG=1", () => {
    const original = process.env.ZCODE_SERVE_ACP_DEBUG
    process.env.ZCODE_SERVE_ACP_DEBUG = "1"
    try {
      const lines: unknown[][] = []
      const translator = new FrameTranslator((...parts: unknown[]) => {
        lines.push(parts)
      })
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 55, kind: "mysteryWidget", text: "x" } }]
        }
      })
      expect(lines.some((parts) => parts.some((p) => String(p).includes("unknown row kind=mysteryWidget")))).toBe(true)
    } finally {
      if (original !== undefined) process.env.ZCODE_SERVE_ACP_DEBUG = original
      else delete process.env.ZCODE_SERVE_ACP_DEBUG
    }
  })
})

describe("FrameTranslator child-session drill-down (subagent cards)", () => {
  const spawnSubagentRow = (overrides: Record<string, unknown> = {}) => ({
    op: "row.appended",
    row: {
      rowId: 10,
      kind: "subagent",
      subagentType: "Explore",
      status: "running",
      summaryText: "Investigating repo dependencies",
      parentToolCallId: "agent-tc-1",
      childSessionId: "child-1",
      ...overrides
    }
  })

  it("surfaces childSessionId rows as newChildren bound to the card", () => {
    const translator = new FrameTranslator(() => {})
    const res = translator.fold({
      payload: { kind: "deltas", deltas: [spawnSubagentRow()] }
    })
    expect(res.updates[0]!.sessionUpdate).toBe("tool_call")
    expect(res.updates[0]!.toolCallId).toBe("agent-tc-1")
    expect(res.newChildren).toEqual(["child-1"])
    expect(res.settledChildren).toBeUndefined()
    // Repeated sightings of the same child are not re-surfaced
    const res2 = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [{ ...spawnSubagentRow(), op: "row.upserted" }]
      }
    })
    expect(res2.newChildren).toBeUndefined()
  })

  it("foldChild streams child activity into the parent card's rawOutput", () => {
    const translator = new FrameTranslator(() => {})
    translator.fold({ payload: { kind: "deltas", deltas: [spawnSubagentRow()] } })

    // Child assistant text (accumulated upsert)
    const res1 = translator.foldChild("child-1", {
      payload: {
        kind: "deltas",
        deltas: [{ op: "row.appended", row: { rowId: 1, kind: "assistantText", text: "Scanning files" } }]
      }
    })
    expect(res1.updates).toHaveLength(1)
    expect(res1.updates[0]!.sessionUpdate).toBe("tool_call_update")
    expect(res1.updates[0]!.toolCallId).toBe("agent-tc-1")
    expect(res1.updates[0]!.rawOutput).toEqual({ text: "Scanning files" })
    expect(res1.updates[0]!.content).toEqual([{ type: "content", content: { type: "text", text: "Scanning files" } }])

    // Child row.delta append + first-seen tool row
    const res2 = translator.foldChild("child-1", {
      payload: {
        kind: "deltas",
        deltas: [
          { op: "row.delta", rowId: 1, path: "text", append: " — done" },
          { op: "row.appended", row: { rowId: 2, kind: "toolCall", toolName: "Bash", title: "bun test" } }
        ]
      }
    })
    expect(res2.updates).toHaveLength(1)
    expect(res2.updates[0]!.rawOutput).toEqual({
      text: "Scanning files — done\n⏺ Bash: bun test"
    })

    // Child tool failure line drawn once
    const res3 = translator.foldChild("child-1", {
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: {
              rowId: 2,
              kind: "toolCall",
              toolName: "Bash",
              title: "bun test",
              status: "failed",
              error: { message: "boom" }
            }
          },
          {
            op: "row.upserted",
            row: {
              rowId: 2,
              kind: "toolCall",
              toolName: "Bash",
              title: "bun test",
              status: "failed",
              error: { message: "boom" }
            }
          }
        ]
      }
    })
    expect(res3.updates).toHaveLength(1)
    expect((res3.updates[0]!.rawOutput as { text: string }).text.endsWith("\n  ⎿ boom")).toBe(true)
  })

  it("foldChild ignores unknown and settled children, and never touches turn state", () => {
    const translator = new FrameTranslator(() => {})
    expect(
      translator.foldChild("ghost", {
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 1, kind: "assistantText", text: "x" } }]
        }
      }).updates
    ).toEqual([])

    translator.fold({ payload: { kind: "deltas", deltas: [spawnSubagentRow()] } })
    const settle = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [spawnSubagentRow({ op: "row.upserted", status: "success" })]
      }
    })
    expect(settle.settledChildren).toEqual(["child-1"])
    expect(
      translator.foldChild("child-1", {
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 3, kind: "assistantText", text: "late" } }]
        }
      }).updates
    ).toEqual([])
    expect(settle.turnComplete).toBe(false)
    expect(settle.hasActiveWork).toBe(false)
  })

  it("bindChildSession cross-fills from the session/subagents RPC result", () => {
    const translator = new FrameTranslator(() => {})
    // A known card: a plain tool call with toolCallId
    translator.fold({
      payload: {
        kind: "deltas",
        deltas: [{ op: "row.appended", row: { rowId: 4, kind: "toolCall", toolCallId: "agent-tc-2", title: "Task" } }]
      }
    })
    expect(translator.bindChildSession("child-2", "agent-tc-2")).toBe(true)
    expect(translator.bindChildSession("child-2", "agent-tc-2")).toBe(false) // already bound
    expect(translator.bindChildSession("child-3", "no-such-card")).toBe(false)
    expect(translator.bindChildSession("", "agent-tc-2")).toBe(false)

    // The bound child folds into the card it was bound to
    const res = translator.foldChild("child-2", {
      payload: {
        kind: "deltas",
        deltas: [{ op: "row.appended", row: { rowId: 9, kind: "assistantText", text: "hi" } }]
      }
    })
    expect(res.updates[0]!.toolCallId).toBe("agent-tc-2")
  })

  it("streams summaryText deltas onto the subagent card as they arrive", () => {
    const translator = new FrameTranslator(() => {})
    translator.fold({
      payload: { kind: "deltas", deltas: [spawnSubagentRow()] }
    })
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [{ op: "row.delta", rowId: 10, path: "summaryText", append: " — deeper" }]
      }
    })
    expect(res.updates).toHaveLength(1)
    expect(res.updates[0]!.sessionUpdate).toBe("tool_call_update")
    expect(res.updates[0]!.toolCallId).toBe("agent-tc-1")
    expect(res.updates[0]!.content).toEqual([
      { type: "content", content: { type: "text", text: "Investigating repo dependencies — deeper" } }
    ])
  })

  it("caps per-child output at the tail with a truncation marker", () => {
    const translator = new FrameTranslator(() => {})
    translator.fold({ payload: { kind: "deltas", deltas: [spawnSubagentRow()] } })
    const res = translator.foldChild("child-1", {
      payload: {
        kind: "deltas",
        deltas: [{ op: "row.appended", row: { rowId: 5, kind: "assistantText", text: "x".repeat(20_000) } }]
      }
    })
    const text = (res.updates[0]!.rawOutput as { text: string }).text
    expect(text.startsWith("…[truncated]\n")).toBe(true)
    expect(text.length).toBeLessThan(20_000)
  })

  it("carries the streamed child output through the completing card update", () => {
    const translator = new FrameTranslator(() => {})
    translator.fold({ payload: { kind: "deltas", deltas: [spawnSubagentRow()] } })
    translator.foldChild("child-1", {
      payload: {
        kind: "deltas",
        deltas: [{ op: "row.appended", row: { rowId: 6, kind: "assistantText", text: "work done" } }]
      }
    })
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [spawnSubagentRow({ op: "row.upserted", status: "success", summaryText: "All verified" })]
      }
    })
    const settleUpdate = res.updates.find((u) => u.status === "completed")
    expect(settleUpdate).toBeDefined()
    expect(settleUpdate!.rawOutput).toEqual({ text: "work done" })
    expect(settleUpdate!.content).toEqual([{ type: "content", content: { type: "text", text: "All verified" } }])
  })

  it("formats a session/subagents snapshot as a compact batch overview", () => {
    const translator = new FrameTranslator(() => {})
    expect(
      translator.formatSubagentsSummary({ revision: 1, running: [], ended: { total: 0, items: [] } })
    ).toBeUndefined()
    const text = translator.formatSubagentsSummary({
      revision: 3,
      running: [
        { childSessionId: "c1", subagentType: "Explore", title: "Scan repo", status: "running" },
        { childSessionId: "c2", subagentType: "general", title: "Write tests", status: "waiting" }
      ],
      ended: {
        total: 2,
        items: [
          { childSessionId: "c0", subagentType: "general", title: "Old task", status: "success" },
          { childSessionId: "c0b", subagentType: "general", title: "Bad task", status: "failed" }
        ]
      }
    })
    expect(text).toBe(
      [
        "Subagents — 2 running, 2 done",
        "▸ Explore: Scan repo",
        "▸ general: Write tests (waiting)",
        "✓ general: Old task",
        "✗ general: Bad task"
      ].join("  \n")
    )
  })

  it("handles formatSubagentsSummary overflow (>12) and title fallback", () => {
    const translator = new FrameTranslator(() => {})
    const running = Array.from({ length: 15 }, (_, i) => ({
      childSessionId: `run-${i}`,
      subagentType: "Explore",
      // Leave half without explicit title to test the subagentType fallback
      ...(i % 2 === 0 ? { title: `Task ${i}` } : {}),
      status: "running"
    }))
    const text = translator.formatSubagentsSummary({
      revision: 1,
      running,
      ended: { total: 0, items: [] }
    })
    expect(text).toBeDefined()
    expect(text).toContain("Subagents — 15 running, 0 done")
    expect(text).toContain("… and 3 more")
    expect(text).toContain("▸ Explore: Explore") // fallback to subagentType
  })

  it("ignores non-summaryText row.delta on subagent rows", () => {
    const translator = new FrameTranslator(() => {})
    translator.fold({
      payload: { kind: "deltas", deltas: [spawnSubagentRow()] }
    })
    // delta on a different path, e.g. status or other metadata
    const res = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [{ op: "row.delta", rowId: 10, path: "status", append: "failed" }]
      }
    })
    // Should NOT emit a tool_call_update treating "failed" as summaryText
    expect(res.updates).toEqual([])
  })

  it("settles cross-filled children even when terminal row omits childSessionId", () => {
    const translator = new FrameTranslator(() => {})
    translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          { op: "row.appended", row: { rowId: 4, kind: "toolCall", toolCallId: "agent-tc-cross", title: "Task" } }
        ]
      }
    })
    expect(translator.bindChildSession("child-cross", "agent-tc-cross")).toBe(true)

    translator.foldChild("child-cross", {
      payload: {
        kind: "deltas",
        deltas: [{ op: "row.appended", row: { rowId: 1, kind: "assistantText", text: "child work" } }]
      }
    })

    // Terminal row has parentToolCallId but NO childSessionId
    const settle = translator.fold({
      payload: {
        kind: "deltas",
        deltas: [
          {
            op: "row.upserted",
            row: {
              rowId: 20,
              kind: "subagent",
              parentToolCallId: "agent-tc-cross",
              status: "success",
              summaryText: "Finished without childSessionId on row"
            }
          }
        ]
      }
    })
    expect(settle.settledChildren).toEqual(["child-cross"])
    const completedUpdate = settle.updates.find((u) => u.status === "completed")
    expect(completedUpdate).toBeDefined()
    expect((completedUpdate!.rawOutput as { text: string }).text).toBe("child work")
  })

  it("settleChild marks child settled and releases its output buffer", () => {
    const translator = new FrameTranslator(() => {})
    translator.fold({
      payload: { kind: "deltas", deltas: [spawnSubagentRow()] }
    })
    expect(translator.settleChild("child-1")).toBe(true)
    expect(translator.settleChild("child-1")).toBe(false) // already settled
    expect(translator.settleChild("unknown")).toBe(false)
  })

  describe("MCP tool call translation", () => {
    it("translates preview_open toolCall row to tool_call and tool_call_update", () => {
      const translator = new FrameTranslator(() => {})

      // 1. Tool call started (running)
      const res1 = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 10,
                kind: "toolCall",
                toolName: "preview_open",
                title: "Open preview: port 3000",
                toolCallId: "tc-preview-1",
                input: { target: { port: 3000 } },
                status: "running"
              }
            }
          ]
        }
      })

      expect(res1.updates).toHaveLength(1)
      const callUpdate = res1.updates[0]!
      expect(callUpdate.sessionUpdate).toBe("tool_call")
      expect(callUpdate.toolCallId).toBe("tc-preview-1")
      expect(callUpdate.name).toBe("preview_open")
      expect(callUpdate.kind).toBe("fetch")
      expect(callUpdate.status).toBe("in_progress")
      expect(callUpdate.title).toBe("Open preview: port 3000")
      expect(callUpdate.rawInput).toEqual({ target: { port: 3000 } })
      expect(res1.hasActiveWork).toBe(true)

      // 2. Tool call completed with text output
      const res2 = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.updated",
              row: {
                rowId: 10,
                kind: "toolCall",
                toolName: "preview_open",
                title: "Open preview: port 3000",
                toolCallId: "tc-preview-1",
                status: "success",
                output: { text: "Preview opened successfully on tab preview-1" }
              }
            }
          ]
        }
      })

      expect(res2.updates).toHaveLength(1)
      const doneUpdate = res2.updates[0]!
      expect(doneUpdate.sessionUpdate).toBe("tool_call_update")
      expect(doneUpdate.toolCallId).toBe("tc-preview-1")
      expect(doneUpdate.status).toBe("completed")
      expect(doneUpdate.rawOutput).toEqual({ text: "Preview opened successfully on tab preview-1" })
      expect(doneUpdate.content).toEqual([
        { type: "content", content: { type: "text", text: "Preview opened successfully on tab preview-1" } }
      ])
    })

    it("translates html_render with string output and object output fallbacks", () => {
      const translator = new FrameTranslator(() => {})

      // 1. Tool call started
      const res1 = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 20,
                kind: "toolCall",
                toolName: "html_render",
                toolCallId: "tc-html-1",
                input: { html: "<div class='chart'>Graph</div>" },
                status: "running"
              }
            }
          ]
        }
      })

      expect(res1.updates).toHaveLength(1)
      expect(res1.updates[0]!.name).toBe("html_render")
      expect(res1.updates[0]!.kind).toBe("other")
      expect(res1.updates[0]!.status).toBe("in_progress")

      // 2. Tool call completed with string output
      const res2 = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.updated",
              row: {
                rowId: 20,
                kind: "toolCall",
                toolName: "html_render",
                toolCallId: "tc-html-1",
                status: "success",
                output: "HTML chart rendered at height 420px"
              }
            }
          ]
        }
      })

      expect(res2.updates).toHaveLength(1)
      const doneUpdate = res2.updates[0]!
      expect(doneUpdate.sessionUpdate).toBe("tool_call_update")
      expect(doneUpdate.status).toBe("completed")
      expect(doneUpdate.rawOutput).toBe("HTML chart rendered at height 420px")
      expect(doneUpdate.content).toEqual([
        { type: "content", content: { type: "text", text: "HTML chart rendered at height 420px" } }
      ])
    })

    it("extracts output fallback text from result, value, and JSON object", () => {
      const translator = new FrameTranslator(() => {})

      // 1. output with result property
      const res1 = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 101,
                kind: "toolCall",
                toolName: "custom_tool",
                status: "success",
                output: { result: "computed result value" }
              }
            }
          ]
        }
      })
      expect(res1.updates[0]!.content).toEqual([
        { type: "content", content: { type: "text", text: "computed result value" } }
      ])

      // 2. output with value property
      const res2 = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 102,
                kind: "toolCall",
                toolName: "custom_tool",
                status: "success",
                output: { value: "named value output" }
              }
            }
          ]
        }
      })
      expect(res2.updates[0]!.content).toEqual([
        { type: "content", content: { type: "text", text: "named value output" } }
      ])

      // 3. arbitrary output object falls back to JSON.stringify
      const res3 = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 103,
                kind: "toolCall",
                toolName: "custom_tool",
                status: "success",
                output: { customField: 42 }
              }
            }
          ]
        }
      })
      expect(res3.updates[0]!.content).toEqual([
        { type: "content", content: { type: "text", text: JSON.stringify({ customField: 42 }) } }
      ])
    })

    it("routes pendingApproval MCP tool call into pending status and pendingInteractions", () => {
      const translator = new FrameTranslator(() => {})

      const res = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 30,
                kind: "toolCall",
                toolName: "mcp__t3_code__preview_act",
                title: "Click element on page",
                toolCallId: "tc-act-1",
                approvalInteractionId: "approval-act-99",
                input: { action: "click", selector: "#submit-btn" },
                status: "pendingApproval"
              }
            }
          ]
        }
      })

      expect(res.updates).toHaveLength(1)
      const call = res.updates[0]!
      expect(call.sessionUpdate).toBe("tool_call")
      expect(call.status).toBe("pending")
      expect(call.name).toBe("mcp__t3_code__preview_act")
      expect(call.kind).toBe("execute")

      expect(res.pendingInteractions).toBeDefined()
      expect(res.pendingInteractions).toHaveLength(1)
      const interaction = res.pendingInteractions![0]!
      expect(interaction.interactionId).toBe("approval-act-99")
      expect(interaction.kind).toBe("permission")
      expect(interaction.payload?.toolName).toBe("mcp__t3_code__preview_act")
      expect(interaction.payload?.summary).toBe("Click element on page")
      expect(interaction.payload?.input).toEqual({ action: "click", selector: "#submit-btn" })
    })
  })

  describe("background subagent lifecycle (ZCode 4.x async launch)", () => {
    it("suppresses the Agent toolCall async-launch ACK while its paired subagent row is running, without suppressing failures", () => {
      const translator = new FrameTranslator(() => {})
      translator.startTurn()

      // 1. Agent toolCall starts
      const r1 = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 4,
                kind: "toolCall",
                toolCallId: "call_bg_1",
                toolName: "Agent",
                status: "running",
                input: { description: "Explore server", subagent_type: "Explore", prompt: "Inspect" }
              }
            }
          ]
        }
      })
      expect(r1.updates).toHaveLength(1)
      expect(r1.updates[0]!.status).toBe("in_progress")

      // 2. Paired background subagent row arrives
      const r2 = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 5,
                kind: "subagent",
                parentToolCallId: "call_bg_1",
                subagentType: "Explore",
                status: "running",
                summaryText: "Explore server",
                childSessionId: "child_bg_1",
                backgrounded: true,
                workId: "agent_bg_1"
              }
            }
          ]
        }
      })
      expect(r2.newChildren).toEqual(["child_bg_1"])
      expect(translator.hasRunningBackgroundSubagents()).toBe(true)

      // 3. Agent toolCall returns immediately with the internal async-launch ACK
      const r3 = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 4,
                kind: "toolCall",
                toolCallId: "call_bg_1",
                toolName: "Agent",
                status: "success",
                output: { text: "Async agent launched successfully. (This tool result is internal metadata)" }
              }
            }
          ]
        }
      })
      // Suppressed so the live subagent card stays in_progress and does not leak internal metadata
      expect(r3.updates).toHaveLength(0)
      expect(translator.hasRunningBackgroundSubagents()).toBe(true)

      // 4. Child activity streams normally
      const c1 = translator.foldChild("child_bg_1", {
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 1, kind: "assistantText", text: "15 files." } }]
        }
      })
      expect(c1.updates).toHaveLength(1)
      expect(c1.updates[0]!.rawOutput).toEqual({ text: "15 files." })

      // 5. Subagent row settles → card completes with streamed child transcript
      const r4 = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 5,
                kind: "subagent",
                parentToolCallId: "call_bg_1",
                subagentType: "Explore",
                status: "success",
                summaryText: "Explore server",
                childSessionId: "child_bg_1",
                backgrounded: true,
                workId: "agent_bg_1"
              }
            }
          ]
        }
      })
      expect(r4.settledChildren).toEqual(["child_bg_1"])
      expect(r4.updates[0]!.status).toBe("completed")
      expect(r4.updates[0]!.rawOutput).toEqual({ text: "15 files." })
      expect(translator.hasRunningBackgroundSubagents()).toBe(false)
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // 6. A failed Agent toolCall is never suppressed even while a subagent row is running
      translator.startTurn()
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: { rowId: 10, kind: "toolCall", toolCallId: "call_err", toolName: "Agent", status: "running" }
            },
            {
              op: "row.appended",
              row: {
                rowId: 11,
                kind: "subagent",
                parentToolCallId: "call_err",
                subagentType: "Explore",
                status: "running",
                backgrounded: true
              }
            }
          ]
        }
      })
      const rErr = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 10,
                kind: "toolCall",
                toolCallId: "call_err",
                toolName: "Agent",
                status: "error",
                error: { message: "launch failed" }
              }
            }
          ]
        }
      })
      expect(rErr.updates).toHaveLength(1)
      expect(rErr.updates[0]!.status).toBe("failed")
    })

    it("tracks patch.backgroundWorks for subagents separately from bash/workflow while keeping background work open", () => {
      const translator = new FrameTranslator(() => {})
      translator.startTurn()

      // Non-subagent background works keep hasRunningBackgroundWork open without setting hasRunningBackgroundSubagents
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "bash_1", kind: "bash", title: "yarn check:coverage", status: "running" },
                  { workId: "wf_1", kind: "workflow", title: "pipeline", status: "running" }
                ]
              }
            }
          ]
        }
      })
      expect(translator.hasRunningBackgroundSubagents()).toBe(false)
      expect(translator.hasRunningBackgroundWork()).toBe(true)

      // Transitioning bash work to resultPending arms undelivered background result, cleared on wake delivery
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "bash_1", kind: "bash", title: "yarn check:coverage", status: "resultPending" },
                  { workId: "wf_1", kind: "workflow", title: "pipeline", status: "cancelled" }
                ]
              }
            },
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }
          ]
        }
      })
      expect(translator.hasRunningBackgroundWork()).toBe(false)
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(false)
      expect(translator.hasUndeliveredBackgroundResult()).toBe(true)

      // Daemon backgroundResult wake Turn clears undeliveredOtherWorks
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 2, kind: "turnHeader", state: "running" } },
            {
              op: "row.appended",
              row: {
                rowId: 3,
                kind: "userInput",
                origin: "backgroundResult",
                originMeta: { backgroundSource: "bash", workId: "bash_1" },
                text: "<task-notification>done</task-notification>"
              }
            },
            { op: "row.upserted", row: { rowId: 2, kind: "turnHeader", state: "completedSuccess" } }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundResult()).toBe(false)

      // Running subagent work marks background subagent active
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "agent_1", kind: "subagent", title: "Scan", status: "running", childSessionId: "child_1" }
                ]
              }
            }
          ]
        }
      })
      expect(translator.hasRunningBackgroundSubagents()).toBe(true)

      // Foreground turn completes → hasForegroundTurn false, background subagent still running
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } },
            { op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }
          ]
        }
      })
      expect(translator.hasForegroundTurn()).toBe(false)
      expect(translator.hasRunningBackgroundSubagents()).toBe(true)

      // Transition to resultPending drops running status (never hangs on sticky resultPending)
      // and flags an undelivered result until the wake turn starts
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  {
                    workId: "agent_1",
                    kind: "subagent",
                    title: "Scan",
                    status: "resultPending",
                    childSessionId: "child_1"
                  }
                ]
              }
            }
          ]
        }
      })
      expect(translator.hasRunningBackgroundSubagents()).toBe(false)
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Wake turn starts → marks foreground turn running; the undelivered
      // marker survives (a wake without upserts must not clear what is still
      // owed — delivery clears it via the toolCall upsert instead)
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 20, kind: "turnHeader", state: "running" } }]
        }
      })
      expect(translator.hasForegroundTurn()).toBe(true)
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)
    })

    it("surfaces companion in_progress tool cards for background bash/workflow works and settles them on completion/failure/snapshot drop", () => {
      const translator = new FrameTranslator(() => {})
      translator.startTurn()

      // Foreground turn launches background bash + workflow, streams text, then completes
      const launchRes = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "bash_gate", kind: "bash", title: "Wait for gate", status: "running" },
                  { workId: "wf_pipe", kind: "workflow", title: "", status: "running" }
                ]
              }
            },
            {
              op: "row.appended",
              row: { rowId: 2, kind: "assistantText", text: "Waiting on checks", state: "complete" }
            },
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }
          ]
        }
      })
      const startCards = launchRes.updates.filter((u) => u.sessionUpdate === "tool_call")
      expect(startCards).toHaveLength(2)
      expect(startCards[0]).toMatchObject({
        sessionUpdate: "tool_call",
        toolCallId: "bg_bash_gate",
        kind: "execute",
        name: "bash",
        title: "[Background] Wait for gate",
        status: "in_progress",
        _meta: { backgrounded: true, workId: "bash_gate" }
      })
      expect(startCards[1]).toMatchObject({
        sessionUpdate: "tool_call",
        toolCallId: "bg_wf_pipe",
        kind: "other",
        name: "workflow",
        title: "[Background] workflow",
        status: "in_progress",
        _meta: { backgrounded: true, workId: "wf_pipe" }
      })

      // Mid-wait title update + newly started work while foreground turn is closed emit updates immediately
      const midWaitRes = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "bash_gate", kind: "bash", title: "[Background] Running build", status: "running" },
                  { workId: "wf_pipe", kind: "workflow", title: "", status: "failed" },
                  { workId: "bash_2", kind: "bash", title: "   ", status: "running" }
                ]
              }
            }
          ]
        }
      })
      expect(midWaitRes.updates).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            sessionUpdate: "tool_call_update",
            toolCallId: "bg_bash_gate",
            title: "[Background] Running build",
            status: "in_progress"
          }),
          expect.objectContaining({
            sessionUpdate: "tool_call_update",
            toolCallId: "bg_wf_pipe",
            status: "failed"
          }),
          expect.objectContaining({
            sessionUpdate: "tool_call",
            toolCallId: "bg_bash_2",
            title: "[Background] command",
            status: "in_progress"
          })
        ])
      )

      // Result pending settles bash_gate completed; snapshot dropping bash_2 closes its card cleanly
      const settleRes = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "bash_gate", kind: "bash", title: "Gate passed", status: "resultPending" },
                  { workId: "bash_2", kind: "bash", status: "running" }
                ]
              }
            }
          ]
        }
      })
      expect(settleRes.updates).toContainEqual(
        expect.objectContaining({
          sessionUpdate: "tool_call_update",
          toolCallId: "bg_bash_gate",
          title: "[Background] Gate passed",
          status: "completed"
        })
      )

      const snapshotDropRes = translator.fold({
        payload: {
          kind: "snapshot",
          snapshot: {
            seq: 99,
            backgroundWorks: [],
            rows: { window: [] }
          }
        }
      })
      expect(snapshotDropRes.updates).toContainEqual(
        expect.objectContaining({
          sessionUpdate: "tool_call_update",
          toolCallId: "bg_bash_2",
          status: "completed"
        })
      )
    })

    it("clears undelivered flag when wake Turn delivers applyBackgroundTaskNotification before SubagentStopped", () => {
      const translator = new FrameTranslator(() => {})
      translator.startTurn()

      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            {
              op: "row.appended",
              row: { rowId: 4, kind: "toolCall", toolCallId: "call_1", toolName: "Agent", status: "running" }
            },
            {
              op: "row.appended",
              row: {
                rowId: 5,
                kind: "subagent",
                parentToolCallId: "call_1",
                subagentType: "Explore",
                status: "running",
                childSessionId: "child_1",
                backgrounded: true,
                workId: "agent_1"
              }
            },
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [{ workId: "agent_1", kind: "subagent", status: "running", childSessionId: "child_1" }]
              }
            },
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }
          ]
        }
      })

      // Wake Turn starts with applyBackgroundTaskNotification (toolCall upsert) + turnHeader(running) in one batch
      const wakeStart = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 4,
                kind: "toolCall",
                toolCallId: "call_1",
                toolName: "Agent",
                status: "success",
                output: { text: "Full report" }
              }
            },
            { op: "row.appended", row: { rowId: 10, kind: "turnHeader", state: "running" } }
          ]
        }
      })
      expect(wakeStart.updates).toHaveLength(0)

      // SubagentStopped arrives 1s later during the wake Turn — must NOT re-arm undelivered result
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 5,
                kind: "subagent",
                parentToolCallId: "call_1",
                subagentType: "Explore",
                status: "success",
                childSessionId: "child_1",
                backgrounded: true,
                workId: "agent_1"
              }
            },
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "agent_1", kind: "subagent", status: "resultPending", childSessionId: "child_1" }
                ]
              }
            }
          ]
        }
      })
      expect(translator.hasRunningBackgroundSubagents()).toBe(false)
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(false)
    })

    it("marks wake delivery when the turnHeader and the delivering upsert land in separate frames", () => {
      const translator = new FrameTranslator(() => {})
      translator.startTurn()

      // Launch turn spawns one background subagent and ends
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            {
              op: "row.appended",
              row: { rowId: 2, kind: "toolCall", toolCallId: "call_split", toolName: "Agent", status: "running" }
            },
            {
              op: "row.appended",
              row: {
                rowId: 3,
                kind: "subagent",
                parentToolCallId: "call_split",
                subagentType: "Explore",
                status: "running",
                childSessionId: "child_s",
                backgrounded: true,
                workId: "w_split"
              }
            },
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }
          ]
        }
      })

      // Subagent finishes before its wake Turn → marker armed
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 3,
                kind: "subagent",
                parentToolCallId: "call_split",
                subagentType: "Explore",
                status: "completed",
                childSessionId: "child_s",
                backgrounded: true,
                workId: "w_split"
              }
            }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Frame A: the wake Turn opens alone before the delivering upsert arrives
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 10, kind: "turnHeader", state: "running" } }]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Frame B: the applyBackgroundTaskNotification upsert arrives in a later frame -> clears marker
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 2,
                kind: "toolCall",
                toolCallId: "call_split",
                toolName: "Agent",
                status: "completed",
                output: { text: "Full report" }
              }
            }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(false)

      // A user prompt supersedes the open wake window: a toolCall launch ACK
      // inside that user Turn must not mark the new subagent as delivered.
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 20, kind: "userInput", text: "next" } },
            { op: "row.appended", row: { rowId: 21, kind: "turnHeader", state: "running" } },
            {
              op: "row.appended",
              row: { rowId: 22, kind: "toolCall", toolCallId: "call_user_bg", toolName: "Agent", status: "running" }
            },
            {
              op: "row.appended",
              row: {
                rowId: 23,
                kind: "subagent",
                parentToolCallId: "call_user_bg",
                subagentType: "Explore",
                status: "running",
                childSessionId: "child_u",
                backgrounded: true,
                workId: "w_user_bg"
              }
            }
          ]
        }
      })
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 22,
                kind: "toolCall",
                toolCallId: "call_user_bg",
                toolName: "Agent",
                status: "completed",
                output: { text: "Async agent launched" }
              }
            }
          ]
        }
      })
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 23,
                kind: "subagent",
                parentToolCallId: "call_user_bg",
                subagentType: "Explore",
                status: "completed",
                childSessionId: "child_u",
                backgrounded: true,
                workId: "w_user_bg"
              }
            }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)
    })

    it("does not leak wake delivery latch on mid-turn turnHeader upserts or across turn completion", () => {
      const translator = new FrameTranslator(() => {})
      translator.startTurn()

      // User launch turn opens (mirrors real daemon subagent.json [0], [2])
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            { op: "row.appended", row: { rowId: 2, kind: "userInput", text: "explore" } },
            { op: "state.updated", patch: { control: { phase: "running", activeWorks: [{ kind: "primaryTurn" }] } } }
          ]
        }
      })
      // Mid-turn turnHeader upsert on the same rowId without userInput + subagent launch
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: { rowId: 4, kind: "toolCall", toolCallId: "call_fast", toolName: "Agent", status: "running" }
            },
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            {
              op: "row.appended",
              row: {
                rowId: 5,
                kind: "subagent",
                parentToolCallId: "call_fast",
                subagentType: "Explore",
                status: "running",
                childSessionId: "ch_fast",
                backgrounded: true,
                workId: "w_fast"
              }
            }
          ]
        }
      })
      // Async launch ACK during user launch Turn must not mark call_fast delivered
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 4,
                kind: "toolCall",
                toolCallId: "call_fast",
                toolName: "Agent",
                status: "completed",
                output: { text: "Async agent launched successfully" }
              }
            }
          ]
        }
      })
      // Fast subagent settles before launch Turn completes -> must arm undelivered marker
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 5,
                kind: "subagent",
                parentToolCallId: "call_fast",
                subagentType: "Explore",
                status: "completed",
                childSessionId: "ch_fast",
                backgrounded: true,
                workId: "w_fast"
              }
            }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Turn completion batch containing a leading running upsert (mirrors subagent.json [56])
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } },
            { op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Outside any wake Turn, a stray toolCall upsert must not clear the marker
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: { rowId: 4, kind: "toolCall", toolCallId: "call_fast", toolName: "Agent", status: "completed" }
            }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)
    })

    it("expires an undelivered marker after TTL non-delivering turns, deduplicating paired and split terminal frames", () => {
      const translator = new FrameTranslator(() => {})
      translator.startTurn()

      // Launch turn spawns one background subagent and ends with paired terminal markers
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            {
              op: "row.appended",
              row: { rowId: 2, kind: "toolCall", toolCallId: "call_ttl", toolName: "Agent", status: "running" }
            },
            {
              op: "row.appended",
              row: {
                rowId: 3,
                kind: "subagent",
                parentToolCallId: "call_ttl",
                subagentType: "Explore",
                status: "running",
                childSessionId: "child_t",
                backgrounded: true,
                workId: "w_ttl"
              }
            },
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } },
            { op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }
          ]
        }
      })

      // Subagent finishes without a delivering wake -> marker armed
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 3,
                kind: "subagent",
                parentToolCallId: "call_ttl",
                subagentType: "Explore",
                status: "completed",
                childSessionId: "child_t",
                backgrounded: true,
                workId: "w_ttl"
              }
            }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Non-delivering wake turn 1 with paired terminal markers in one frame -> age 1
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 10, kind: "turnHeader", state: "running" } },
            {
              op: "row.appended",
              row: { rowId: 11, kind: "assistantText", text: "notification text, no upsert", state: "complete" }
            },
            { op: "row.upserted", row: { rowId: 10, kind: "turnHeader", state: "completedSuccess" } },
            { op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Non-delivering wake turn 2 with terminal markers split across two frames -> still only age 2
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 20, kind: "turnHeader", state: "running" } },
            { op: "row.upserted", row: { rowId: 20, kind: "turnHeader", state: "completedSuccess" } }
          ]
        }
      })
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [{ op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Non-delivering wake turn 3 reaches TTL=3 and expires the marker
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 30, kind: "turnHeader", state: "running" } },
            { op: "row.upserted", row: { rowId: 30, kind: "turnHeader", state: "completedSuccess" } },
            { op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(false)
    })

    it("does not expire queued subagents while sequential wake turns keep delivering earlier ones", () => {
      const translator = new FrameTranslator(() => {})
      translator.startTurn()

      const ids = ["a", "b", "c", "d"] as const
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            ...ids.flatMap((id, idx) => [
              {
                op: "row.appended",
                row: {
                  rowId: 10 + idx * 2,
                  kind: "toolCall",
                  toolCallId: `call_${id}`,
                  toolName: "Agent",
                  status: "running"
                }
              },
              {
                op: "row.appended",
                row: {
                  rowId: 11 + idx * 2,
                  kind: "subagent",
                  parentToolCallId: `call_${id}`,
                  subagentType: "Explore",
                  status: "running",
                  childSessionId: `ch_${id}`,
                  backgrounded: true,
                  workId: `w_${id}`
                }
              }
            ])
          ]
        }
      })
      // All 4 subagents finish during the launch Turn, then launch Turn ends
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            ...ids.map((id, idx) => ({
              op: "row.upserted",
              row: {
                rowId: 11 + idx * 2,
                kind: "subagent",
                parentToolCallId: `call_${id}`,
                subagentType: "Explore",
                status: "completed",
                childSessionId: `ch_${id}`,
                backgrounded: true,
                workId: `w_${id}`
              }
            })),
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } },
            { op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Drain all 4 sequentially — wake turns that deliver must not burn TTL for remaining queued items
      for (const [idx, id] of ids.entries()) {
        const headerId = 100 + idx
        translator.fold({
          payload: {
            kind: "deltas",
            deltas: [
              { op: "row.appended", row: { rowId: headerId, kind: "turnHeader", state: "running" } },
              {
                op: "row.upserted",
                row: {
                  rowId: 10 + idx * 2,
                  kind: "toolCall",
                  toolCallId: `call_${id}`,
                  toolName: "Agent",
                  status: "completed"
                }
              },
              { op: "row.upserted", row: { rowId: headerId, kind: "turnHeader", state: "completedSuccess" } },
              { op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }
            ]
          }
        })
        expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(idx < ids.length - 1)
      }
    })

    it("preserves armed TTL epoch when re-keying an undelivered marker from raw workId to toolCallId", () => {
      // Part 1: re-key preserves original armed epoch (does not reset TTL)
      const tExpire = new FrameTranslator(() => {})
      tExpire.startTurn()
      tExpire.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "w_rekey", kind: "subagent", status: "running", childSessionId: "ch_rekey" }
                ]
              }
            }
          ]
        }
      })
      // Transitions to resultPending before any subagent row binds workId -> toolCallId (armed at epoch 0)
      tExpire.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "w_rekey", kind: "subagent", status: "resultPending", childSessionId: "ch_rekey" }
                ]
              }
            },
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }
          ]
        }
      })
      expect(tExpire.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // One more non-delivering wake turn -> stalled completions = 2 (age 2)
      tExpire.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 10, kind: "turnHeader", state: "running" } },
            { op: "row.upserted", row: { rowId: 10, kind: "turnHeader", state: "completedSuccess" } }
          ]
        }
      })
      expect(tExpire.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Subagent row arrives now and re-keys "w_rekey" -> "call_rekey" keeping armedAt = 0
      tExpire.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 5,
                kind: "subagent",
                parentToolCallId: "call_rekey",
                subagentType: "Explore",
                status: "completed",
                childSessionId: "ch_rekey",
                backgrounded: true,
                workId: "w_rekey"
              }
            }
          ]
        }
      })
      expect(tExpire.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Next non-delivering turn reaches age 3 from the original armedAt=0 and expires it
      tExpire.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 20, kind: "turnHeader", state: "running" } },
            { op: "row.upserted", row: { rowId: 20, kind: "turnHeader", state: "completedSuccess" } }
          ]
        }
      })
      expect(tExpire.hasUndeliveredBackgroundSubagentResult()).toBe(false)

      // Part 2: after re-keying, a delivering wake Turn matching toolCallId clears the marker
      const tDeliver = new FrameTranslator(() => {})
      tDeliver.startTurn()
      tDeliver.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "w_rekey2", kind: "subagent", status: "running", childSessionId: "ch_rekey2" }
                ]
              }
            }
          ]
        }
      })
      tDeliver.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "w_rekey2", kind: "subagent", status: "resultPending", childSessionId: "ch_rekey2" }
                ]
              }
            },
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } }
          ]
        }
      })
      tDeliver.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 5,
                kind: "subagent",
                parentToolCallId: "call_rekey2",
                subagentType: "Explore",
                status: "completed",
                childSessionId: "ch_rekey2",
                backgrounded: true,
                workId: "w_rekey2"
              }
            }
          ]
        }
      })
      expect(tDeliver.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      tDeliver.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 10, kind: "turnHeader", state: "running" } },
            {
              op: "row.upserted",
              row: { rowId: 2, kind: "toolCall", toolCallId: "call_rekey2", toolName: "Agent", status: "completed" }
            }
          ]
        }
      })
      expect(tDeliver.hasUndeliveredBackgroundSubagentResult()).toBe(false)
    })

    it("reopens a settled child subscription when a subagent is resumed via SendMessage", () => {
      const translator = new FrameTranslator(() => {})
      translator.startTurn()

      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 5,
                kind: "subagent",
                parentToolCallId: "call_r1",
                subagentType: "Explore",
                status: "running",
                childSessionId: "child_r1",
                backgrounded: true,
                workId: "agent_r1"
              }
            }
          ]
        }
      })
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 5,
                kind: "subagent",
                parentToolCallId: "call_r1",
                subagentType: "Explore",
                status: "success",
                childSessionId: "child_r1",
                backgrounded: true,
                workId: "agent_r1"
              }
            }
          ]
        }
      })
      expect(translator.hasRunningBackgroundSubagents()).toBe(false)

      // Resume the same subagent row
      const resumed = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 5,
                kind: "subagent",
                parentToolCallId: "call_r1",
                subagentType: "Explore",
                status: "running",
                summaryText: "Follow-up task",
                childSessionId: "child_r1",
                backgrounded: true,
                workId: "agent_r1"
              }
            }
          ]
        }
      })
      expect(resumed.newChildren).toEqual(["child_r1"])
      expect(translator.hasRunningBackgroundSubagents()).toBe(true)

      const childUpdate = translator.foldChild("child_r1", {
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 2, kind: "assistantText", text: "Resumed output" } }]
        }
      })
      expect(childUpdate.updates).toHaveLength(1)
      expect(childUpdate.updates[0]!.rawOutput).toEqual({ text: "Resumed output" })

      // Populate runningBackgroundSubagentWorks (both via workId and via childSessionId fallback)
      // so we prove settleChild clears BOTH runningSubagentRows AND runningBackgroundSubagentWorks.
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "agent_r1", kind: "subagent", status: "running", childSessionId: "child_r1" },
                  { kind: "subagent", status: "running", childSessionId: "child_r1" }
                ]
              }
            }
          ]
        }
      })
      expect(translator.hasRunningBackgroundSubagents()).toBe(true)

      // settleChild clears runningSubagentRows & runningBackgroundSubagentWorks
      expect(translator.settleChild("child_r1")).toBe(true)
      expect(translator.hasRunningBackgroundSubagents()).toBe(false)
    })

    it("covers snapshot backgroundWorks, workId preservation across upserts, same-batch turn start, and phase=running wake delivery", () => {
      const translator = new FrameTranslator(() => {})
      translator.startTurn()

      // 1. envelope.snapshot.backgroundWorks with workId omitted falls back to childSessionId
      translator.fold({
        payload: {
          kind: "snapshot",
          snapshot: {
            backgroundWorks: [{ kind: "subagent", status: "running", childSessionId: "child_snap" }]
          }
        }
      })
      expect(translator.hasRunningBackgroundSubagents()).toBe(true)

      // Clear snapshot entry via empty backgroundWorks patch
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [{ op: "state.updated", patch: { backgroundWorks: [] } }]
        }
      })
      expect(translator.hasRunningBackgroundSubagents()).toBe(false)

      // 2. Subsequent row.upserted omitting workId preserves prevRunningEntry.workId so settle clears it
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 30,
                kind: "subagent",
                parentToolCallId: "call_keep",
                subagentType: "Explore",
                status: "running",
                childSessionId: "child_keep",
                backgrounded: true,
                workId: "work_keep"
              }
            },
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "work_keep", kind: "subagent", status: "running", childSessionId: "child_keep" }
                ]
              }
            }
          ]
        }
      })
      // Upsert while still running omits workId and backgrounded
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 30,
                kind: "subagent",
                parentToolCallId: "call_keep",
                subagentType: "Explore",
                status: "running",
                summaryText: "Still working",
                childSessionId: "child_keep"
              }
            }
          ]
        }
      })
      expect(translator.hasRunningBackgroundSubagents()).toBe(true)

      // Settling upsert also omits workId: preserved work_keep is removed from runningBackgroundSubagentWorks
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 30,
                kind: "subagent",
                parentToolCallId: "call_keep",
                subagentType: "Explore",
                status: "success",
                childSessionId: "child_keep"
              }
            },
            { op: "state.updated", patch: { control: { phase: "completedSuccess", activeWorks: [] } } }
          ]
        }
      })
      expect(translator.hasForegroundTurn()).toBe(false)
      expect(translator.hasRunningBackgroundSubagents()).toBe(false)
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // 3. Wake Turn opening via state.updated control.phase="running" (no turnHeader row, no upserts)
      //    keeps the marker — it holds the prompt open for the delivery still owed (bridge prompts
      //    reset translator state via startTurn instead; a wake without upserts must not clear)
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [{ op: "state.updated", patch: { control: { phase: "running" } } }]
        }
      })
      expect(translator.hasForegroundTurn()).toBe(true)
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // 4. Wake delivery (toolCall upsert in the opening batch) clears only the delivered marker
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 41, kind: "turnHeader", state: "running" } },
            {
              op: "row.upserted",
              row: { rowId: 31, kind: "toolCall", toolCallId: "call_keep", toolName: "Agent", status: "completed" }
            }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(false)

      // 5. Same-batch turnHeader("running") + backgroundWorks running->resultPending adds no new marker
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "work_same", kind: "subagent", status: "running", childSessionId: "child_same" }
                ]
              }
            }
          ]
        }
      })
      expect(translator.hasRunningBackgroundSubagents()).toBe(true)
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 40, kind: "turnHeader", state: "running" } },
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "work_same", kind: "subagent", status: "resultPending", childSessionId: "child_same" }
                ]
              }
            }
          ]
        }
      })
      expect(translator.hasRunningBackgroundSubagents()).toBe(false)
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(false)
    })

    it("keeps turnComplete false when Turn-end and Wake-Turn-start arrive in the same frame batch", () => {
      const translator = new FrameTranslator(() => {})
      // Wake 1 streams assistant text + deferred thought
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "state.updated", patch: { control: { phase: "running" } } },
            { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            { op: "row.appended", row: { rowId: 2, kind: "assistantText", text: "กำลังรอ Spec", state: "streaming" } },
            { op: "row.appended", row: { rowId: 3, kind: "reasoning", text: "deferred thought", state: "streaming" } }
          ]
        }
      })
      expect(translator.isAssistantStreaming()).toBe(true)

      // In the same batch: Wake 1 completes AND Wake 2 starts (ZCode fast wake transition)
      const res = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.upserted", row: { rowId: 1, kind: "turnHeader", state: "completedSuccess" } },
            { op: "state.updated", patch: { control: { phase: "completedSuccess" } } },
            { op: "state.updated", patch: { control: { phase: "running" } } },
            { op: "row.appended", row: { rowId: 4, kind: "turnHeader", state: "running" } }
          ]
        }
      })

      expect(res.turnComplete).toBe(false)
      expect(res.turnFailed).toBe(false)
      expect(res.turnCancelled).toBe(false)
      expect(translator.hasForegroundTurn()).toBe(true)
      expect(translator.isAssistantStreaming()).toBe(false)
      expect(
        res.updates.some(
          (u) =>
            u.sessionUpdate === "agent_thought_chunk" &&
            !Array.isArray(u.content) &&
            u.content?.text === "deferred thought"
        )
      ).toBe(true)
    })

    it("tracks undelivered results per background subagent across consecutive wakes", () => {
      const translator = new FrameTranslator(() => {})
      // Parent spawns two background subagents: call_traj & call_spec
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            {
              op: "row.appended",
              row: {
                rowId: 2,
                kind: "toolCall",
                toolCallId: "call_traj",
                name: "Agent",
                status: "running"
              }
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
              row: {
                rowId: 4,
                kind: "toolCall",
                toolCallId: "call_spec",
                name: "Agent",
                status: "running"
              }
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
            }
          ]
        }
      })

      // Both subagents finish via row.upserted before their wake Turns run
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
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
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Wake 2 starts delivering ONLY call_traj via applyBackgroundTaskNotification toolCall upsert
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 10, kind: "turnHeader", state: "running" } },
            {
              op: "row.upserted",
              row: {
                rowId: 2,
                kind: "toolCall",
                toolCallId: "call_traj",
                name: "Agent",
                status: "completed"
              }
            }
          ]
        }
      })
      // call_spec is still undelivered!
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Wake 3 delivers call_spec
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 11, kind: "turnHeader", state: "running" } },
            {
              op: "row.upserted",
              row: {
                rowId: 4,
                kind: "toolCall",
                toolCallId: "call_spec",
                name: "Agent",
                status: "completed"
              }
            }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(false)
    })

    it("keeps the other subagent's undelivered marker when a wake Turn opens without any toolCall upserts", () => {
      const translator = new FrameTranslator(() => {})
      // Two background subagents finish before their wake Turns
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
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
            }
          ]
        }
      })
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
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
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // Wake 2 opens WITHOUT toolCall upserts (the notification delivered as
      // text only): call_spec's marker must survive — a blanket clear here
      // would let the prompt close while call_spec's delivery is still owed
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 10, kind: "turnHeader", state: "running" } }]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // A later wake delivering call_traj via upsert clears only its own marker
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 11, kind: "turnHeader", state: "running" } },
            {
              op: "row.upserted",
              row: { rowId: 2, kind: "toolCall", toolCallId: "call_traj", name: "Agent", status: "completed" }
            }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)
    })

    it("keeps undelivered flag across settleChild; wake Turns keep it, a user prompt clears it", () => {
      const translator = new FrameTranslator(() => {})
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            {
              op: "row.appended",
              row: {
                rowId: 2,
                kind: "subagent",
                parentToolCallId: "call_c1",
                subagentType: "Explore",
                status: "running",
                childSessionId: "ch_c1",
                backgrounded: true,
                workId: "w_c1"
              }
            },
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [{ workId: "w_c1", kind: "subagent", status: "running", childSessionId: "ch_c1" }]
              }
            }
          ]
        }
      })

      // Child stream settles before parent SubagentStopped arrives
      expect(translator.settleChild("ch_c1")).toBe(true)
      expect(translator.hasRunningBackgroundSubagents()).toBe(false)
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // A wake Turn opens without an applyBackgroundTaskNotification row -> the
      // queue survives: its marker is what holds the prompt open for the
      // subagent still owed a delivery
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 3, kind: "turnHeader", state: "running" } }]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(true)

      // A fresh user prompt (userInput row) opens a Turn -> the stale queue clears
      translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 4, kind: "userInput", text: "next prompt" } },
            { op: "row.appended", row: { rowId: 5, kind: "turnHeader", state: "running" } }
          ]
        }
      })
      expect(translator.hasUndeliveredBackgroundSubagentResult()).toBe(false)
    })
  })

  describe("context compaction timelineMarker translation", () => {
    it("translates compact timelineMarker lifecycle (running -> success, noop, failed, cancelled)", () => {
      const translator = new FrameTranslator(() => {})

      const running = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 10,
                entityId: "op-compact-1",
                kind: "timelineMarker",
                lane: "assistantWork",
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
      expect(running.hasActiveWork).toBe(true)
      expect(running.updates).toEqual([
        {
          sessionUpdate: "compaction_update",
          compactionId: "op-compact-1",
          status: "in_progress",
          _meta: { zcode: { origin: "manual" } }
        }
      ])

      const completed = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.upserted",
              row: {
                rowId: 10,
                entityId: "op-compact-1",
                kind: "timelineMarker",
                lane: "assistantWork",
                marker: {
                  type: "compact",
                  origin: "manual",
                  status: "success",
                  tokensBefore: 120_000,
                  tokensAfter: 18_500
                }
              }
            },
            {
              op: "state.updated",
              patch: {
                control: { activeWorks: [] },
                usage: { contextWindow: { usedTokens: 18_500, maxTokens: 1_000_000 } }
              }
            }
          ]
        }
      })
      expect(completed.hasActiveWork).toBe(false)
      expect(completed.updates).toEqual([
        {
          sessionUpdate: "compaction_update",
          compactionId: "op-compact-1",
          status: "completed",
          summary: [{ type: "text", text: "Compacted context from 120,000 to 18,500 tokens." }],
          _meta: { zcode: { origin: "manual", tokensBefore: 120_000, tokensAfter: 18_500 } }
        },
        {
          sessionUpdate: "usage_update",
          used: 18_500,
          size: 1_000_000
        }
      ])

      const noop = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 11,
                kind: "timelineMarker",
                marker: { type: "compact", origin: "auto", status: "noop" }
              }
            }
          ]
        }
      })
      expect(noop.updates).toEqual([
        {
          sessionUpdate: "compaction_update",
          compactionId: "compact_11",
          status: "completed",
          summary: [{ type: "text", text: "Context is already compact." }],
          _meta: { zcode: { origin: "auto", noop: true } }
        }
      ])

      const failed = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 12,
                entityId: "op-compact-err",
                kind: "timelineMarker",
                marker: { type: "compact", origin: "manual", status: "failed", error: "model overloaded" }
              }
            }
          ]
        }
      })
      expect(failed.updates).toEqual([
        {
          sessionUpdate: "compaction_update",
          compactionId: "op-compact-err",
          status: "failed",
          error: "model overloaded",
          _meta: { zcode: { origin: "manual" } }
        }
      ])

      const cancelled = translator.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: {
                rowId: 13,
                entityId: "op-compact-cancel",
                kind: "timelineMarker",
                marker: { type: "compact", origin: "auto", status: "cancelled" }
              }
            },
            {
              op: "row.appended",
              row: {
                rowId: 14,
                kind: "timelineMarker",
                marker: { type: "modelChange", toProvider: "zai", toModel: "glm-5", toThought: "max" }
              }
            }
          ]
        }
      })
      expect(cancelled.updates).toEqual([
        {
          sessionUpdate: "compaction_update",
          compactionId: "op-compact-cancel",
          status: "cancelled",
          _meta: { zcode: { origin: "auto" } }
        }
      ])
      expect(translator.debugSummary()).toBe("ops=- kinds=-")
    })
  })

  describe("resync snapshot rows.window turnHeader folding", () => {
    const snapshotFrame = (rows: unknown[]) => ({
      wireVersion: 3,
      kind: "complete",
      deliveryKind: "online",
      topic: "conversation/sess-1",
      frame: {
        topic: "conversation/sess-1",
        fromSeq: 0,
        toSeq: 5,
        payload: {
          kind: "snapshot",
          snapshot: { rows: { window: rows } }
        }
      }
    })

    it("completes, fails, or cancels an active turn when the replayed snapshot matches activeTurnHeaderRowId", () => {
      // 1. completedSuccess
      const t1 = new FrameTranslator(() => {})
      t1.startTurn()
      t1.fold({
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 42, kind: "turnHeader", state: "running" } }]
        }
      })
      expect(t1.hasActiveTurnHeader()).toBe(true)
      const done = t1.fold(
        snapshotFrame([
          { rowId: 10, kind: "turnHeader", state: "completedSuccess" },
          { rowId: 42, kind: "turnHeader", state: "completedSuccess" }
        ])
      )
      expect(done.turnComplete).toBe(true)
      expect(done.turnFailed).toBe(false)
      expect(done.turnCancelled).toBe(false)
      expect(done.hasActiveWork).toBe(false)
      expect(t1.hasForegroundTurn()).toBe(false)
      expect(t1.hasActiveTurnHeader()).toBe(false)

      // 2. failed with error message
      const t2 = new FrameTranslator(() => {})
      t2.startTurn()
      t2.fold({
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 7, kind: "turnHeader", state: "running" } }]
        }
      })
      const failed = t2.fold(
        snapshotFrame([{ rowId: 7, kind: "turnHeader", state: "failed", error: { message: "provider exploded" } }])
      )
      expect(failed.turnComplete).toBe(true)
      expect(failed.turnFailed).toBe(true)
      expect(failed.errorMessage).toBe("provider exploded")
      expect(failed.hasActiveWork).toBe(false)

      // 3. cancelled
      const t3 = new FrameTranslator(() => {})
      t3.startTurn()
      t3.fold({
        payload: {
          kind: "deltas",
          deltas: [{ op: "row.appended", row: { rowId: 8, kind: "turnHeader", state: "running" } }]
        }
      })
      const cancelled = t3.fold(snapshotFrame([{ rowId: 8, kind: "turnHeader", state: "cancelled" }]))
      expect(cancelled.turnComplete).toBe(true)
      expect(cancelled.turnCancelled).toBe(true)
      expect(cancelled.hasActiveWork).toBe(false)
    })

    it("ignores historical turnHeader rows and keeps a still-running snapshot turn open", () => {
      const t = new FrameTranslator(() => {})
      t.startTurn()
      t.setExpectedSourceCommandId("cmd-current")

      // Historical completed turn with neither matching rowId nor sourceCommandId must not end current turn
      const historyOnly = t.fold(
        snapshotFrame([{ rowId: 1, kind: "turnHeader", sourceCommandId: "cmd-old", state: "completedSuccess" }])
      )
      expect(historyOnly.turnComplete).toBe(false)
      expect(t.hasForegroundTurn()).toBe(true)
      expect(t.hasActiveTurnHeader()).toBe(false)

      // Opening turnHeader running in snapshot matches expectedSourceCommandId and tracks activeTurnHeaderRowId
      const running = t.fold(
        snapshotFrame([
          { rowId: 1, kind: "turnHeader", sourceCommandId: "cmd-old", state: "completedSuccess" },
          { rowId: 9, kind: "turnHeader", sourceCommandId: "cmd-current", state: "running" }
        ])
      )
      expect(running.turnComplete).toBe(false)
      expect(running.hasActiveWork).toBe(true)
      expect(t.hasForegroundTurn()).toBe(true)
      expect(t.hasActiveTurnHeader()).toBe(true)

      // Subsequent snapshot while still running keeps turn open
      const stillRunning = t.fold(snapshotFrame([{ rowId: 9, kind: "turnHeader", state: "running" }]))
      expect(stillRunning.turnComplete).toBe(false)
      expect(stillRunning.hasActiveWork).toBe(true)
    })

    it("completes a turn via expectedSourceCommandId when all live deltas were lost", () => {
      const t = new FrameTranslator(() => {})
      t.startTurn()
      t.setExpectedSourceCommandId("cmd-0-frames")
      const done = t.fold(
        snapshotFrame([{ rowId: 55, kind: "turnHeader", sourceCommandId: "cmd-0-frames", state: "completedSuccess" }])
      )
      expect(done.turnComplete).toBe(true)
      expect(done.hasActiveWork).toBe(false)
      expect(t.hasForegroundTurn()).toBe(false)
    })

    it("seeds historical assistant/reasoning rows from snapshot.rows.window so row.upserted does not re-emit old text", () => {
      const t = new FrameTranslator(() => {})
      // Initial subscribe snapshot on session/load (before startTurn)
      const snapRes = t.fold(
        snapshotFrame([
          { rowId: 10, turnId: "t27", kind: "turnHeader", sourceCommandId: "cmd-27", state: "completedSuccess" },
          {
            rowId: 11,
            turnId: "t27",
            kind: "reasoning",
            text: "Thinking from turn 27",
            state: "complete"
          },
          {
            rowId: 12,
            turnId: "t27",
            kind: "assistantText",
            text: "สถานะตอนนี้: yarn test:changed ผ่านแล้ว",
            state: "complete",
            actions: { canRetry: true, canFork: true }
          },
          {
            rowId: 13,
            turnId: "t26",
            kind: "assistantText",
            text: "Earlier failed step",
            state: "failed"
          }
        ])
      )
      expect(snapRes.updates).toHaveLength(0)

      // Next turn starts; daemon emits row.upserted on row 12 (canRetry cleared) and row 13
      t.startTurn()
      t.setExpectedSourceCommandId("cmd-28")
      const onStart = t.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              rowId: 14,
              op: "row.appended",
              row: { rowId: 14, turnId: "t28", kind: "turnHeader", sourceCommandId: "cmd-28", state: "running" }
            },
            {
              op: "row.upserted",
              row: {
                rowId: 12,
                turnId: "t27",
                kind: "assistantText",
                text: "สถานะตอนนี้: yarn test:changed ผ่านแล้ว",
                state: "complete",
                actions: { canFork: true }
              }
            },
            {
              op: "row.upserted",
              row: {
                rowId: 13,
                turnId: "t26",
                kind: "assistantText",
                text: "Earlier failed step",
                state: "failed"
              }
            }
          ]
        }
      })
      expect(onStart.updates.filter((u) => u.sessionUpdate === "agent_message_chunk")).toHaveLength(0)
      expect(onStart.turnFailed).toBe(false)
      expect(onStart.assistantSettled).toBe(false)

      // Subsequent text in the new turn still streams normally
      const newReply = t.fold({
        payload: {
          kind: "deltas",
          deltas: [
            {
              op: "row.appended",
              row: { rowId: 15, turnId: "t28", kind: "assistantText", text: "ยังไม่เสร็จครับ", state: "streaming" }
            }
          ]
        }
      })
      expect(newReply.updates).toEqual([
        { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "ยังไม่เสร็จครับ" } }
      ])
    })

    it("prunes stale runningSubagentRows and reconciles settled snapshot.control on resync", () => {
      const t = new FrameTranslator(() => {})
      t.startTurn()
      t.fold({
        payload: {
          kind: "deltas",
          deltas: [
            { op: "row.appended", row: { rowId: 1, kind: "turnHeader", state: "running" } },
            {
              op: "row.appended",
              row: {
                rowId: 2,
                kind: "subagent",
                parentToolCallId: "call_stale",
                subagentType: "Explore",
                status: "running",
                childSessionId: "child_stale",
                backgrounded: true,
                workId: "w_stale"
              }
            },
            {
              op: "state.updated",
              patch: {
                backgroundWorks: [
                  { workId: "w_stale", kind: "subagent", status: "running", childSessionId: "child_stale" }
                ]
              }
            }
          ]
        }
      })
      expect(t.hasRunningBackgroundWork()).toBe(true)

      // Resync snapshot reports control settled + empty backgroundWorks (missed completion frames)
      const resync = t.fold({
        payload: {
          kind: "snapshot",
          snapshot: {
            control: { phase: "completedSuccess", activeWorks: [] },
            pendingInteractions: [],
            backgroundWorks: [],
            rows: {
              window: [
                { rowId: 1, kind: "turnHeader", state: "completedSuccess" },
                { rowId: 2, kind: "subagent", status: "success", childSessionId: "child_stale" }
              ]
            }
          }
        }
      })
      expect(resync.turnComplete).toBe(true)
      expect(resync.hasActiveWork).toBe(false)
      expect(t.hasRunningBackgroundWork()).toBe(false)
      expect(t.hasRunningBackgroundSubagents()).toBe(false)
    })
  })
})

describe("parseQuotaResetAt & extractTurnErrorData", () => {
  const nowMs = Date.parse("2026-12-18T21:28:14.113Z")

  it("parses English and Chinese BigModel/z.ai quota reset timestamps as UTC+8", () => {
    expect(
      parseQuotaResetAt(
        "[1308][Usage limit reached for 5 hour. Your limit will reset at 2026-12-19 07:24:23][20261219052813]",
        nowMs
      )
    ).toBe("2026-12-18T23:24:23.000Z")
    expect(parseQuotaResetAt("[1308][您的限额将在 2026-12-19 07:24:23 重置。]", nowMs)).toBe("2026-12-18T23:24:23.000Z")
  })

  it("ignores timestamps without reset keywords or outside the plausibility window", () => {
    expect(parseQuotaResetAt("server log at 2026-12-19 07:24:23", nowMs)).toBeUndefined()
    expect(parseQuotaResetAt("reset at 2026-12-10 00:00:00", nowMs)).toBeUndefined()
    expect(parseQuotaResetAt("reset at 2027-03-01 00:00:00", nowMs)).toBeUndefined()
  })

  it("classifies terminal quota errors as usage_limit while leaving retryable rate limits unclassified", () => {
    expect(
      extractTurnErrorData(
        {
          type: "AiSdkModelAdapterError",
          code: "model_rate_limited",
          message: "[1308][Usage limit reached for 5 hour. Your limit will reset at 2026-12-19 07:24:23]",
          attribution: {
            reason: "rate_limited",
            statusCode: 429,
            providerErrorCode: "1308",
            retryable: false
          }
        },
        undefined,
        nowMs
      )
    ).toEqual({
      class: "usage_limit",
      code: "model_rate_limited",
      type: "AiSdkModelAdapterError",
      reason: "rate_limited",
      statusCode: 429,
      providerErrorCode: "1308",
      retryable: false,
      resetAt: "2026-12-18T23:24:23.000Z"
    })

    expect(
      extractTurnErrorData(
        {
          code: "model_rate_limited",
          attribution: { reason: "rate_limited", statusCode: 429, retryable: true }
        },
        "reset at 2026-12-19 07:24:23",
        nowMs
      )
    ).toEqual({
      code: "model_rate_limited",
      reason: "rate_limited",
      statusCode: 429,
      retryable: true
    })

    expect(extractTurnErrorData("plain error string", undefined, nowMs)).toBeUndefined()
    expect(extractTurnErrorData({ message: "only message" }, undefined, nowMs)).toBeUndefined()
  })
})
