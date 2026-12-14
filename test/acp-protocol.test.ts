import { describe, expect, test } from "bun:test"
import {
  buildAvailableCommands,
  buildInitializeResult,
  decodeMcpServers,
  ensureCompactCommand,
  McpServerSchema,
  parseClientCapabilities,
  parseCompactCommand
} from "../src/acp/protocol.ts"
import { toDaemonMcpServer } from "../src/serve/session.ts"
import { Schema } from "effect"

// These tests expect loopback http/sse servers to pass through untouched.
// Pin the stdio relay to "not installed" so the outcome does not depend on
// whether scripts/install.sh has run on this machine.
process.env.ZCODE_SERVE_ACP_HTTP2STDIO_NODE = "/nonexistent/zcode-relay-test/node.exe"
process.env.ZCODE_SERVE_ACP_HTTP2STDIO_SCRIPT = "/nonexistent/zcode-relay-test/mcp-stdio-relay.mjs"

describe("ACP protocol - MCP capabilities and schema", () => {
  test("buildInitializeResult advertises dual v1/v2 capabilities with protocolVersion 2", () => {
    const init = buildInitializeResult()
    expect(init.protocolVersion).toBe(2)
    expect("info" in init).toBe(true)
    expect(init.info.name).toBe("zcode-serve-acp")
    expect(init.info.title).toBe("ZCode (serve daemon)")
    expect(init.capabilities.loadSession).toBe(true)
    expect(init.capabilities.sessionCapabilities.resume).toBeDefined()
    expect(init.capabilities.sessionCapabilities.close).toBeDefined()
    expect(init.capabilities.promptCapabilities).toEqual({
      audio: false,
      embeddedContext: false,
      image: true
    })
    expect(init.capabilities.mcpCapabilities).toEqual({
      http: true,
      sse: true
    })

    // v1 compat fields
    expect(init.agentInfo).toEqual(init.info)
    expect(init.agentCapabilities).toEqual(init.capabilities)
  })

  test("buildInitializeResult returns v1 when the client asks for v1", () => {
    const init = buildInitializeResult(1)
    expect(init.protocolVersion).toBe(1)
    expect(init.agentInfo).toEqual(init.info)
    expect(init.agentCapabilities).toEqual(init.capabilities)
  })

  test("McpServerSchema validates HTTP, SSE, and Stdio schemas", () => {
    const decode = Schema.decodeUnknownSync(McpServerSchema)

    // HTTP
    const http = decode({
      type: "http",
      name: "t3-code",
      url: "http://127.0.0.1:41234",
      headers: [{ name: "Authorization", value: "Bearer secret" }]
    })
    expect(http.type).toBe("http")
    expect(http.name).toBe("t3-code")

    // SSE
    const sse = decode({
      type: "sse",
      name: "sse-server",
      url: "http://127.0.0.1:41235/sse"
    })
    expect(sse.type).toBe("sse")
    expect(sse.name).toBe("sse-server")

    // Stdio with type: "stdio"
    const stdio1 = decode({
      type: "stdio",
      name: "stdio-server",
      command: "/usr/bin/tool",
      args: ["--mode", "daemon"],
      env: [{ name: "ENV_VAR", value: "1" }]
    })
    expect(stdio1.name).toBe("stdio-server")
    expect("command" in stdio1 && stdio1.command).toBe("/usr/bin/tool")

    // Stdio without type (ACP v1 compat)
    const stdio2 = decode({
      name: "stdio-v1",
      command: "node",
      args: ["server.js"]
    })
    expect(stdio2.name).toBe("stdio-v1")
    expect("command" in stdio2 && stdio2.command).toBe("node")
  })

  test("decodeMcpServers filters out malformed or foreign entries safely without throwing", () => {
    const rawList = [
      {
        type: "http",
        name: "valid-http",
        url: "http://localhost:8080",
        headers: [{ name: "H", value: "V" }]
      },
      // Missing url
      { type: "http", name: "bad-http" },
      // Foreign type (e.g. acp server transport not supported)
      { type: "acp", name: "foreign-acp", serverId: "srv-1" },
      // Stdio valid
      {
        type: "stdio",
        name: "valid-stdio",
        command: "bun",
        args: ["run"]
      },
      // Non-object
      null,
      123,
      "not-an-object"
    ]

    const decoded = decodeMcpServers(rawList)
    expect(decoded).toHaveLength(2)
    expect(decoded[0]!.name).toBe("valid-http")
    expect(decoded[1]!.name).toBe("valid-stdio")

    // Non-array input returns empty array safely
    expect(decodeMcpServers(null)).toEqual([])
    expect(decodeMcpServers(undefined)).toEqual([])
    expect(decodeMcpServers({})).toEqual([])
  })

  test("toDaemonMcpServer maps to zcodeProtocolMcpServerSchema format", () => {
    // HTTP
    const httpDaemon = toDaemonMcpServer({
      type: "http",
      name: "t3-code",
      url: "http://127.0.0.1:4000",
      headers: [{ name: "Authorization", value: "Bearer 123" }]
    })
    expect(httpDaemon).toEqual({
      name: "t3-code",
      type: "http",
      url: "http://127.0.0.1:4000",
      headers: [{ name: "Authorization", value: "Bearer 123" }],
      isolation: "session",
      alwaysLoad: true
    })

    // HTTP with missing headers defaults to []
    const httpNoHeaders = toDaemonMcpServer({
      type: "http",
      name: "t3-code-no-headers",
      url: "http://127.0.0.1:4000"
    })
    expect("headers" in httpNoHeaders && httpNoHeaders.headers).toEqual([])

    // SSE
    const sseDaemon = toDaemonMcpServer({
      type: "sse",
      name: "sse-tool",
      url: "http://127.0.0.1:4000/sse",
      headers: [{ name: "X-Header", value: "test" }]
    })
    expect(sseDaemon).toEqual({
      name: "sse-tool",
      type: "sse",
      url: "http://127.0.0.1:4000/sse",
      headers: [{ name: "X-Header", value: "test" }],
      isolation: "session",
      alwaysLoad: true
    })

    // Stdio
    const stdioDaemon = toDaemonMcpServer({
      type: "stdio",
      name: "cli-tool",
      command: "/path/to/bin",
      args: ["--arg1"],
      env: [{ name: "FOO", value: "BAR" }]
    })
    expect(stdioDaemon).toEqual({
      name: "cli-tool",
      command: "/path/to/bin",
      args: ["--arg1"],
      env: [{ name: "FOO", value: "BAR" }],
      isolation: "session",
      alwaysLoad: true
    })

    // Stdio with missing args/env defaults to []
    const stdioEmpty = toDaemonMcpServer({
      name: "cli-bare",
      command: "/bin/true"
    })
    expect("args" in stdioEmpty && stdioEmpty.args).toEqual([])
    expect("env" in stdioEmpty && stdioEmpty.env).toEqual([])
  })

  test("parseClientCapabilities handles v2 and v1 session.compaction opt-in", () => {
    expect(parseClientCapabilities({})).toEqual({ protocolVersion: 2, supportsCompactionUpdates: true })
    expect(parseClientCapabilities({ protocolVersion: 2 })).toEqual({
      protocolVersion: 2,
      supportsCompactionUpdates: true
    })
    expect(parseClientCapabilities({ protocolVersion: 1 })).toEqual({
      protocolVersion: 1,
      supportsCompactionUpdates: false
    })
    expect(
      parseClientCapabilities({ protocolVersion: 1, clientCapabilities: { session: { compaction: {} } } })
    ).toEqual({ protocolVersion: 1, supportsCompactionUpdates: true })
    expect(
      parseClientCapabilities({ protocolVersion: 1, clientCapabilities: { session: { compaction: null } } })
    ).toEqual({ protocolVersion: 1, supportsCompactionUpdates: false })
  })

  test("ensureCompactCommand and buildAvailableCommands format commands for v1 and v2", () => {
    const withCompact = ensureCompactCommand([{ name: "goal", description: "Set goal" }])
    expect(withCompact.map((c) => c.name)).toEqual(["goal", "compact"])
    expect(ensureCompactCommand([{ name: "Compact", description: "Existing" }])).toEqual([
      { name: "Compact", description: "Existing" }
    ])

    const v2Cmds = buildAvailableCommands(withCompact, [{ name: "tdd" }], { protocolVersion: 2 })
    expect(v2Cmds).toEqual([
      { type: "command", name: "goal", description: "Set goal" },
      { type: "command", name: "compact", description: "Compact the current conversation context." },
      { type: "command", name: "$tdd", description: "" }
    ])
  })

  test("parseCompactCommand parses /compact with and without instructions", () => {
    expect(parseCompactCommand("/compact")).toEqual({})
    expect(parseCompactCommand("  /compact  ")).toEqual({})
    expect(parseCompactCommand("/compact preserve API types")).toEqual({ instructions: "preserve API types" })
    expect(parseCompactCommand("/compaction")).toBeUndefined()
    expect(parseCompactCommand("please compact this")).toBeUndefined()
  })
})
