import { afterEach, describe, expect, test } from "bun:test"
import { existsSync } from "node:fs"
import path from "node:path"
import { toDaemonMcpServer, toWindowsPath } from "../src/serve/session.ts"

const repo = path.resolve(import.meta.dir, "..")
// Readiness only checks presence, so any existing file stands in for
// node.exe; the relay script is the repo's real one.
const EXISTING_FILE = process.execPath
const RELAY_SCRIPT = path.join(repo, "assets", "mcp-stdio-relay.mjs")
// Where scripts/install.sh copies the relay on this machine — present only
// after a real install, so the /mnt/ conversion test skips when it is not.
const INSTALLED_RELAY = "/mnt/c/Users/jame1/OpenBot/Shared/zcode-serve-acp/mcp-stdio-relay.mjs"

const NODE_ENV = "ZCODE_SERVE_ACP_HTTP2STDIO_NODE"
const SCRIPT_ENV = "ZCODE_SERVE_ACP_HTTP2STDIO_SCRIPT"

const savedNode = process.env[NODE_ENV]
const savedScript = process.env[SCRIPT_ENV]

const setRelayEnv = (node: string | undefined, script: string | undefined): void => {
  if (node === undefined) delete process.env[NODE_ENV]
  else process.env[NODE_ENV] = node
  if (script === undefined) delete process.env[SCRIPT_ENV]
  else process.env[SCRIPT_ENV] = script
}

afterEach(() => {
  setRelayEnv(savedNode, savedScript)
})

const loopbackHttp = {
  type: "http" as const,
  name: "openbot",
  url: "http://127.0.0.1:53211/mcp",
  headers: [{ name: "Authorization", value: "Bearer tok-123" }]
}

describe("toDaemonMcpServer loopback stdio relay rewrite", () => {
  test("http loopback with the relay ready becomes stdio with the relay argv", () => {
    setRelayEnv(EXISTING_FILE, RELAY_SCRIPT)
    expect(toDaemonMcpServer(loopbackHttp)).toEqual({
      name: "openbot",
      command: EXISTING_FILE,
      args: [RELAY_SCRIPT, "--url", "http://127.0.0.1:53211/mcp", "--header", "Authorization: Bearer tok-123"],
      env: [],
      isolation: "session",
      alwaysLoad: true
    })
  })

  test("localhost http with several headers emits one --header each", () => {
    setRelayEnv(EXISTING_FILE, RELAY_SCRIPT)
    const mapped = toDaemonMcpServer({
      type: "http",
      name: "local",
      url: "http://localhost:8080/mcp",
      headers: [
        { name: "Authorization", value: "Bearer t" },
        { name: "X-Flag", value: "a: b" }
      ]
    })
    expect(mapped).toEqual({
      name: "local",
      command: EXISTING_FILE,
      args: [
        RELAY_SCRIPT,
        "--url",
        "http://localhost:8080/mcp",
        "--header",
        "Authorization: Bearer t",
        "--header",
        "X-Flag: a: b"
      ],
      env: [],
      isolation: "session",
      alwaysLoad: true
    })
  })

  test("sse loopback is rewritten the same way", () => {
    setRelayEnv(EXISTING_FILE, RELAY_SCRIPT)
    expect(toDaemonMcpServer({ type: "sse", name: "events", url: "http://127.0.0.1:9000/sse", headers: [] })).toEqual({
      name: "events",
      command: EXISTING_FILE,
      args: [RELAY_SCRIPT, "--url", "http://127.0.0.1:9000/sse"],
      env: [],
      isolation: "session",
      alwaysLoad: true
    })
  })

  test("remote http passes through untouched even with the relay ready", () => {
    setRelayEnv(EXISTING_FILE, RELAY_SCRIPT)
    expect(
      toDaemonMcpServer({
        type: "http",
        name: "remote",
        url: "https://mcp.example.com/mcp",
        headers: [{ name: "Authorization", value: "Bearer x" }]
      })
    ).toEqual({
      name: "remote",
      type: "http",
      url: "https://mcp.example.com/mcp",
      headers: [{ name: "Authorization", value: "Bearer x" }],
      isolation: "session",
      alwaysLoad: true
    })
  })

  test("remote sse passes through and never warns", () => {
    setRelayEnv("/nonexistent/zcode-relay-test/node.exe", RELAY_SCRIPT)
    const warnings: string[] = []
    expect(
      toDaemonMcpServer({ type: "sse", name: "remote-sse", url: "https://example.com/sse" }, (message) =>
        warnings.push(message)
      )
    ).toEqual({
      name: "remote-sse",
      type: "sse",
      url: "https://example.com/sse",
      headers: [],
      isolation: "session",
      alwaysLoad: true
    })
    expect(warnings).toHaveLength(0)
  })

  test("an unparseable url passes through untouched, without a warn", () => {
    setRelayEnv(EXISTING_FILE, RELAY_SCRIPT)
    const warnings: string[] = []
    expect(
      toDaemonMcpServer({ type: "http", name: "broken", url: "not a url", headers: [] }, (message) =>
        warnings.push(message)
      )
    ).toEqual({
      name: "broken",
      type: "http",
      url: "not a url",
      headers: [],
      isolation: "session",
      alwaysLoad: true
    })
    expect(warnings).toHaveLength(0)
  })

  test("relay not ready falls back to http passthrough and warns once", () => {
    setRelayEnv("/nonexistent/zcode-relay-test/node.exe", RELAY_SCRIPT)
    const warnings: string[] = []
    expect(toDaemonMcpServer(loopbackHttp, (message) => warnings.push(message))).toEqual({
      name: "openbot",
      type: "http",
      url: "http://127.0.0.1:53211/mcp",
      headers: [{ name: "Authorization", value: "Bearer tok-123" }],
      isolation: "session",
      alwaysLoad: true
    })
    expect(warnings).toHaveLength(1)
    expect(warnings[0]).toContain("openbot")
    expect(warnings[0]).toContain("relay")
  })

  test("a missing relay script alone counts as not ready", () => {
    setRelayEnv(EXISTING_FILE, "/nonexistent/zcode-relay-test/mcp-stdio-relay.mjs")
    const warnings: string[] = []
    const mapped = toDaemonMcpServer(loopbackHttp, (message) => warnings.push(message))
    expect(mapped).toMatchObject({ type: "http", name: "openbot" })
    expect(warnings).toHaveLength(1)
  })

  test("stdio servers pass through regardless of the relay", () => {
    setRelayEnv(EXISTING_FILE, RELAY_SCRIPT)
    expect(
      toDaemonMcpServer({
        name: "local-bin",
        command: "uvx",
        args: ["mcp-server-git"],
        env: [{ name: "RUST_LOG", value: "debug" }]
      })
    ).toEqual({
      name: "local-bin",
      command: "uvx",
      args: ["mcp-server-git"],
      env: [{ name: "RUST_LOG", value: "debug" }],
      isolation: "session",
      alwaysLoad: true
    })
  })
})

describe("toDaemonMcpServer relay script path handed to Windows node.exe", () => {
  test("an installed /mnt/c relay script reaches argv as a Windows path", () => {
    test.skipIf(!existsSync(INSTALLED_RELAY))
    setRelayEnv(EXISTING_FILE, INSTALLED_RELAY)
    expect(toDaemonMcpServer(loopbackHttp)).toEqual({
      name: "openbot",
      command: EXISTING_FILE,
      args: [
        "C:\\Users\\jame1\\OpenBot\\Shared\\zcode-serve-acp\\mcp-stdio-relay.mjs",
        "--url",
        "http://127.0.0.1:53211/mcp",
        "--header",
        "Authorization: Bearer tok-123"
      ],
      env: [],
      isolation: "session",
      alwaysLoad: true
    })
  })

  test("a plain Linux relay path is kept as-is and warned about", () => {
    setRelayEnv(EXISTING_FILE, RELAY_SCRIPT)
    const warnings: string[] = []
    expect(toDaemonMcpServer(loopbackHttp, (message) => warnings.push(message))).toEqual({
      name: "openbot",
      command: EXISTING_FILE,
      args: [RELAY_SCRIPT, "--url", "http://127.0.0.1:53211/mcp", "--header", "Authorization: Bearer tok-123"],
      env: [],
      isolation: "session",
      alwaysLoad: true
    })
    expect(warnings).toHaveLength(1)
    expect(warnings[0]).toContain(RELAY_SCRIPT)
  })
})

describe("toWindowsPath", () => {
  test("maps /mnt/<drive>/ onto <drive>:\\ with backslashes", () => {
    expect(toWindowsPath("/mnt/c/Users/jame1/relay.mjs")).toBe("C:\\Users\\jame1\\relay.mjs")
    expect(toWindowsPath("/mnt/d/data/relay.js")).toBe("D:\\data\\relay.js")
  })

  test("leaves everything that is not a /mnt/<drive>/ path alone", () => {
    expect(toWindowsPath("/home/jame/work/relay.mjs")).toBeUndefined()
    expect(toWindowsPath("/mnt/c")).toBeUndefined()
    expect(toWindowsPath("/mnt/foo/bar.mjs")).toBeUndefined()
    expect(toWindowsPath("C:\\Users\\jame1\\relay.mjs")).toBeUndefined()
    expect(toWindowsPath("relay.mjs")).toBeUndefined()
    expect(toWindowsPath("")).toBeUndefined()
  })
})
