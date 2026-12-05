// MCP stdio ⇄ streamable-HTTP relay.
//
// In WSL2 NAT the daemon cannot reach an MCP server the client bound to the
// Windows host's loopback (`127.0.0.1` in the distro names the distro, not
// Windows). This relay is launched by the daemon as a stdio MCP server but
// runs on the Windows side via WSL→Windows interop (node.exe), where
// `127.0.0.1` IS the client's server: it speaks line-delimited JSON-RPC on
// stdin/stdout on the daemon side and POSTs to the original URL on the
// Windows side, tracking `Mcp-Session-Id` and `mcp-protocol-version` and
// passing through both `application/json` and `text/event-stream` responses.
//
// Usage: node.exe mcp-stdio-relay.mjs --url http://127.0.0.1:<port>/mcp [--header "Name: value"]...
// stdin/stdout: JSON-RPC, one message per line (MCP stdio).
const argv = process.argv.slice(2)
function opt(name) {
  const i = argv.indexOf(name)
  return i >= 0 ? argv[i + 1] : undefined
}
function optAll(name) {
  const out = []
  for (let i = 0; i < argv.length; i++) if (argv[i] === name) out.push(argv[i + 1])
  return out
}
const url = opt("--url")
if (!url) {
  console.error("missing --url")
  process.exit(2)
}
const extraHeaders = {}
for (const h of optAll("--header")) {
  const i = h.indexOf(":")
  extraHeaders[h.slice(0, i).trim().toLowerCase()] = h.slice(i + 1).trim()
}

let sessionId = null
let protocolVersion = null
const writeOut = (obj) => process.stdout.write(JSON.stringify(obj) + "\n")

async function post(body, isRequest) {
  const headers = {
    "Content-Type": "application/json",
    Accept: "application/json, text/event-stream",
    ...extraHeaders
  }
  if (sessionId) headers["Mcp-Session-Id"] = sessionId
  if (protocolVersion) headers["mcp-protocol-version"] = protocolVersion
  let res
  try {
    res = await fetch(url, { method: "POST", headers, body })
  } catch (e) {
    if (isRequest)
      writeOut({
        jsonrpc: "2.0",
        id: JSON.parse(body).id,
        error: { code: -32603, message: "relay fetch failed: " + (e?.cause?.code || e?.message || String(e)) }
      })
    return
  }
  const sid = res.headers.get("mcp-session-id")
  if (sid) sessionId = sid
  const ct = res.headers.get("content-type") || ""
  if (res.status === 202) return
  if (!res.ok) {
    let detail = "HTTP " + res.status
    try {
      const t = await res.text()
      if (t.trim()) detail += ": " + t.slice(0, 300)
    } catch {}
    if (isRequest) {
      let id
      try {
        id = JSON.parse(body).id
      } catch {}
      writeOut({ jsonrpc: "2.0", id, error: { code: -32000, message: detail } })
    } else {
      console.error("[relay] " + detail)
    }
    return
  }
  if (ct.includes("text/event-stream")) {
    const reader = res.body.getReader()
    const dec = new TextDecoder()
    let buf = ""
    for (;;) {
      const { done, value } = await reader.read()
      if (done) break
      buf += dec.decode(value, { stream: true })
      let idx
      while ((idx = buf.indexOf("\n")) >= 0) {
        const line = buf.slice(0, idx).replace(/\r$/, "")
        buf = buf.slice(idx + 1)
        if (!line.startsWith("data:")) continue
        const payload = line.slice(5).trim()
        if (!payload) continue
        try {
          const j = JSON.parse(payload)
          if (j?.result?.protocolVersion) protocolVersion = j.result.protocolVersion
          writeOut(j)
        } catch {}
      }
    }
    return
  }
  const text = await res.text()
  if (!text.trim()) return
  try {
    const j = JSON.parse(text)
    if (j?.result?.protocolVersion) protocolVersion = j.result.protocolVersion
    if (j && (j.id !== undefined || j.error)) writeOut(j)
  } catch {
    console.error("[relay] non-JSON body: " + text.slice(0, 200))
  }
}

import { createInterface } from "node:readline"
const queue = { tail: Promise.resolve() }
const rl = createInterface({ input: process.stdin, terminal: false })
rl.on("line", (line) => {
  const t = line.trim()
  if (!t) return
  let msg
  try {
    msg = JSON.parse(t)
  } catch {
    return
  }
  const isRequest = msg.id !== undefined && msg.id !== null
  queue.tail = queue.tail.then(async () => {
    await post(t, isRequest)
  })
})
