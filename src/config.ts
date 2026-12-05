/**
 * The single seam for `process.env` reads.
 *
 * oxlint's `no-process-env` is scoped off ONLY for this file: the four drop-in
 * env vars are the binary's public contract (AGENTS.md "Architecture contracts" —
 * ZCODE_SERVE_BIN, ZCODE_SERVE_ACP_DEBUG, ZCODE_DATA_BASE_DIR, ZCODE_SERVER_ROOT),
 * plus ZCODE_SERVE_ACP_DUMP for frame debug dumps. Every other module reads env
 * through the helpers here so new call sites stay greppable in one place.
 */
import { readFileSync } from "node:fs"

export const envDebug = (): boolean => process.env.ZCODE_SERVE_ACP_DEBUG === "1"

export const envDump = (): boolean => process.env.ZCODE_SERVE_ACP_DUMP === "1"

export const envDataOverride = (): string | undefined => process.env.ZCODE_DATA_BASE_DIR

export const envHome = (): string | undefined => process.env.HOME

const WSL_KERNEL_MARKER = "microsoft"

/** The WSL kernel release carries "microsoft"; exported for the detection test. */
export const isWslKernel = (release: string): boolean => release.toLowerCase().includes(WSL_KERNEL_MARKER)

/** Read the kernel release; injectable so the fallback path is testable. */
export const readKernelRelease = (read: (path: string) => string = (path) => readFileSync(path, "utf8")): string => {
  try {
    return read("/proc/sys/kernel/osrelease")
  } catch {
    return ""
  }
}

/**
 * True when the Bridge runs inside WSL. `WSL_DISTRO_NAME` is enough for a normal
 * launch; the kernel marker covers ssh/systemd launches where it is unset.
 */
export const envWsl = (): boolean => process.env.WSL_DISTRO_NAME !== undefined || isWslKernel(readKernelRelease())

/** The running distro name, when WSL exports it. */
export const envWslDistro = (): string | undefined => process.env.WSL_DISTRO_NAME

export const envServerRoot = (): string | undefined => process.env.ZCODE_SERVER_ROOT

export const envServeBin = (): string | undefined => process.env.ZCODE_SERVE_BIN

/** Windows node.exe that runs the loopback MCP stdio relay (session.ts). */
export const envHttp2StdioNode = (): string | undefined => process.env.ZCODE_SERVE_ACP_HTTP2STDIO_NODE

/** Where the loopback MCP stdio relay script lives (session.ts, scripts/install.sh). */
export const envHttp2StdioScript = (): string | undefined => process.env.ZCODE_SERVE_ACP_HTTP2STDIO_SCRIPT

/** The env a spawned daemon inherits — passthrough, not a config read. */
export const childEnv = (): NodeJS.ProcessEnv => process.env
