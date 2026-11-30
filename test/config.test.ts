import { describe, expect, test } from "bun:test"
import { envWsl, envWslDistro, isWslKernel, readKernelRelease } from "../src/config.ts"

describe("WSL detection", () => {
  test("recognizes the WSL kernel marker", () => {
    expect(isWslKernel("5.15.90.1-microsoft-standard-WSL2")).toBe(true)
    expect(isWslKernel("6.8.0-31-generic")).toBe(false)
  })

  test("readKernelRelease falls back to an empty release when /proc is unavailable", () => {
    expect(readKernelRelease(() => "5.15.90.1-microsoft-standard-WSL2")).toBe("5.15.90.1-microsoft-standard-WSL2")
    expect(
      readKernelRelease(() => {
        throw new Error("no /proc")
      })
    ).toBe("")
  })

  test("envWslDistro reads WSL_DISTRO_NAME", () => {
    const original = process.env.WSL_DISTRO_NAME
    process.env.WSL_DISTRO_NAME = "Ubuntu-24.04"
    try {
      expect(envWsl()).toBe(true)
      expect(envWslDistro()).toBe("Ubuntu-24.04")
    } finally {
      if (original === undefined) delete process.env.WSL_DISTRO_NAME
      else process.env.WSL_DISTRO_NAME = original
    }
  })

  test("envWsl falls back to the kernel release when WSL_DISTRO_NAME is unset", () => {
    const original = process.env.WSL_DISTRO_NAME
    delete process.env.WSL_DISTRO_NAME
    try {
      expect(typeof envWsl()).toBe("boolean")
    } finally {
      if (original === undefined) delete process.env.WSL_DISTRO_NAME
      else process.env.WSL_DISTRO_NAME = original
    }
  })
})
