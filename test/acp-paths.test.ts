import { describe, expect, test } from "bun:test"
import { sessionPath, toWslPath } from "../src/acp/paths.ts"

describe("ACP session paths", () => {
  test("maps Windows drive paths to their WSL mount", () => {
    expect(toWslPath("C:\\Users\\jame\\project")).toBe("/mnt/c/Users/jame/project")
    expect(toWslPath("D:/work/app")).toBe("/mnt/d/work/app")
  })

  test("maps a \\\\wsl$ UNC path to the distro path", () => {
    expect(toWslPath("\\\\wsl$\\Ubuntu-24.04\\home\\jame\\app")).toBe("/home/jame/app")
    expect(toWslPath("\\\\wsl.localhost\\Ubuntu-24.04\\home\\jame\\app")).toBe("/home/jame/app")
  })

  test("leaves POSIX paths unchanged", () => {
    expect(toWslPath("/home/jame/app")).toBe("/home/jame/app")
  })

  test("only maps when WSL is enabled", () => {
    expect(sessionPath("C:\\Users\\jame", true)).toBe("/mnt/c/Users/jame")
    expect(sessionPath("C:\\Users\\jame", false)).toBe("C:\\Users\\jame")
  })
})
