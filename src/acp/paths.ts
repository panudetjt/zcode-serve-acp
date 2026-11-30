/**
 * Session path normalization for ACP clients on Windows.
 *
 * The daemon runs on Linux and requires an absolute POSIX `cwd`. A Windows ACP
 * client (OpenBot, T3 Code) sends `C:\Users\me\project`; when the Bridge runs
 * inside WSL, that path is valid there as `/mnt/c/Users/me/project`.
 */

const WINDOWS_DRIVE = /^([A-Za-z]):[\\/](.*)$/
const WSL_UNC = /^\\\\wsl(?:\$|\.localhost)\\([^\\]+)\\(.*)$/

export const toWslPath = (path: string, currentDistro?: string): string => {
  const drive = WINDOWS_DRIVE.exec(path)
  if (drive !== null) {
    const letter = drive[1]
    const rest = drive[2]
    if (letter !== undefined && rest !== undefined) {
      return `/mnt/${letter.toLowerCase()}/${rest.replaceAll("\\", "/")}`
    }
  }
  const unc = WSL_UNC.exec(path)
  if (unc !== null) {
    const distro = unc[1]
    const rest = unc[2]
    if (distro !== undefined && rest !== undefined && (currentDistro === undefined || distro === currentDistro)) {
      return `/${rest.replaceAll("\\", "/")}`
    }
  }
  return path
}

export const sessionPath = (path: string, wsl: boolean, currentDistro?: string): string =>
  wsl ? toWslPath(path, currentDistro) : path
