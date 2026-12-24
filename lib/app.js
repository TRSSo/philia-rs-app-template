import { spawn, spawnSync } from "node:child_process"
import fs from "node:fs"
import path from "node:path"
import { fileURLToPath } from "node:url"
import { Common } from "philia/project"

const MODULE_DIR = import.meta.dirname ?? path.dirname(fileURLToPath(import.meta.url))
const PLUGIN_DIR = path.resolve(MODULE_DIR, "..")
const BIN_NAME =
  process.platform === "win32" ? "philia-rs-app-template.exe" : "philia-rs-app-template"

function isRegularFile(filePath) {
  try {
    return fs.statSync(filePath).isFile()
  } catch {
    return false
  }
}

function platformBinaryNames() {
  const names = [BIN_NAME]
  if (process.platform === "win32" && process.arch === "x64") {
    names.push("philia-rs-app-template-windows-x64.exe")
  } else if (process.platform === "darwin" && process.arch === "arm64") {
    names.push("philia-rs-app-template-macos-arm64")
  } else if (process.platform === "linux" && process.arch === "x64") {
    names.push("philia-rs-app-template-linux-x64")
  } else if (process.platform === "linux" && process.arch === "arm64") {
    names.push("philia-rs-app-template-linux-arm64")
  }
  return names
}

function ensureExecutable(filePath) {
  if (process.platform !== "win32") {
    try {
      fs.chmodSync(filePath, 0o755)
    } catch {}
  }
  return filePath
}

export function resolveBinary() {
  const targetDirs = []
  if (process.env.CARGO_TARGET_DIR?.trim()) {
    targetDirs.push(path.resolve(PLUGIN_DIR, process.env.CARGO_TARGET_DIR.trim()))
  }
  targetDirs.push(path.join(PLUGIN_DIR, "target"))

  for (const targetDir of targetDirs) {
    for (const profile of ["release", "debug"]) {
      const candidate = path.join(targetDir, profile, BIN_NAME)
      if (isRegularFile(candidate)) return ensureExecutable(candidate)
    }
  }

  for (const name of platformBinaryNames()) {
    for (const candidate of [path.join(PLUGIN_DIR, "bin", name), path.join(PLUGIN_DIR, name)]) {
      if (isRegularFile(candidate)) return ensureExecutable(candidate)
    }
  }

  return null
}

function pipeLines(stream, onLine) {
  if (!stream) return
  let remainder = ""
  stream.setEncoding("utf8")
  stream.on("data", chunk => {
    remainder += chunk
    const parts = remainder.split(/\r?\n/)
    remainder = parts.pop() ?? ""
    for (const line of parts) {
      const trimmed = line.trimEnd()
      if (trimmed) onLine(trimmed)
    }
  })
  stream.on("end", () => {
    const trimmed = remainder.trimEnd()
    remainder = ""
    if (trimmed) onLine(trimmed)
  })
}

function resolveProjectConfigPath(projectDir) {
  const yml = path.join(projectDir, "config.yml")
  if (isRegularFile(yml)) return yml
  const yaml = path.join(projectDir, "config.yaml")
  if (isRegularFile(yaml)) return yaml
  return yml
}

/** Philia TUI host wrapper for running philia-rs-app-template inside a TypeScript Philia workspace. */
export class Project extends Common.Project {
  child = null
  stopping = false

  static async createConfig(name) {
    const base = await Common.Project.createConfig(name)
    return {
      ...base,
      plugin: "philia-rs-app-template",
      command: { prefix: "/", split: " " },
    }
  }

  verifyConfig() {}

  verifyPhiliaConfig() {
    if (this.config?.philia?.type === "Http") {
      if (this.config.philia.role !== "Client") {
        throw new TypeError("HTTP transport only supports Client role for App projects")
      }
      if (
        !Array.isArray(this.config.philia.path) ||
        this.config.philia.path.length === 0 ||
        this.config.philia.path.some(u => typeof u !== "string" || !/^https?:\/\//i.test(u.trim()))
      ) {
        throw new TypeError("Philia HTTP client path must be a non-empty http(s):// URL array")
      }
      return
    }
    super.verifyPhiliaConfig()
  }

  async start() {
    if (this.child && this.child.exitCode === null && this.child.signalCode === null) {
      throw new Error("philia-rs-app-template child process is already running")
    }

    let bin = resolveBinary()
    if (!bin) {
      const build = spawnSync("cargo", ["build", "--release"], {
        cwd: PLUGIN_DIR,
        stdio: "inherit",
        windowsHide: true,
      })
      if (build.error) {
        throw new Error(`failed to invoke cargo build --release: ${build.error.message}`)
      }
      if (build.status !== 0) {
        throw new Error(`cargo build --release failed (exit=${build.status})`)
      }
      bin = resolveBinary()
    }
    if (!bin) {
      throw new Error(`Rust binary '${BIN_NAME}' not found in ${PLUGIN_DIR}`)
    }

    const projectDir = process.cwd()
    const configPath = resolveProjectConfigPath(projectDir)
    const args = isRegularFile(configPath) ? ["run", "--config", configPath] : ["run", projectDir]

    this.stopping = false
    const stderrTail = []
    const child = spawn(bin, args, {
      cwd: projectDir,
      env: {
        ...process.env,
        PHILIA_MANAGER_HOSTED: "1",
        PHILIA_MANAGED: "1",
        PHILIA_PROJECT_DIR: projectDir,
        PHILIA_CONFIG: configPath,
        PHILIA_CONFIG_PATH: configPath,
        NO_COLOR: "1",
      },
      stdio: ["ignore", "pipe", "pipe"],
      windowsHide: true,
    })

    pipeLines(child.stdout, line => this.logger.info(line))
    pipeLines(child.stderr, line => {
      if (stderrTail.length >= 20) stderrTail.shift()
      stderrTail.push(line)
      this.logger.error(line)
    })

    this.child = child

    await new Promise((resolve, reject) => {
      let settled = false
      const cleanup = () => {
        clearTimeout(timer)
        child.off("error", onError)
        child.off("exit", onExit)
      }
      const timer = setTimeout(() => {
        if (settled) return
        settled = true
        cleanup()
        resolve()
      }, 120)
      const onError = err => {
        if (settled) return
        settled = true
        cleanup()
        if (this.child === child) this.child = null
        reject(err)
      }
      const onExit = (code, signal) => {
        if (settled) return
        settled = true
        cleanup()
        if (this.child === child) this.child = null
        if (this.stopping) {
          resolve()
          return
        }
        const detail = stderrTail.join("\n").trim()
        reject(
          new Error(
            `philia-rs-app-template exited during startup (code=${code ?? "null"}, signal=${signal ?? "none"})${detail ? `: ${detail}` : ""}`,
          ),
        )
      }
      child.once("error", onError)
      child.once("exit", onExit)
    })
  }

  async stop() {
    const child = this.child
    this.child = null
    if (!child || child.exitCode !== null || child.signalCode !== null) return

    this.stopping = true
    try {
      await new Promise(resolve => {
        let killTimer
        const done = () => {
          clearTimeout(killTimer)
          resolve()
        }
        child.once("exit", done)
        try {
          child.kill("SIGTERM")
        } catch {
          done()
          return
        }
        killTimer = setTimeout(() => {
          if (child.exitCode === null && child.signalCode === null) {
            try {
              child.kill("SIGKILL")
            } catch {}
          }
        }, 3000)
        killTimer.unref?.()
      })
    } finally {
      this.stopping = false
    }
  }
}
