import { spawn, spawnSync } from "node:child_process"
import fs from "node:fs"
import path from "node:path"
import { Common } from "philia/project"

const PLUGIN_DIR = path.resolve(import.meta.dirname, "..")
const BIN_NAME =
  process.platform === "win32" ? "philia-rs-app-template.exe" : "philia-rs-app-template"

function resolveBinary() {
  for (const rel of [
    path.join("target", "release", BIN_NAME),
    path.join("target", "debug", BIN_NAME),
    BIN_NAME,
    path.join("bin", BIN_NAME),
  ]) {
    const candidate = path.join(PLUGIN_DIR, rel)
    if (fs.existsSync(candidate)) return candidate
  }
  return null
}

/** Philia TUI host wrapper for running philia-rs-app-template inside a TypeScript Philia workspace. */
export class Project extends Common.Project {
  child = null

  static async createConfig(name) {
    const base = await Common.Project.createConfig(name)
    return {
      ...base,
      plugin: "philia-rs-app-template",
      command: { prefix: "/", split: " " },
    }
  }

  verifyConfig() {}

  async start() {
    let bin = resolveBinary()
    if (!bin) {
      const build = spawnSync("cargo", ["build", "--release"], {
        cwd: PLUGIN_DIR,
        stdio: "inherit",
      })
      if (build.status !== 0) {
        throw new Error(`cargo build --release failed (${build.status})`)
      }
      bin = resolveBinary()
    }
    if (!bin) {
      throw new Error(`Rust binary '${BIN_NAME}' not found in ${PLUGIN_DIR}`)
    }

    const child = spawn(bin, ["run", "."], {
      cwd: process.cwd(),
      env: { ...process.env, PHILIA_MANAGER_HOSTED: "1" },
      stdio: ["ignore", "pipe", "pipe"],
    })
    child.stdout?.on("data", chunk => {
      const text = String(chunk).trimEnd()
      if (text) this.logger.info(text)
    })
    child.stderr?.on("data", chunk => {
      const text = String(chunk).trimEnd()
      if (text) this.logger.error(text)
    })
    this.child = child
  }

  async stop() {
    const child = this.child
    this.child = null
    if (!child || child.exitCode !== null) return
    child.kill("SIGTERM")
  }
}
