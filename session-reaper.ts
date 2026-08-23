// session-reaper: pipeline session 治理插件
//
// 目的:
//   scheduled pipeline 会话(OpenChamber schedule / opencode run 发起)每次运行
//   都产生一个主 session + 数十个 subagent 子会话, 无人治理时 opencode.db
//   无限膨胀(实测 3 个月 12GB)。本插件把「登记 + 清理」内化到 opencode 进程内:
//   pipeline 运行时自报身份, 清理在下次运行时自动发生, 无外部 cron。
//
// 机制:
//   plugin 的 config hook 自带注册 /pipeline command(安装即有, 无独立文件)。
//   用户以 /pipeline <name> <任务prompt> 启动会话时, command.execute.before
//   hook 收到 {command, sessionID, arguments}:
//     1. reap: 该 pipeline 桶中超过 keepDays / 超过 maxSessions 的 session
//        通过 DELETE /session/:id 删除(实测级联删除全部 subagent 子会话)
//     2. register: 当前 sessionID append 进该 pipeline 桶(幂等)
//     3. 改写 output.parts: 剥掉首词 pipeline 名, 原始任务 prompt 原样进入
//        会话 —— agent 看到的 prompt 与不带 command 时完全一致
//   shell.env hook 顺带注入 OPENCODE_SESSION_ID, 会话内脚本可自识别。
//
// 配置 ~/.config/opencode/session-reaper.jsonc:
//   {
//     "defaultKeepDays": 30,
//     "defaultMaxSessions": 10,
//     "pipelines": {
//       "twitter-daily": { "keepDays": 10, "maxSessions": 10 }
//     }
//   }
//   未配置的 pipeline 用 default*; default 也未设 → 只登记不清理(安全默认)。
//
// 闭包边界(不改什么):
//   - 只治理通过 /pipeline 显式声明的会话; 手动/其他会话零打扰
//   - 删除幂等: HTTP 404 视为已清理, 从桶中移除
//   - 删除失败(网络等): 保留在桶中下次重试, 不阻塞 register
//   - registry 原子写(tmp+rename); 损坏时备份重建, 不 crash 宿主
//   - 不读 session 内容, 只按 registry 账本删除

import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs"
import { homedir } from "node:os"
import path from "node:path"

const COMMAND = "pipeline"

type PipelineRule = { keepDays?: number; maxSessions?: number }
type ReaperConfig = {
  registryPath?: string
  defaultKeepDays?: number
  defaultMaxSessions?: number
  pipelines?: Record<string, PipelineRule>
}
type Entry = { id: string; created: number }
type Registry = Record<string, Entry[]>

function configDir(): string {
  return process.env.XDG_CONFIG_HOME ?? path.join(homedir(), ".config")
}

function stateDir(): string {
  return process.env.XDG_STATE_HOME ?? path.join(homedir(), ".local", "state")
}

function configPath(): string {
  return path.join(configDir(), "opencode", "session-reaper.jsonc")
}

function defaultRegistryPath(): string {
  return path.join(stateDir(), "opencode", "session-reaper", "registry.json")
}

function stripJsonc(text: string): string {
  return text
    .replace(/\/\*[\s\S]*?\*\//g, "")
    .replace(/^\s*\/\/.*$/gm, "")
}

function loadConfig(): ReaperConfig {
  const file = configPath()
  if (!existsSync(file)) return {}
  try {
    return JSON.parse(stripJsonc(readFileSync(file, "utf8"))) as ReaperConfig
  } catch (err) {
    console.error(`[session-reaper] config parse failed: ${file}`, err)
    return {}
  }
}

function loadRegistry(file: string): Registry {
  try {
    return JSON.parse(readFileSync(file, "utf8")) as Registry
  } catch (err: any) {
    if (err?.code === "ENOENT") return {}
    console.error(`[session-reaper] registry unreadable, resetting: ${file}`, err)
    try {
      renameSync(file, `${file}.corrupt-${Date.now()}`)
    } catch {}
    return {}
  }
}

function saveRegistry(file: string, reg: Registry): void {
  mkdirSync(path.dirname(file), { recursive: true })
  const tmp = `${file}.tmp`
  writeFileSync(tmp, JSON.stringify(reg, null, 2))
  renameSync(tmp, file)
}

async function deleteSession(serverUrl: URL, sessionID: string): Promise<boolean> {
  const headers: Record<string, string> = {}
  const user = process.env.OPENCODE_SERVER_USERNAME
  const pass = process.env.OPENCODE_SERVER_PASSWORD
  if (user && pass) {
    headers.authorization = "Basic " + Buffer.from(`${user}:${pass}`).toString("base64")
  }
  const url = new URL(`/session/${encodeURIComponent(sessionID)}`, serverUrl)
  try {
    const res = await fetch(url, { method: "DELETE", headers })
    return res.ok || res.status === 404
  } catch (err) {
    console.error(`[session-reaper] delete ${sessionID} failed:`, err)
    return false
  }
}

const sessionReaperPlugin = async (input: any) => {
  const cfg = loadConfig()
  const registryFile = cfg.registryPath
    ? cfg.registryPath.replace(/^~/, homedir())
    : defaultRegistryPath()
  const serverUrl = new URL("/", input.serverUrl ?? "http://127.0.0.1:4096/")

  return {
    // /pipeline command 由插件自身注册(安装即有, 无独立 command 文件)。
    // 模板 $ARGUMENTS 仅兜底; 实际 prompt 由 command.execute.before hook
    // 改写 output.parts: 剥掉首词 pipeline 名后, 原始任务 prompt 原样进入会话。
    config: (ocCfg: any) => {
      ocCfg.command = ocCfg.command ?? {}
      ocCfg.command[COMMAND] = {
        description: "以 pipeline 身份运行本次会话（session-reaper 治理入口）",
        template: "$ARGUMENTS",
      }
    },
    "command.execute.before": async (
      inp: { command: string; sessionID: string; arguments?: string },
      out: { parts?: Array<{ type: string; text?: string }> },
    ) => {
      if (inp?.command !== COMMAND || !inp.sessionID) return
      const split = (inp.arguments ?? "").trim().match(/^(\S+)(?:\s+([\s\S]*))?$/)
      if (!split) {
        console.error("[session-reaper] /pipeline called without a pipeline name")
        return
      }
      const pipeline = split[1]
      const prompt = (split[2] ?? "").trim()
      const rule = cfg.pipelines?.[pipeline] ?? {}
      const keepDays = rule.keepDays ?? cfg.defaultKeepDays
      const maxSessions = rule.maxSessions ?? cfg.defaultMaxSessions

      const reg = loadRegistry(registryFile)
      const bucket = [...(reg[pipeline] ?? [])].sort((a, b) => a.created - b.created)
      const now = Date.now()

      // reap by age
      const expired = bucket.filter(
        (e) => keepDays !== undefined && now - e.created >= keepDays * 86400_000,
      )
      let survivors = bucket.filter(
        (e) => keepDays === undefined || now - e.created < keepDays * 86400_000,
      )

      // reap by count: bucket tail is newest, overflow drops the oldest
      let overflow: Entry[] = []
      if (maxSessions !== undefined && survivors.length > maxSessions) {
        overflow = survivors.slice(0, survivors.length - maxSessions)
        survivors = survivors.slice(survivors.length - maxSessions)
      }

      const failed: Entry[] = []
      for (const e of [...expired, ...overflow]) {
        if (await deleteSession(serverUrl, e.id)) {
          console.log(`[session-reaper] reaped ${pipeline} ${e.id}`)
        } else {
          failed.push(e)
        }
      }

      // register current session (idempotent, refreshes timestamp)
      const kept = [...survivors, ...failed]
        .filter((e) => e.id !== inp.sessionID)
        .sort((a, b) => a.created - b.created)
      kept.push({ id: inp.sessionID, created: now })
      reg[pipeline] = kept
      saveRegistry(registryFile, reg)
      console.log(`[session-reaper] registered ${pipeline} ${inp.sessionID} (bucket=${kept.length})`)

      // agent 看到的 prompt 与原始完全一致: 剥掉 pipeline 名首词, 其余原样
      const parts = out?.parts
      if (Array.isArray(parts) && prompt) {
        parts.length = 0
        parts.push({ type: "text", text: prompt })
      }
    },

    "shell.env": async (inp: { sessionID?: string }, out: { env: Record<string, string> }) => {
      if (inp?.sessionID) out.env.OPENCODE_SESSION_ID = inp.sessionID
    },
  }
}

export default sessionReaperPlugin
