# opencode-session-reaper

pipeline session 治理插件：`/session-reaper run` 声明会话身份并原样透传 prompt，自动登记 sessionID、在下次运行时清理过期 session（级联删除全部 subagent 子会话）。

## 动机

scheduled pipeline（OpenChamber schedule / `opencode run`）每次运行产生 1 个主 session + 数十个 subagent 子会话，无人治理时 opencode.db 无限膨胀（实测 3 个月 12GB）。本插件把「登记 + 清理」内化到 opencode 进程内：pipeline 运行时自报身份，清理在下次运行时自动发生，无外部 cron。

## 命令（4 个 action）

```
/session-reaper run --pipeline <name> <原始prompt>   执行任务 + 治理
/session-reaper status                               查看各 pipeline 桶状态与超期项
/session-reaper set --pipeline <name> [--keep-days N] [--max-sessions M] [--remove]
                                                      配置 upsert（不带修改参数 = 查看）
/session-reaper reap --pipeline <name>               立即清理该 pipeline
```

- `run`：reap 该 pipeline 超期项 → 登记当前 sessionID → **agent 收到逐字原样的 prompt**（hook 改写 output.parts，剥掉 action 与 flags，零包装零改写）
- `status` / `set` / `reap`：零模型路径（本地处理 → noReply+ignored 消息写入会话可回看 → 中断模型轮次，不消耗 token）
- flags（`--pipeline` / `--keep-days` / `--max-sessions` / `--remove`）只在命令开头识别，剩余全部视为 prompt

## 安装（opencode 配置的 plugin 数组）

```jsonc
{
  "plugin": [
    "https://github.com/yangyaofei/opencode-session-reaper"
  ]
}
```

`/session-reaper` command 由插件 config hook 自动注册，无需独立 command 文件。

## 配置（`~/.config/opencode/session-reaper.jsonc`）

```jsonc
{
  "defaultKeepDays": 30,
  "defaultMaxSessions": 10,
  "pipelines": {
    "twitter-daily": { "keepDays": 10, "maxSessions": 10 },
    "glm-warmup": { "keepDays": 3, "maxSessions": 5 }
  }
}
```

- 未配置的 pipeline 用 `default*`；default 也未设 → 只登记不清理（安全默认）
- `keepDays`：session 创建超过 N 天后删除；`maxSessions`：桶内最多保留 N 个，超出删最老
- `registryPath`：默认 `~/.local/state/opencode/session-reaper/registry.json`
- 用 `set` 修改后文件被程序重写为纯 JSON（注释丢失，归程序管）

## 调用示例（OpenChamber schedule 的 prompt 字段或 TUI）

```
/session-reaper run --pipeline twitter-daily 生成今天的推特日报
```

模型收到的 prompt 就是「生成今天的推特日报」，治理（身份提取 / reap / register）与任务执行完全解耦。

## 机制

- plugin 的 `config` hook 自动注册 `/session-reaper` command（安装即有，单一部署物）
- `command.execute.before` hook 按 action 分派：
  1. **reap**：该 pipeline 桶中超过 keepDays / maxSessions 的 session，通过 `DELETE /session/:id` 删除（级联删除全部 subagent 子会话）
  2. **register**：当前 sessionID append 进桶（幂等，同 id 刷新时间戳）
  3. **prompt 透传**：改写 output.parts，原始任务 prompt 原样进入会话
- `shell.env` hook 注入 `OPENCODE_SESSION_ID`，会话内脚本可自识别

## 边界

- 只治理通过 `run` 显式声明的会话；手动/其他会话零打扰
- 删除幂等：HTTP 404 视为已清理
- 删除失败（网络等）：保留在桶中下次重试，不阻塞 register
- registry 原子写（tmp+rename）；损坏时备份重建，不 crash 宿主

## 开发注意

- 安装走 git URL，代码改动必须 push 到 GitHub 才生效；发布后需重启两次 opencode
- 首次体验新版：删 `~/.cache/opencode/packages/opencode-session-reaper@git+https:` 后重启
