# Param 图形工作台

把 Param 编排框架包装成可视化操作界面的工作台。框架本体位于仓库根目录，本目录只放工作台网关、前端页面和启动脚本。

```
<repo>/
├─ src/                 # Param 框架（Manager / Planner / Worker / Compactor）
├─ package.json
├─ .env                 # 本地配置，不提交
└─ workbench/
   ├─ server.mjs        # 网关：静态页、附件、交付、停止、一键重启、SSE
   ├─ index.html        # 单页前端
   ├─ start.cmd         # Windows 启动脚本
   └─ README.md
```

## 启动

前置条件与 Param 原项目相同：Node.js ≥ 24、PostgreSQL、可用的 Kali 容器，并在**仓库根目录**配置 `.env`。

```powershell
# 仓库根目录
npm install
node workbench/server.mjs
```

或双击 `workbench/start.cmd`。打开 <http://127.0.0.1:18765/>。

`server.mjs` 会自动识别两种布局：

- 本地分离布局：工作台与 `param-ctf/` 同级；
- 仓库布局：`workbench/server.mjs` 与框架根目录同级。

### PostgreSQL

`start.cmd` 会优先使用同级的 `pg-env\Library\bin\pg_ctl.exe` 与 `param-pgdata`，找不到时会尝试上一级目录；都没有则跳过自动启动，请自行保证 `.env` 的 `PGHOST/PGPORT` 可连接。

## 使用

1. 在左侧「我的赛事」新建赛事，再添加赛题；填写名称、靶场位置、题面、方向、Flag 形式和提示。
2. 在「赛题附件」中上传 Pwn/Reverse/Forensics 等附件。附件同时保存在浏览器 IndexedDB 与 Param 工作区：
   - 宿主机：`workspaces/_attachments/<caseId>-<hash>/`
   - Kali 容器：`/work/_attachments/<caseId>-<hash>/`
   - 交付前会自动补传；附件缺失会阻止交付。
3. 「Param 实时运行」面板：
   - **交付本题给 Param**：只交付当前题；
   - **交付本赛事全部待解赛题**：把本赛事未确认 Flag 的题合并交付；
   - **⟳ 一键重启 Param**：紧急暂停当前运行（15 秒优雅期后强制结束），再用待解赛题重新交付；
   - **■ 停止**：优雅停止并生成中断报告。
4. 页面的任务、finding/fact、Flag 候选、报告和运行日志通过 `/api/state` 与 SSE 实时刷新。
5. 「清空所有赛题」会删除浏览器 `localStorage` 中的赛题/Flag 记录、IndexedDB 附件缓存，并清空服务端赛题镜像与附件目录。也可以访问 `/?wipe=1` 一次性清理。

## 后端接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/state` | 运行状态、Challenge、任务、Flag 候选、链接、日志尾部 |
| GET | `/api/events` | SSE：状态、日志、清空通知 |
| GET | `/api/log` | 最近 500 行运行日志 |
| POST | `/api/launch` | `{contestName, cases:[...]}` 启动一次 Param 编排 |
| POST | `/api/restart` | 紧急停止当前运行并重新交付 |
| POST | `/api/stop` | 优雅停止当前运行 |
| POST | `/api/cases/sync` | 同步网页赛题表单到 `.workbench/store.json` |
| POST | `/api/cases/clear` | 清空全部赛题镜像与附件目录 |
| GET | `/api/attachments?caseId=` | 列出 Param 工作区附件 |
| POST | `/api/attachments?caseId=&name=` | 原始二进制上传（`application/octet-stream`） |
| GET | `/api/attachments/file?caseId=&name=` | 下载附件 |
| POST | `/api/attachments/delete` | `{caseId,name}` 删除附件 |
| POST | `/api/flag` | 镜像人工确认的 Flag |
| GET | `/status` `/task-progress` `/reports` `/report` `/connection` | 兼容原有工作台接口 |

## 对框架的最小改动

- `PARAM_STOP_FILE`：Windows 下用停止文件触发与 SIGINT 相同的优雅停止流程；未设置时 CLI 行为不变。
- `PARAM_ATTACHMENTS_FILE`：工作台把本次运行的附件清单传给 `publish_challenges`，按赛题名自动把 Kali 附件路径追加到 Challenge 的 `asset`，确保 Planner/Worker 一定能读取。
- `resetRunState` 在全新运行时保留 `workspaces/_attachments`，其余任务工作区照常清空。
- Kali 挂载校验使用真实路径比较，兼容 Windows junction / symlink。

## 本地数据

以下内容不会提交：

- `.env`、`.pi-agent/` 中的密钥与缓存
- `node_modules/`、`dist/`
- `report/`、`history_db/`、`workspaces/`、`.workbench/`
- `pg-env/`、`param-pgdata/`、`*.log`

## 说明

本仓库是个人 fork。远端配置：

```text
origin   https://github.com/Foxclander/param.git          # 自己的 fork，可推送
upstream https://github.com/parameciumzhang/param.git     # 原作者仓库，仅 fetch，push 已禁用
```

请向 `origin` 推送，不要向原作者仓库推送或强制覆盖上游分支。
