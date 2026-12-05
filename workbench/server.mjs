import http from 'node:http'
import fs from 'node:fs'
import fsp from 'node:fs/promises'
import path from 'node:path'
import {watch} from 'node:fs'
import {connect} from 'node:net'
import {execFile, spawn} from 'node:child_process'
import {promisify} from 'node:util'
import {Transform} from 'node:stream'
import {pipeline} from 'node:stream/promises'
import {pathToFileURL, fileURLToPath} from 'node:url'
import crypto from 'node:crypto'

const appDir = path.dirname(fileURLToPath(import.meta.url))
/**
 * 兼容两种目录布局：
 * - 本地工作台：D:\param可视化\server.mjs + D:\param可视化\param-ctf\
 * - 仓库内：<repo>\workbench\server.mjs + <repo>\package.json（框架在仓库根）
 */
function findParamRoot(start) {
  const looksLikeParam = dir => {
    try {
      return fs.existsSync(path.join(dir, 'package.json')) &&
        (fs.existsSync(path.join(dir, 'src', 'orchestrator.ts')) || fs.existsSync(path.join(dir, 'dist', 'orchestrator.js')))
    } catch { return false }
  }
  for (const candidate of [path.join(start, 'param-ctf'), path.resolve(start, '..'), start]) {
    if (looksLikeParam(candidate)) return candidate
  }
  return path.join(start, 'param-ctf')
}
const root = findParamRoot(appDir)
try { process.loadEnvFile(path.join(root, '.env')) } catch {}
const port = 18765
const host = '127.0.0.1:' + port
const originURL = 'http://' + host
const reports = path.join(root, 'report')
const workbench = path.join(root, '.workbench')
/* 题目附件直接落在 Param 的 workspaces 下：container 模式会被挂载为容器内 /work，
 * orchestrator 全新运行时保留 _attachments（见 src/scripts.ts resetRunState），
 * 因此 Manager 与各题 Worker 都能按同一路径读取。 */
const attachmentsRoot = path.join(root, 'workspaces', '_attachments')
const maxAttachmentBytes = 128 * 1024 * 1024
const distOrchestrator = path.join(root, 'dist', 'orchestrator.js')
fs.mkdirSync(workbench, {recursive: true})

const runFile = promisify(execFile)
const {default: pg} = await import(pathToFileURL(path.join(root, 'node_modules', 'pg', 'lib', 'index.js')).href)
const pool = new pg.Pool({
  host: process.env.PGHOST || '127.0.0.1',
  port: Number(process.env.PGPORT || 5432),
  user: process.env.PGUSER || 'pentest',
  password: process.env.PGPASSWORD || 'pentest',
  database: process.env.PGDATABASE || 'pentest',
  max: 4,
  connectionTimeoutMillis: 2500,
  statement_timeout: 6000
})
pool.on('error', () => {})

const files = async () => (await fsp.readdir(reports, {withFileTypes: true}))
  .filter(file => file.isFile() && /\.(md|txt)$/i.test(file.name))
  .map(file => file.name)
  .sort()

const reportCache = new Map()
async function readReportCached(relative) {
  const full = path.join(root, relative)
  const stat = await fsp.stat(full)
  const key = `${stat.mtimeMs}:${stat.size}`
  const cached = reportCache.get(full)
  if (cached?.key === key) return cached.text
  const text = (await fsp.readFile(full, 'utf8')).slice(0, 300000)
  reportCache.set(full, {key, text})
  if (reportCache.size > 30) reportCache.delete(reportCache.keys().next().value)
  return text
}

/* ---------- 持久化：网页表单镜像 / 人工确认的 Flag ---------- */

const storeFile = path.join(workbench, 'store.json')
const emptyStore = {cases: {}, flags: {}}
let store = readStore()
function readStore() {
  try {
    const value = JSON.parse(fs.readFileSync(storeFile, 'utf8'))
    return {cases: value?.cases && typeof value.cases === 'object' ? value.cases : {}, flags: value?.flags && typeof value.flags === 'object' ? value.flags : {}}
  } catch { return structuredClone(emptyStore) }
}
function persistStore() {
  const tmp = storeFile + '.tmp'
  fs.writeFileSync(tmp, JSON.stringify(store, null, 2), 'utf8')
  fs.renameSync(tmp, storeFile)
}
const text = (value, max) => typeof value === 'string' ? value.slice(0, max) : ''
function pickCase(input) {
  if (!input || typeof input.id !== 'string' || !input.id.trim()) return null
  if (input.id.length > 120) return null
  return {
    id: input.id.trim(),
    name: text(input.name, 200),
    contestId: text(input.contestId, 120),
    contestName: text(input.contestName, 200),
    target: text(input.target, 2000),
    direction: text(input.direction, 60),
    description: text(input.description, 20000),
    format: text(input.format, 200),
    hint: text(input.hint, 5000),
    ...(Array.isArray(input.attachments) ? {
      attachments: input.attachments
        .filter(name => typeof name === 'string' && name.trim())
        .map(name => safeAttachmentName(name))
        .slice(0, 100)
    } : {})
  }
}
function upsertCases(list) {
  let count = 0
  for (const raw of Array.isArray(list) ? list : []) {
    const item = pickCase(raw)
    if (!item) continue
    const previous = store.cases[item.id] || {}
    store.cases[item.id] = {...previous, ...item, updatedAt: new Date().toISOString()}
    count++
  }
  if (count) persistStore()
  return count
}

/** 清空全部赛题镜像与题目附件；运行中禁止操作，避免清掉正在执行的赛事输入。 */
function clearWorkbenchCases() {
  if (runner?.running) {
    const error = new Error('请先停止当前 Param 运行，再清空赛题。')
    error.status = 409
    throw error
  }
  store = {cases: {}, flags: {}}
  persistStore()
  let removed = 0
  try {
    for (const entry of fs.readdirSync(attachmentsRoot, {withFileTypes: true})) {
      fs.rmSync(path.join(attachmentsRoot, entry.name), {recursive: true, force: true})
      removed++
    }
  } catch {}
  appendLog(`[workbench] 已清空全部赛题与题目附件（移除 ${removed} 个附件目录）`)
  broadcastEvent('clear', 'cleared')
  scheduleBroadcast('state')
  return {ok: true, removed}
}

/* ---------- 运行控制 ---------- */

let runner = null
let restarting = false
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms))
const logLines = []
let logStream = null
let broadcastTimer = null
const eventClients = new Set()

const stripAnsi = value => String(value).replace(/\x1b\[[0-9;?]*[ -/]*[@-~]/g, '')
function appendLog(line) {
  const clean = stripAnsi(line).replace(/\r$/, '')
  if (!clean.trim()) return
  const stamped = /^\d{2}:\d{2}:\d{2}\s/.test(clean)
    ? clean
    : `${new Date().toISOString().slice(11, 19)} ${clean}`
  logLines.push(stamped)
  if (logLines.length > 800) logLines.splice(0, logLines.length - 800)
  try { logStream?.write(line.replace(/\r$/, '') + '\n') } catch {}
  scheduleBroadcast('log')
}
function attachLines(stream, prefix = '') {
  let buffer = ''
  stream.setEncoding('utf8')
  stream.on('data', chunk => {
    buffer += chunk
    const parts = buffer.split(/\r?\n/)
    buffer = parts.pop() ?? ''
    for (const line of parts) appendLog(prefix + line)
  })
  stream.on('end', () => { if (buffer.trim()) appendLog(prefix + buffer) })
}
function scheduleBroadcast(kind = 'state') {
  if (broadcastTimer) return
  broadcastTimer = setTimeout(() => {
    broadcastTimer = null
    for (const client of eventClients) {
      try { client.write(`event: ${kind}\ndata: changed\n\n`) } catch {}
    }
  }, 350)
}
function broadcastEvent(kind, data = 'changed') {
  for (const client of eventClients) {
    try { client.write(`event: ${kind}\ndata: ${data}\n\n`) } catch {}
  }
}

/* ---------- 题目附件 ---------- */

/** 稳定的附件目录名：可读前缀 + caseId 哈希，避免路径穿越和不同 caseId 清洗后撞名。 */
function attachmentCaseKey(caseId) {
  const prefix = String(caseId || '').normalize('NFKC')
    .replace(/[^\w.-]+/g, '_')
    .replace(/^[-_.]+/, '')
    .slice(0, 80) || 'case'
  return prefix + '-' + crypto.createHash('sha1').update(String(caseId)).digest('hex').slice(0, 8)
}
function attachmentDir(caseId) {
  return path.join(attachmentsRoot, attachmentCaseKey(caseId))
}
/** 只保留文件名本身，并替换 Windows/URL 不允许的字符。 */
function safeAttachmentName(raw) {
  let name = path.basename(String(raw || '').replace(/\\/g, '/')).normalize('NFKC')
  name = name.replace(/[\x00-\x1f\x7f<>:"/\\|?*]/g, '_').replace(/[. ]+$/g, '').trim()
  if (!name || name === '.' || name === '..') name = 'attachment.bin'
  if (/^(con|prn|aux|nul|com[1-9]|lpt[1-9])(\..*)?$/i.test(name)) name = '_' + name
  if (name.length > 180) {
    const ext = path.extname(name).slice(0, 20)
    name = name.slice(0, 180 - ext.length) + ext
  }
  return name
}
function listAttachments(caseId) {
  let entries
  try { entries = fs.readdirSync(attachmentDir(caseId), {withFileTypes: true}) } catch { return [] }
  return entries
    .filter(entry => entry.isFile() && !entry.name.startsWith('.param-part-'))
    .map(entry => {
      const full = path.join(attachmentDir(caseId), entry.name)
      let stat = null
      try { stat = fs.statSync(full) } catch {}
      return {name: entry.name, size: stat?.size ?? 0, updatedAt: stat ? stat.mtime.toISOString() : null}
    })
    .sort((a, b) => a.name.localeCompare(b.name, 'zh-CN'))
}
const humanSize = bytes => bytes > 1024 * 1024
  ? `${(bytes / 1024 / 1024).toFixed(1)} MB`
  : bytes > 1024 ? `${Math.round(bytes / 1024)} KB` : `${bytes} B`

/** 把附件路径写进 Manager 输入；asset 中的 Kali 路径是 Worker 实际可读的位置。 */
function attachmentBlock(item) {
  const files = listAttachments(item.id)
  if (!files.length) return ''
  const key = attachmentCaseKey(item.id)
  const hostDir = attachmentDir(item.id)
  const kaliDir = (process.env.KALI_RUNTIME || 'container').trim().toLowerCase() === 'embedded'
    ? hostDir
    : `/work/_attachments/${key}`
  return [
    `题目附件（共 ${files.length} 个；发布 Challenge 时必须把这些路径原样写入 asset）:`,
    `Kali 执行环境附件目录: ${kaliDir}`,
    `宿主机附件目录: ${hostDir}`,
    ...files.flatMap(file => [
      `- ${file.name}（${humanSize(file.size)}）`,
      `  Kali 路径: ${kaliDir}/${file.name}`,
      `  宿主机路径: ${path.join(hostDir, file.name)}`
    ]),
    '附件使用要求: Pwn/Reverse/Forensics/Misc 等题目必须让 Worker 在 kali_bash 中从上述 Kali 路径读取或复制附件；不要假设附件在当前任务目录，也不要让 Worker 去访问授权范围外的地址。若附件是文本题面，Manager 可按需读取宿主机路径归纳；二进制附件不要试图把正文整体读入上下文。路径含空格或中文时，在 shell 命令中用引号包裹。'
  ].join('\n')
}

function composeContestInput(cases, contestName) {
  const scope = [...new Set(cases.map(item => item.target?.trim()).filter(Boolean))]
  const directions = [...new Set(cases.map(item => item.direction?.trim()).filter(Boolean))]
  const blocks = cases.map((item, index) => {
    const target = item.target?.trim() || '未填写；请根据题面识别靶场位置'
    const direction = item.direction?.trim() || '待判断'
    const flagFormat = item.format?.trim() || '以题目或赛事平台为准'
    const description = item.description?.trim() || '（题面未提供）'
    const hint = item.hint?.trim() || '（无）'
    const attachments = attachmentBlock(item)
    return [
      `=== 赛题 ${index + 1} ===`,
      `赛题名称（发布 Challenge 时必须逐字使用，不要改写、翻译或加编号）: ${item.name}`,
      `靶场位置（asset）: ${target}`,
      `赛题方向: ${direction}`,
      `Flag 形式: ${flagFormat}`,
      `题面全文:`,
      description,
      `提示信息:`,
      hint,
      ...(attachments ? [attachments] : ['题目附件: （无）']),
      `本题 goal: 在本题靶场或附件中取得 Flag，并保留可验证证据（命令输出、文件内容或利用结果）。Flag 形式：${flagFormat}。`,
      ''
    ].join('\n')
  })
  return [
    '【Param 图形工作台提交的授权 CTF 赛事】',
    `赛事名称: ${contestName || '未命名赛事'}`,
    '',
    '这是一场已授权的 CTF 比赛。请按你的系统规则把下面的资料拆分为 contest 与 Challenge。',
    `赛事 asset（授权范围）: ${scope.length ? scope.join('；') : '以各赛题 target 为准'}`,
    `赛事 customization: 仅允许在下列已授权靶场、附件和题目范围内测试；禁止攻击授权范围外的公网目标、赛事平台或进行破坏性操作。赛题方向包括：${directions.join('、') || '待判断'}。`,
    '赛事 goal: 获取下列每道赛题的目标 Flag，并为每道题保留可验证证据。',
    '',
    '【发布要求】',
    '1. 每道 Challenge 的 name 必须与“赛题名称”逐字一致。',
    '2. 每道 Challenge 的 asset 必须包含靶场位置、完整题面，以及该题所有附件的 Kali 路径；customization 必须包含方向、Flag 形式与提示信息；goal 必须可判定。',
    '3. 信息完整的一批题立即发布，不要等待已发布赛题执行；全部发布后调用 finish_challenge_publication。',
    '4. 若某题信息不足，按系统规则填写 skip_reason，不要阻塞其他赛题。',
    '',
    `赛题列表（共 ${cases.length} 道）:`,
    '',
    ...blocks,
    '【输入结束】'
  ].join('\n')
}

/** 生成 Param 侧的附件清单；publish_challenges 会把匹配赛题名的附件块追加进 asset。 */
function writeAttachmentManifest(cases, runId) {
  const manifest = {}
  for (const item of cases) {
    const files = listAttachments(item.id)
    if (!files.length) continue
    const kaliDir = (process.env.KALI_RUNTIME || 'container').trim().toLowerCase() === 'embedded'
      ? attachmentDir(item.id)
      : `/work/_attachments/${attachmentCaseKey(item.id)}`
    manifest[item.name.trim()] = {
      kaliDir,
      hostDir: attachmentDir(item.id),
      files: files.map(file => ({name: file.name, size: file.size}))
    }
  }
  if (!Object.keys(manifest).length) return null
  const file = path.join(workbench, `attachments-${runId}.json`)
  fs.writeFileSync(file, JSON.stringify(manifest, null, 2), 'utf8')
  return file
}

async function ensureBuilt() {
  const distStat = fs.existsSync(distOrchestrator) ? fs.statSync(distOrchestrator) : null
  let newest = 0
  for (const dir of [path.join(root, 'src')]) {
    for (const name of fs.readdirSync(dir)) {
      if (!name.endsWith('.ts')) continue
      newest = Math.max(newest, fs.statSync(path.join(dir, name)).mtimeMs)
    }
  }
  if (distStat && distStat.mtimeMs >= newest) return
  appendLog('[workbench] 检测到 Param 源码比 dist 新，正在构建…')
  const command = process.platform === 'win32'
    ? ['cmd.exe', ['/d', '/s', '/c', 'npm run build']]
    : ['npm', ['run', 'build']]
  const {stdout, stderr} = await runFile(command[0], command[1], {
    cwd: root, timeout: 180000, windowsHide: true, maxBuffer: 16 * 1024 * 1024
  })
  if (stdout.trim()) appendLog(stdout.trim().slice(0, 4000))
  if (stderr.trim()) appendLog(stderr.trim().slice(0, 4000))
  if (!fs.existsSync(distOrchestrator)) throw new Error('Param 构建完成但未找到 dist/orchestrator.js')
  appendLog('[workbench] Param 构建完成。')
}

function hardKill(child) {
  if (!child || child.exitCode !== null || child.signalCode) return
  try {
    if (process.platform === 'win32') {
      execFile('taskkill', ['/PID', String(child.pid), '/T', '/F'], {windowsHide: true}, () => {})
    } else {
      child.kill('SIGKILL')
    }
  } catch {}
}

/** 交付/重启共用的赛题校验；必须在停止当前运行前调用，避免校验失败却先杀了在跑的赛事。 */
function prepareLaunchCases(rawCases) {
  const cases = rawCases.map(pickCase).filter(Boolean)
  if (!cases.length) {
    const error = new Error('没有可运行的赛题。')
    error.status = 400
    throw error
  }
  const duplicateNames = [...new Set(cases.map(item => item.name?.trim()).filter(Boolean)
    .filter((name, index, list) => list.indexOf(name) !== index))]
  if (duplicateNames.length) {
    const error = new Error(`赛题名称重复：${duplicateNames.join('、')}。Param 要求同一赛事内赛题名称唯一，请先删除或重命名重复赛题后再交付。`)
    error.status = 400
    throw error
  }
  for (const item of cases) {
    if (!item.name?.trim()) {
      const error = new Error('每道赛题都必须有名称。')
      error.status = 400
      throw error
    }
    if (!item.target?.trim() && !item.description?.trim()) {
      const error = new Error(`赛题「${item.name}」至少需要填写靶场位置或题面。`)
      error.status = 400
      throw error
    }
    const available = new Set(listAttachments(item.id).map(file => file.name))
    const missing = (item.attachments || []).filter(name => !available.has(name))
    if (missing.length) {
      const error = new Error(`赛题「${item.name}」的附件未上传到 Param 工作区：${missing.join('、')}。请重新上传附件后再交付。`)
      error.status = 400
      throw error
    }
  }
  return cases
}

async function launchRun(rawCases, contestName, options = {}) {
  if (runner?.running) {
    const error = new Error('已有赛事正在运行。请先停止当前运行，等待其结束，或查看运行控制台。')
    error.status = 409
    throw error
  }
  const cases = options.preparedCases ?? prepareLaunchCases(rawCases)
  await ensureBuilt()
  const id = new Date().toISOString().replace(/[-:.TZ]/g, '').slice(0, 14) + '-' + crypto.randomBytes(3).toString('hex')
  const input = composeContestInput(cases, contestName)
  const inputFile = path.join(workbench, `input-${id}.txt`)
  const stopFile = path.join(workbench, `stop-${id}.flag`)
  const logFile = path.join(workbench, `run-${id}.log`)
  const attachmentsFile = writeAttachmentManifest(cases, id)
  fs.writeFileSync(inputFile, input, 'utf8')
  try { fs.rmSync(stopFile, {force: true}) } catch {}
  logLines.length = 0
  logStream = fs.createWriteStream(logFile, {flags: 'a'})
  appendLog(`[workbench] 启动 Param 编排：${cases.length} 道赛题，赛事「${contestName || '未命名赛事'}」`)
  appendLog(`[workbench] 输入文件：${inputFile}`)
  const attachmentSummary = cases
    .map(item => ({item, files: listAttachments(item.id)}))
    .filter(entry => entry.files.length)
  if (attachmentSummary.length) {
    appendLog(`[workbench] 已附带 ${attachmentSummary.reduce((sum, entry) => sum + entry.files.length, 0)} 个题目附件：`
      + attachmentSummary.map(entry => `「${entry.item.name}」${entry.files.map(file => file.name).join('、')}`).join('；'))
    if (attachmentsFile) appendLog(`[workbench] 附件清单：${attachmentsFile}`)
  }
  const env = {
    ...process.env,
    CTF_INPUT_FILE: inputFile,
    CTF_INPUT: '',
    PARAM_STOP_FILE: stopFile,
    PARAM_ATTACHMENTS_FILE: attachmentsFile || ''
  }
  const child = spawn(process.execPath, ['--enable-source-maps', distOrchestrator, '--new'], {
    cwd: root,
    env,
    stdio: ['ignore', 'pipe', 'pipe'],
    windowsHide: true
  })
  runner = {
    id,
    contestName: contestName || '未命名赛事',
    cases,
    inputFile,
    stopFile,
    logFile,
    startedAt: new Date().toISOString(),
    finishedAt: null,
    exitCode: null,
    signal: null,
    running: true,
    stopping: false,
    stopped: false,
    error: null,
    child,
    hardStopTimer: null
  }
  attachLines(child.stdout)
  attachLines(child.stderr)
  child.once('error', error => {
    if (!runner || runner.id !== id) return
    runner.error = error.message
    appendLog(`[workbench] 无法启动编排进程：${error.message}`)
  })
  child.once('exit', (code, signal) => {
    if (!runner || runner.id !== id) return
    runner.running = false
    runner.finishedAt = new Date().toISOString()
    runner.exitCode = code
    runner.signal = signal
    runner.stopped = runner.stopping || code === 130
    runner.stopping = false
    if (runner.hardStopTimer) clearTimeout(runner.hardStopTimer)
    runner.hardStopTimer = null
    appendLog(`[workbench] Param 编排已结束（exit=${code ?? 'null'}${signal ? `, signal=${signal}` : ''}）`)
    try { logStream?.end() } catch {}
    logStream = null
    persistRunMeta()
    scheduleBroadcast('state')
  })
  persistRunMeta()
  scheduleBroadcast('state')
  return publicRunner()
}

function publicRunner() {
  if (!runner) return null
  const {child, hardStopTimer, ...rest} = runner
  return rest
}
function persistRunMeta() {
  if (!runner) return
  try {
    fs.writeFileSync(path.join(workbench, 'last-run.json'), JSON.stringify(publicRunner(), null, 2), 'utf8')
  } catch {}
}
function requestStop() {
  if (!runner?.running) {
    const error = new Error('当前没有正在运行的赛事。')
    error.status = 409
    throw error
  }
  if (runner.stopping) return {ok: true, already: true}
  runner.stopping = true
  try { fs.writeFileSync(runner.stopFile, 'stop') } catch (error) {
    runner.stopping = false
    throw error
  }
  appendLog('[workbench] 已请求优雅停止：停止分发、中止在途会话并生成中断报告…')
  runner.hardStopTimer = setTimeout(() => {
    if (!runner?.running) return
    appendLog('[workbench] 优雅停止超过 90 秒，强制结束编排进程。')
    hardKill(runner.child)
  }, 90_000)
  runner.hardStopTimer.unref?.()
  persistRunMeta()
  scheduleBroadcast('state')
  return {ok: true, already: false}
}

/* ---------- 紧急暂停 + 一键重启 ---------- */

async function waitForRunnerExit(target, timeoutMs) {
  const deadline = Date.now() + timeoutMs
  while (target?.running && Date.now() < deadline) await sleep(250)
  return !target?.running
}

/**
 * 紧急停止当前运行：先请求优雅停止，15 秒内未退出则强制结束。
 * 重启需要尽快拿到干净的进程/端口，因此比普通「停止」的 90 秒等待短得多。
 */
async function stopRunnerForRestart() {
  const current = runner
  if (!current?.running) return {stopped: false, forced: false}
  if (current.hardStopTimer) {
    clearTimeout(current.hardStopTimer)
    current.hardStopTimer = null
  }
  appendLog('[workbench] 一键重启：正在紧急暂停当前 Param 运行（停止分发、中止在途会话）…')
  current.stopping = true
  try {
    fs.writeFileSync(current.stopFile, 'stop')
  } catch (error) {
    current.stopping = false
    throw error
  }
  persistRunMeta()
  scheduleBroadcast('state')
  if (await waitForRunnerExit(current, 15_000)) {
    appendLog('[workbench] 一键重启：当前运行已停止。')
    return {stopped: true, forced: false}
  }
  appendLog('[workbench] 一键重启：15 秒内未完成优雅停止，强制结束编排进程。')
  hardKill(current.child)
  if (!(await waitForRunnerExit(current, 5_000))) {
    const error = new Error('无法停止当前 Param 运行，请稍后重试。')
    error.status = 409
    throw error
  }
  return {stopped: true, forced: true}
}

/** 紧急暂停（如在跑）后用同一批赛题重新拉起 Param；校验先于停止，避免误杀正在运行的赛事。 */
async function restartRun(rawCases, contestName) {
  if (restarting) {
    const error = new Error('已有重启请求正在处理，请稍候。')
    error.status = 409
    throw error
  }
  restarting = true
  try {
    const cases = prepareLaunchCases(rawCases)
    const stop = await stopRunnerForRestart()
    const result = await launchRun(cases, contestName, {preparedCases: cases})
    appendLog(`[workbench] 一键重启完成：${stop.forced ? '已强制停止旧运行并' : stop.stopped ? '已停止旧运行并' : ''}重新交付 ${cases.length} 道赛题。`)
    return {ok: true, stopped: stop.stopped, forced: stop.forced, runner: result}
  } finally {
    restarting = false
  }
}

/* ---------- 数据库 → 前端快照 ---------- */

const prefixesFor = format => {
  const set = new Set(['flag', 'ctf'])
  const match = String(format || '').match(/^\s*([A-Za-z][A-Za-z0-9_-]{0,40})\s*\{/)
  if (match) set.add(match[1].toLowerCase())
  return set
}
function extractFlags(text, prefixes) {
  const found = []
  for (const match of String(text || '').matchAll(/\b([A-Za-z][A-Za-z0-9_-]{0,40})\{([^{}\s\r\n]{1,200})\}/g)) {
    if (!prefixes.has(match[1].toLowerCase()) && !/^(?:das)?ctf\d*$/i.test(match[1])) continue
    if (/^(?:…|\.\.\.|placeholder)$/i.test(match[2])) continue
    found.push(match[0])
  }
  return found
}
const normalizeName = value => String(value || '').replace(/\s+/g, '').toLowerCase()
function linkFor(challenge) {
  if (!runner?.cases?.length) return null
  const target = normalizeName(challenge.name)
  const exact = runner.cases.find(item => normalizeName(item.name) === target)
  if (exact) return {caseId: exact.id, caseName: exact.name, confidence: 'exact'}
  const partial = runner.cases.find(item => {
    const name = normalizeName(item.name)
    return name && target && (name.includes(target) || target.includes(name))
  })
  if (partial) return {caseId: partial.id, caseName: partial.name, confidence: 'partial'}
  return null
}
async function snapshot() {
  const result = {
    ok: true,
    now: Date.now(),
    runner: publicRunner(),
    publication: null,
    challenges: [],
    links: [],
    flags: store.flags,
    logTail: logLines.slice(-40),
    dbError: null
  }
  let challenges = []
  let tasks = []
  let details = []
  try {
    const [challengeResult, taskResult, detailResult, publicationResult] = await Promise.all([
      pool.query(`
        SELECT c.challenge_id, c.name, c.status, c.status_reason, c.report_file,
               c.asset, c.customization, c.goal, c.created_at, c.updated_at,
               COUNT(t.task_id)::int AS total,
               COUNT(t.task_id) FILTER (WHERE t.is_complete = 1)::int AS completed
        FROM challenge c LEFT JOIN task t ON t.challenge_id = c.challenge_id
        GROUP BY c.challenge_id ORDER BY c.challenge_id`),
      pool.query(`
        SELECT * FROM (
          SELECT task_id, challenge_id, is_complete, task, note, fact, finding, updated_at
          FROM task ORDER BY task_id DESC LIMIT 800
        ) recent ORDER BY task_id ASC`),
      pool.query(`
        SELECT 'fact' AS kind, challenge_id, fact AS summary, fact_detail AS detail FROM detail
        UNION ALL
        SELECT 'finding' AS kind, challenge_id, finding AS summary, finding_detail AS detail FROM detail2`),
      pool.query('SELECT status, error, started_at, finished_at FROM contest_publication WHERE id = 1')
    ])
    challenges = challengeResult.rows
    tasks = taskResult.rows
    details = detailResult.rows
    result.publication = publicationResult.rows[0] ?? null
  } catch (error) {
    result.dbError = error.message
  }
  const tasksBy = new Map()
  for (const task of tasks) {
    if (!tasksBy.has(task.challenge_id)) tasksBy.set(task.challenge_id, [])
    tasksBy.get(task.challenge_id).push(task)
  }
  const detailsBy = new Map()
  for (const detail of details) {
    if (!detailsBy.has(detail.challenge_id)) detailsBy.set(detail.challenge_id, [])
    detailsBy.get(detail.challenge_id).push(detail)
  }
  for (const challenge of challenges) {
    const link = linkFor(challenge)
    const caseInfo = link ? store.cases[link.caseId] : null
    const prefixes = prefixesFor(caseInfo?.format)
    const evidence = []
    const seen = new Map()
    const note = (value, source, kind, taskId) => {
      const trimmed = String(value || '').trim()
      if (!trimmed) return
      for (const flag of extractFlags(trimmed, prefixes)) {
        if (!seen.has(flag)) seen.set(flag, {flag, source, kind, taskId: taskId ?? null})
      }
    }
    note(challenge.status_reason, 'Param 结论', 'conclusion')
    for (const task of tasksBy.get(challenge.challenge_id) ?? []) {
      note(task.finding, `任务 #${task.task_id} · Finding`, 'finding', task.task_id)
      note(task.fact, `任务 #${task.task_id} · Fact`, 'fact', task.task_id)
      if (evidence.length < 16) {
        if (task.finding) evidence.push({taskId: task.task_id, kind: 'finding', text: String(task.finding).slice(0, 1600)})
        if (task.fact) evidence.push({taskId: task.task_id, kind: 'fact', text: String(task.fact).slice(0, 1600)})
      }
    }
    for (const detail of detailsBy.get(challenge.challenge_id) ?? []) {
      note(detail.detail, `任务详情 · ${detail.kind}`, detail.kind)
      if (evidence.length < 16) evidence.push({taskId: null, kind: detail.kind, text: String(detail.detail).slice(0, 1600)})
    }
    if (challenge.report_file) {
      try {
        const reportText = await readReportCached(challenge.report_file)
        note(reportText, '终态报告', 'report')
      } catch {}
    }
    if (link) result.links.push({challengeId: challenge.challenge_id, ...link})
    result.challenges.push({
      id: challenge.challenge_id,
      name: challenge.name,
      status: challenge.status,
      reason: challenge.status_reason,
      report: challenge.report_file,
      asset: challenge.asset,
      customization: challenge.customization,
      goal: challenge.goal,
      createdAt: challenge.created_at,
      updatedAt: challenge.updated_at,
      total: challenge.total,
      completed: challenge.completed,
      link,
      candidates: [...seen.values()].slice(0, 40),
      evidence,
      tasks: (tasksBy.get(challenge.challenge_id) ?? []).slice(-30).map(task => ({
        id: task.task_id,
        task: String(task.task).slice(0, 400),
        note: String(task.note || '').slice(0, 200),
        complete: task.is_complete === 1,
        fact: String(task.fact || '').slice(0, 1200),
        finding: String(task.finding || '').slice(0, 1200)
      }))
    })
  }
  return result
}

/* ---------- 状态检查 ---------- */

const paramConnection = {
  baseURL: process.env.PI_BASE_URL?.replace(/\/+$/, ''),
  model: process.env.PI_MODEL_ID,
  apiKey: process.env.PI_API_KEY
}
let connection = paramConnection
function visibleConnection() {
  const roles = ['manager', 'planner', 'worker', 'compactor'].map(role => {
    const suffix = role.toUpperCase()
    const endpoint = process.env['PI_BASE_URL_' + suffix]?.trim()
    const model = process.env['PI_MODEL_ID_' + suffix]?.trim()
    let origin = ''
    try { origin = new URL(endpoint || paramConnection.baseURL).origin } catch {}
    return {
      role, origin, model: model || paramConnection.model,
      endpointOverride: Boolean(endpoint), modelOverride: Boolean(model),
      keyOverride: Boolean(process.env['PI_API_KEY_' + suffix]?.trim())
    }
  })
  return {baseURL: connection.baseURL, model: connection.model, override: connection !== paramConnection, roles}
}
function parseConnection(candidate) {
  const baseURL = candidate?.baseURL?.trim().replace(/\/+$/, '')
  const model = candidate?.model?.trim()
  const key = candidate?.apiKey?.trim()
  const parsed = new URL(baseURL)
  if (!model || parsed.username || parsed.password || parsed.search || parsed.hash) throw Error()
  const isLoopback = ['localhost', '127.0.0.1', '[::1]'].includes(parsed.hostname)
  if (parsed.protocol !== 'https:' && !(isLoopback && parsed.protocol === 'http:')) throw Error()
  const apiKey = key || (baseURL === connection.baseURL ? connection.apiKey
    : baseURL === paramConnection.baseURL ? paramConnection.apiKey : '')
  if (!apiKey) throw Error()
  return {baseURL, model, apiKey}
}
function databasePortOpen() {
  return new Promise(resolve => {
    const socket = connect({host: process.env.PGHOST || '127.0.0.1', port: Number(process.env.PGPORT || 5432)})
    const finish = result => { socket.destroy(); resolve(result) }
    socket.once('connect', () => finish(true))
    socket.once('error', () => finish(false))
    socket.setTimeout(1200, () => finish(false))
  })
}
async function containerRunning() {
  try {
    const {stdout} = await runFile('docker', ['inspect', '--format', '{{.State.Running}}', process.env.KALI_CONTAINER || 'kali'], {timeout: 2200, windowsHide: true})
    return stdout.trim() === 'true'
  } catch {
    return null
  }
}

/* ---------- HTTP ---------- */

const reportClients = new Set()
let reportTimer
try {
  const watcher = watch(reports, () => {
    clearTimeout(reportTimer)
    reportTimer = setTimeout(() => {
      for (const client of reportClients) client.write('event: reports\ndata: changed\n\n')
      scheduleBroadcast('state')
    }, 250)
  })
  watcher.on('error', () => {
    for (const client of reportClients) client.end()
  })
} catch {}

async function readBody(req, limit = 600000) {
  const chunks = []
  let size = 0
  for await (const chunk of req) {
    size += chunk.length
    if (size > limit) {
      const error = new Error('请求内容过大')
      error.status = 413
      throw error
    }
    chunks.push(chunk)
  }
  return Buffer.concat(chunks).toString('utf8')
}

http.createServer(async (req, res) => {
  const json = (code, data) => res.writeHead(code, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store'
  }).end(JSON.stringify(data))
  try {
    if (req.headers.host !== host) return json(403, {})
    const url = new URL(req.url, originURL)
    const method = req.method
    const pathname = url.pathname

    if (method === 'GET' && pathname === '/') {
      const headers = {'Content-Type': 'text/html; charset=utf-8', 'X-Frame-Options': 'DENY', 'Cache-Control': 'no-store'}
      const wipeMarker = path.join(workbench, 'wipe-once')
      if (fs.existsSync(wipeMarker)) {
        try {
          clearWorkbenchCases()
          fs.rmSync(wipeMarker, {force: true})
          // 一次性清空浏览器 localStorage / sessionStorage / IndexedDB，然后加载空工作台。
          headers['Clear-Site-Data'] = '"storage"'
          appendLog('[workbench] 已执行一次性存储清理：浏览器存储与服务端赛题镜像已清空。')
        } catch (error) {
          appendLog(`[workbench] 一次性存储清理失败：${error?.message || error}`)
        }
      }
      return res.writeHead(200, headers)
        .end(await fsp.readFile(new URL('index.html', import.meta.url)))
    }
    if (method === 'GET' && pathname === '/task-progress') {
      const result = await pool.query(`
        SELECT c.name, c.status, count(t.task_id)::int AS total,
               count(t.task_id) FILTER (WHERE t.is_complete = 1)::int AS completed
        FROM challenge c LEFT JOIN task t ON t.challenge_id = c.challenge_id
        GROUP BY c.challenge_id, c.name, c.status
      `)
      return json(200, result.rows)
    }
    if (method === 'GET' && pathname === '/status') {
      const [databasePort, kali, reportCount] = await Promise.all([
        databasePortOpen(), containerRunning(), files().then(list => list.length).catch(() => null)
      ])
      return json(200, {
        databasePort, kali, reportCount,
        concurrency: {
          challenges: Math.max(1, Number.parseInt(process.env.CTF_PLANNER_CONCURRENCY || '', 10) || 1),
          workers: Math.max(1, Number.parseInt(process.env.WORKER_CONCURRENCY || '', 10) || 3)
        },
        runner: publicRunner() ? {running: runner.running, contestName: runner.contestName, startedAt: runner.startedAt} : null
      })
    }
    if (method === 'GET' && pathname === '/reports/events') {
      res.writeHead(200, {'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store'})
      res.write('event: reports\ndata: connected\n\n')
      reportClients.add(res)
      res.on('close', () => reportClients.delete(res))
      return
    }
    if (method === 'GET' && pathname === '/api/events') {
      res.writeHead(200, {'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store'})
      res.write('event: state\ndata: connected\n\n')
      eventClients.add(res)
      res.on('close', () => eventClients.delete(res))
      return
    }
    if (method === 'GET' && pathname === '/api/state') return json(200, await snapshot())
    if (method === 'GET' && pathname === '/api/log') {
      return json(200, {lines: logLines.slice(-500), file: runner?.logFile ?? null})
    }
    if (method === 'GET' && pathname === '/api/attachments') {
      const caseId = url.searchParams.get('caseId') || ''
      if (!caseId) return json(400, {error: '缺少赛题标识'})
      return json(200, {files: listAttachments(caseId), directory: attachmentDir(caseId)})
    }
    if (method === 'GET' && pathname === '/api/attachments/file') {
      const caseId = url.searchParams.get('caseId') || ''
      const name = safeAttachmentName(url.searchParams.get('name') || '')
      if (!caseId) return json(400, {error: '缺少赛题标识'})
      const full = path.join(attachmentDir(caseId), name)
      if (!fs.existsSync(full) || !fs.statSync(full).isFile()) return json(404, {})
      res.writeHead(200, {
        'Content-Type': 'application/octet-stream',
        'Content-Disposition': `attachment; filename*=UTF-8''${encodeURIComponent(name)}`,
        'Cache-Control': 'no-store'
      })
      fs.createReadStream(full).pipe(res)
      return
    }
    if (method === 'GET' && pathname === '/connection') return json(200, visibleConnection())
    if (method === 'GET' && pathname === '/reports') return json(200, await files())
    if (method === 'GET' && pathname === '/report') {
      const name = url.searchParams.get('name')
      if (!(await files()).includes(name)) return json(404, {})
      return json(200, await fsp.readFile(path.join(reports, name), 'utf8'))
    }
    /* 原始二进制上传：POST /api/attachments?caseId=...&name=...，body 为文件内容。
     * 不走 JSON 解析，流式写盘并可中止超大文件。 */
    if (method === 'POST' && pathname === '/api/attachments') {
      const requestOrigin = req.headers.origin
      if (requestOrigin && requestOrigin !== originURL) return json(403, {})
      const caseId = (url.searchParams.get('caseId') || '').slice(0, 200)
      if (!caseId) return json(400, {error: '缺少赛题标识'})
      const name = safeAttachmentName(url.searchParams.get('name') || 'attachment.bin')
      const directory = attachmentDir(caseId)
      fs.mkdirSync(directory, {recursive: true})
      const target = path.join(directory, name)
      const temporary = path.join(directory, `.param-part-${Date.now().toString(36)}-${crypto.randomBytes(4).toString('hex')}`)
      let size = 0
      try {
        const limiter = new Transform({
          transform(chunk, encoding, callback) {
            size += chunk.length
            if (size > maxAttachmentBytes) {
              const error = new Error(`附件超过 ${maxAttachmentBytes / 1024 / 1024} MB 上限`)
              error.status = 413
              callback(error)
              return
            }
            callback(null, chunk)
          }
        })
        await pipeline(req, limiter, fs.createWriteStream(temporary))
        await fsp.rm(target, {force: true})
        await fsp.rename(temporary, target)
        appendLog(`[workbench] 已接收题目附件：${caseId} / ${name}（${humanSize(size)}）`)
        scheduleBroadcast('state')
        return json(200, {ok: true, name, size, caseKey: attachmentCaseKey(caseId)})
      } catch (error) {
        try { await fsp.rm(temporary, {force: true}) } catch {}
        return json(error?.status || 400, {error: error?.message || '附件上传失败'})
      }
    }
    if (method === 'POST' && pathname.startsWith('/api/')) {
      const requestOrigin = req.headers.origin
      if (requestOrigin && requestOrigin !== originURL) return json(403, {})
      if (req.headers['content-type']?.split(';')[0] !== 'application/json') return json(403, {})
      const body = await readBody(req)
      let data
      try { data = JSON.parse(body || '{}') } catch { return json(400, {error: '请求格式有误'}) }

      if (pathname === '/api/cases/sync') {
        const count = upsertCases(data.cases ?? (data.id ? [data] : []))
        scheduleBroadcast('state')
        return json(200, {ok: true, count})
      }
      if (pathname === '/api/cases/clear') {
        return json(200, clearWorkbenchCases())
      }
      if (pathname === '/api/attachments/delete') {
        const caseId = typeof data.caseId === 'string' ? data.caseId.slice(0, 200) : ''
        if (!caseId) return json(400, {error: '缺少赛题标识'})
        const name = safeAttachmentName(data.name)
        await fsp.rm(path.join(attachmentDir(caseId), name), {force: true})
        appendLog(`[workbench] 已移除题目附件：${caseId} / ${name}`)
        scheduleBroadcast('state')
        return json(200, {ok: true})
      }
      if (pathname === '/api/flag') {
        const caseId = typeof data.caseId === 'string' ? data.caseId.slice(0, 120) : ''
        if (!caseId) return json(400, {error: '缺少赛题标识'})
        store.flags[caseId] = {
          flag: text(data.flag, 500),
          confirmed: Boolean(data.confirmed),
          challengeId: Number.isSafeInteger(data.challengeId) ? data.challengeId : null,
          updatedAt: new Date().toISOString()
        }
        persistStore()
        scheduleBroadcast('state')
        return json(200, {ok: true})
      }
      if (pathname === '/api/restart') {
        const cases = Array.isArray(data.cases) ? data.cases : []
        if (!cases.length) {
          appendLog('[workbench] 收到一键重启请求，但没有可运行的赛题')
          return json(400, {error: '没有可运行的赛题'})
        }
        if (cases.length > 20) return json(400, {error: '单次最多交付 20 道赛题'})
        appendLog(`[workbench] 收到一键重启请求（UA: ${String(req.headers['user-agent'] || '未知').slice(0, 80)}）：${cases.length} 道赛题（${cases.map(item => text(item?.name, 40) || '未命名').join('、')}）`)
        upsertCases(cases)
        try {
          return json(200, await restartRun(cases, text(data.contestName, 200)))
        } catch (error) {
          appendLog(`[workbench] 一键重启失败：${error?.message || error}`)
          throw error
        }
      }
      if (pathname === '/api/launch') {
        const cases = Array.isArray(data.cases) ? data.cases : []
        if (!cases.length) {
          appendLog('[workbench] 收到交付请求，但没有可运行的赛题')
          return json(400, {error: '没有可运行的赛题'})
        }
        if (cases.length > 20) return json(400, {error: '单次最多交付 20 道赛题'})
        appendLog(`[workbench] 收到交付请求（UA: ${String(req.headers['user-agent'] || '未知').slice(0, 80)}）：${cases.length} 道赛题（${cases.map(item => text(item?.name, 40) || '未命名').join('、')}）`)
        upsertCases(cases)
        try {
          const result = await launchRun(cases, text(data.contestName, 200))
          return json(200, {ok: true, runner: result})
        } catch (error) {
          appendLog(`[workbench] 交付失败：${error?.message || error}`)
          throw error
        }
      }
      if (pathname === '/api/stop') {
        appendLog(`[workbench] 收到停止请求（UA: ${String(req.headers['user-agent'] || '未知').slice(0, 80)}）`)
        return json(200, requestStop())
      }
      return json(404, {})
    }
    if (method !== 'POST' || !['/chat', '/connection'].includes(pathname)) return json(404, {})
    const requestOrigin = req.headers.origin
    if (requestOrigin && requestOrigin !== originURL) return json(403, {})
    if (req.headers['content-type'] !== 'application/json') return json(403, {})
    let body = ''
    req.setEncoding('utf8')
    for await (const chunk of req) {
      body += chunk
      if (body.length > 100000) return json(413, {error: '对话过长，请新建会话'})
    }
    let messages
    try { messages = JSON.parse(body) } catch { return json(400, {error: '请求格式有误'}) }
    if (pathname === '/connection') {
      if (messages?.reset === true) connection = paramConnection
      else {
        try { connection = parseConnection(messages) }
        catch { return json(400, {error: '请填写有效的 API 地址和模型。切换到新地址时，请提供该服务的密钥。'}) }
      }
      return json(200, visibleConnection())
    }
    if (!Array.isArray(messages) || !messages.length || messages.some(message => !message || !['user', 'assistant'].includes(message.role) || typeof message.content !== 'string')) {
      return json(400, {error: '消息格式有误'})
    }
    const reply = await fetch(connection.baseURL + '/chat/completions', {
      method: 'POST',
      headers: {Authorization: 'Bearer ' + connection.apiKey, 'Content-Type': 'application/json'},
      body: JSON.stringify({
        model: connection.model,
        messages: [
          {role: 'system', content: '你是工作台的赛题复核助手。根据提供的题面、方向和状态核对目标与进度，明确区分已记录的事实和未验证的判断。避免提供漏洞利用、侵入、攻击自动化操作。你没有工具权限。'},
          ...messages.map(({role, content}) => ({role, content}))
        ]
      }),
      redirect: 'error',
      signal: AbortSignal.timeout(120000)
    })
    if (!reply.ok) return json(502, {error: '模型服务返回 HTTP ' + reply.status})
    const completion = await reply.json()
    const answer = completion.choices?.[0]?.message?.content
    if (!answer) return json(502, {error: '模型返回空回答'})
    const totalTokens = completion.usage?.total_tokens
    json(200, {answer, totalTokens: Number.isSafeInteger(totalTokens) && totalTokens >= 0 ? totalTokens : null})
  } catch (error) {
    json(error?.status || 500, {error: error?.message || '请求未完成，请检查本地服务或稍后重试'})
  }
}).listen(port, '127.0.0.1', () => {
  console.log(`Param 工作台: http://${host}/`)
  console.log(`Param 项目: ${root}`)
})

// Ctrl+C 时先请求编排器优雅停止，再退出；超时或再次中断则强制结束。
let shuttingDown = false
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => {
    if (shuttingDown) process.exit(0)
    shuttingDown = true
    if (!runner?.running) return process.exit(0)
    try { fs.writeFileSync(runner.stopFile, 'stop') } catch {}
    console.log('正在停止 Param 编排并生成中断报告，请稍候…')
    const deadline = setTimeout(() => process.exit(0), 30_000)
    deadline.unref()
    const timer = setInterval(() => {
      if (runner?.running) return
      clearInterval(timer)
      clearTimeout(deadline)
      process.exit(0)
    }, 300)
    timer.unref()
  })
}
// 兜底：进程退出时若编排器仍在运行，直接结束它，避免孤儿进程占用数据库和 Kali 容器。
process.on('exit', () => {
  if (!runner?.running) return
  try { runner.child.kill() } catch {}
})
