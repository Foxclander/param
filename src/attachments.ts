import fs from "node:fs";

/**
 * 图形工作台通过 PARAM_ATTACHMENTS_FILE 传入每场运行的题目附件清单：
 * { "<赛题名称>": { kaliDir, hostDir, files: [{ name, size }] } }
 *
 * Challenge 发布时按名称把对应附件块追加进 asset，保证 Planner/Worker 的
 * 分题提示词里一定有 Worker 实际可读的 Kali 路径，不依赖 Manager 是否原样转写。
 * 未设置该环境变量时（CLI 直接运行）完全不启用，行为不变。
 */

interface ManifestFile {
  name: string;
  size: number;
}

interface ManifestEntry {
  kaliDir: string;
  hostDir: string;
  files: ManifestFile[];
}

type Manifest = Record<string, ManifestEntry>;

let cache: { file: string; signature: string; value: Manifest } | null = null;

const humanSize = (bytes: number): string =>
  bytes > 1024 * 1024
    ? `${(bytes / 1024 / 1024).toFixed(1)} MB`
    : bytes > 1024
      ? `${Math.round(bytes / 1024)} KB`
      : `${bytes} B`;

function readManifest(): Manifest | null {
  const file = process.env.PARAM_ATTACHMENTS_FILE?.trim();
  if (!file) return null;
  let signature: string;
  try {
    const stat = fs.statSync(file);
    signature = `${stat.mtimeMs}:${stat.size}`;
  } catch {
    return null;
  }
  if (cache?.file === file && cache.signature === signature) return cache.value;
  try {
    const raw = JSON.parse(fs.readFileSync(file, "utf8")) as unknown;
    const manifest: Manifest = {};
    if (raw && typeof raw === "object") {
      for (const [name, value] of Object.entries(raw as Record<string, unknown>)) {
        if (!value || typeof value !== "object") continue;
        const entry = value as Record<string, unknown>;
        if (typeof entry.kaliDir !== "string" || !entry.kaliDir.trim()) continue;
        const files = Array.isArray(entry.files)
          ? entry.files
              .filter((item): item is Record<string, unknown> => !!item && typeof item === "object")
              .map((item) => ({
                name: typeof item.name === "string" ? item.name : "",
                size: Number.isFinite(item.size) ? Number(item.size) : 0,
              }))
              .filter((item) => item.name)
          : [];
        if (!files.length) continue;
        manifest[name] = {
          kaliDir: entry.kaliDir.trim(),
          hostDir: typeof entry.hostDir === "string" ? entry.hostDir : "",
          files,
        };
      }
    }
    cache = { file, signature, value: manifest };
    return manifest;
  } catch (error) {
    console.warn(`[attachments] 无法读取 PARAM_ATTACHMENTS_FILE=${file}: ${(error as Error).message}`);
    return null;
  }
}

/** 按赛题名称返回要追加到 Challenge asset 的附件块；没有匹配时返回空字符串。 */
export function attachmentBlockFor(challengeName: string): string {
  const manifest = readManifest();
  const entry = manifest?.[challengeName?.trim()];
  if (!entry) return "";
  return [
    "【题目附件（工作台自动附加）】",
    `Kali 执行环境路径: ${entry.kaliDir}`,
    ...(entry.hostDir ? [`宿主机路径: ${entry.hostDir}`] : []),
    ...entry.files.flatMap((file) => [
      `- ${file.name}（${humanSize(file.size)}）`,
      `  Kali 路径: ${entry.kaliDir}/${file.name}`,
    ]),
    "需要使用附件时，在 kali_bash 中从上述 Kali 路径读取或复制；路径含空格或中文时用引号包裹。",
  ].join("\n");
}
