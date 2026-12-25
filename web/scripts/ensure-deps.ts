// Fast, idempotent dependency preflight for `web/` scripts.
// Ensures `node_modules/.bin/vp` exists and matches `bun.lock` so fresh linked git
// worktrees can run `bun run test` / `bun run check` / `bun run build` on the first try.
// Uses only Node/Bun built-ins so it runs before `node_modules` exists.

import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  closeSync,
  lstatSync,
  openSync,
  readFileSync,
  realpathSync,
  renameSync,
  statSync,
  unlinkSync,
  writeFileSync,
  writeSync,
} from "node:fs";
import type { Stats } from "node:fs";
import { basename, dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const STAMP_FILENAME = ".ensure-deps.sha256";
const LOCK_FILENAME = ".ensure-deps.lock";
const REAP_FILENAME = ".ensure-deps.lock.reap";
const DEFAULT_LOCK_TIMEOUT_MS = 120_000;
const DEFAULT_POLL_INTERVAL_MS = 50;
const DEFAULT_EMPTY_LOCK_GRACE_MS = 2_000;

export interface EnsureDepsOptions {
  webDir: string;
  /** Override the installer for tests; defaults to `bun install --frozen-lockfile`. */
  install?: (webDir: string) => void | Promise<void>;
  /** Maximum time to wait for a peer holding the lock (default 120s). */
  lockTimeoutMs?: number;
  /** Interval between lock acquisition polls (default 50ms). */
  pollIntervalMs?: number;
  /** Grace period before an empty/unparseable lock file is treated as stale (default 2s). */
  emptyLockGraceMs?: number;
  /** Override PID liveness check for deterministic stale-lock tests. */
  isPidAlive?: (pid: number) => boolean;
}

export type EnsureDepsResult =
  | {
      status: "up-to-date";
      reason: "stamp-match" | "mtime-fresh" | "installed-by-peer";
      lockHash: string;
    }
  | {
      status: "installed";
      reason: "missing-vp" | "stamp-mismatch" | "mtime-stale";
      lockHash: string;
    };

type DepsCheck =
  | { upToDate: true; reason: "stamp-match" | "mtime-fresh"; lockHash: string }
  | { upToDate: false; reason: "missing-vp" | "stamp-mismatch" | "mtime-stale"; lockHash: string };

export class InstallCommandError extends Error {
  readonly exitCode: number;

  constructor(message: string, exitCode: number) {
    super(message);
    this.name = "InstallCommandError";
    this.exitCode = exitCode;
  }
}

function errnoCode(error: unknown): string | undefined {
  if (typeof error === "object" && error !== null && "code" in error) {
    const code = (error as { code?: unknown }).code;
    return typeof code === "string" ? code : undefined;
  }
  return undefined;
}

function tryLstat(path: string): Stats | null {
  try {
    return lstatSync(path);
  } catch (error) {
    const code = errnoCode(error);
    if (code === "ENOENT" || code === "ENOTDIR") return null;
    throw error;
  }
}

function tryStat(path: string): Stats | null {
  try {
    return statSync(path);
  } catch (error) {
    const code = errnoCode(error);
    if (code === "ENOENT" || code === "ENOTDIR") return null;
    throw error;
  }
}

function tryUnlink(path: string): boolean {
  try {
    unlinkSync(path);
    return true;
  } catch (error) {
    if (errnoCode(error) === "ENOENT") return false;
    throw error;
  }
}

function tryReadText(path: string): string | null {
  try {
    return readFileSync(path, "utf8");
  } catch (error) {
    if (errnoCode(error) === "ENOENT") return null;
    throw error;
  }
}

function vpBinaryPath(webDir: string): string {
  const binName = process.platform === "win32" ? "vp.exe" : "vp";
  return join(webDir, "node_modules", ".bin", binName);
}

export function stampFilePath(webDir: string): string {
  return join(webDir, "node_modules", STAMP_FILENAME);
}

export function lockFilePath(webDir: string): string {
  return join(webDir, LOCK_FILENAME);
}

export function reapFilePath(webDir: string): string {
  return join(webDir, REAP_FILENAME);
}

export function hashLockfile(lockPath: string): string {
  let content: Buffer;
  try {
    content = readFileSync(lockPath);
  } catch (error) {
    if (errnoCode(error) === "ENOENT") {
      throw new Error(
        `Missing ${lockPath}; restore web/bun.lock or run \`bun install\` in ${dirname(lockPath)}.`,
        { cause: error },
      );
    }
    throw error;
  }
  return createHash("sha256").update(content).digest("hex");
}

function checkDepsState(webDir: string): DepsCheck {
  const lockPath = join(webDir, "bun.lock");
  const lockHash = hashLockfile(lockPath);
  const vpPath = vpBinaryPath(webDir);

  // Check lstat (the symlink itself, whose mtime reflects `bun install`) and stat
  // (verifies the symlink target exists and is not dangling).
  const vpLinkStat = tryLstat(vpPath);
  if (!vpLinkStat || !tryStat(vpPath)) {
    return { upToDate: false, reason: "missing-vp", lockHash };
  }

  const stampText = tryReadText(stampFilePath(webDir));
  if (stampText !== null) {
    if (stampText.trim() === lockHash) {
      return { upToDate: true, reason: "stamp-match", lockHash };
    }
    return { upToDate: false, reason: "stamp-mismatch", lockHash };
  }

  // No stamp yet (e.g. `bun install --frozen-lockfile` ran directly in CI/Docker or an
  // existing checkout). Treat `node_modules` as up to date when the `.bin/vp` link is at
  // least as new as `bun.lock`.
  const lockStat = statSync(lockPath);
  if (vpLinkStat.mtimeMs >= lockStat.mtimeMs) {
    return { upToDate: true, reason: "mtime-fresh", lockHash };
  }
  return { upToDate: false, reason: "mtime-stale", lockHash };
}

function writeStampAtomic(webDir: string, lockHash: string, ignoreReadOnly: boolean): void {
  const stampPath = stampFilePath(webDir);
  const tmpPath = `${stampPath}.tmp.${process.pid}.${Math.random().toString(36).slice(2, 10)}`;
  try {
    writeFileSync(tmpPath, `${lockHash}\n`, "utf8");
    renameSync(tmpPath, stampPath);
  } catch (error) {
    try {
      tryUnlink(tmpPath);
    } catch {
      // Best-effort cleanup of temp stamp file.
    }
    const code = errnoCode(error);
    if (ignoreReadOnly && (code === "EACCES" || code === "EROFS")) return;
    throw error;
  }
}

function defaultIsPidAlive(pid: number): boolean {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    // EPERM means the process exists but belongs to another user.
    return errnoCode(error) === "EPERM";
  }
}

function parseLockPid(text: string): number | null {
  const trimmed = text.trim();
  if (!/^\d+$/.test(trimmed)) return null;
  const pid = Number(trimmed);
  return Number.isSafeInteger(pid) && pid > 0 ? pid : null;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolveSleep) => {
    setTimeout(resolveSleep, ms);
  });
}

function isLockStale(
  lockPath: string,
  emptyLockGraceMs: number,
  isPidAlive: (pid: number) => boolean,
): { stale: boolean; pid: number | null } {
  const stat = tryStat(lockPath);
  if (!stat) return { stale: false, pid: null };
  const text = tryReadText(lockPath);
  if (text === null) return { stale: false, pid: null };

  const pid = parseLockPid(text);
  if (pid !== null) {
    return { stale: !isPidAlive(pid), pid };
  }
  const ageMs = Date.now() - stat.mtimeMs;
  return { stale: ageMs >= emptyLockGraceMs, pid: null };
}

/**
 * Reap a stale lock file under a short-lived `.reap` sentinel so two waiters seeing the
 * same dead PID cannot race and delete a freshly acquired lock.
 * Returns true if `lockPath` was unlinked.
 */
function tryReapStaleLock(
  lockPath: string,
  reapPath: string,
  observedPid: number | null,
  emptyLockGraceMs: number,
  isPidAlive: (pid: number) => boolean,
): boolean {
  let reapFd: number;
  try {
    reapFd = openSync(reapPath, "wx");
  } catch (error) {
    if (errnoCode(error) !== "EEXIST") throw error;
    const reapStat = tryStat(reapPath);
    const reapGraceMs = Math.max(emptyLockGraceMs * 5, 10_000);
    if (reapStat && Date.now() - reapStat.mtimeMs >= reapGraceMs) {
      tryUnlink(reapPath);
    }
    return false;
  }
  closeSync(reapFd);

  try {
    const current = isLockStale(lockPath, emptyLockGraceMs, isPidAlive);
    if (current.stale && current.pid === observedPid) {
      return tryUnlink(lockPath);
    }
    return false;
  } finally {
    tryUnlink(reapPath);
  }
}

async function acquireLock(
  webDir: string,
  lockTimeoutMs: number,
  pollIntervalMs: number,
  emptyLockGraceMs: number,
  isPidAlive: (pid: number) => boolean,
): Promise<() => void> {
  const lockPath = lockFilePath(webDir);
  const reapPath = reapFilePath(webDir);
  const deadline = Date.now() + lockTimeoutMs;

  while (true) {
    try {
      const fd = openSync(lockPath, "wx");
      try {
        writeSync(fd, `${process.pid}\n`);
      } finally {
        closeSync(fd);
      }

      let released = false;
      const release = () => {
        if (released) return;
        released = true;
        tryUnlink(lockPath);
      };
      return release;
    } catch (error) {
      if (errnoCode(error) !== "EEXIST") throw error;
    }

    const state = isLockStale(lockPath, emptyLockGraceMs, isPidAlive);
    if (state.stale) {
      const reaped = tryReapStaleLock(lockPath, reapPath, state.pid, emptyLockGraceMs, isPidAlive);
      if (reaped && Date.now() < deadline) {
        continue;
      }
    }

    if (Date.now() >= deadline) {
      const holder = state.pid !== null ? ` (held by PID ${state.pid})` : "";
      throw new Error(
        `Timed out after ${lockTimeoutMs}ms waiting for ${lockPath}${holder}; remove ${lockPath} if no \`bun install\` is running.`,
      );
    }

    await sleep(pollIntervalMs);
  }
}

function bunExecutable(): string {
  const execName = basename(process.execPath).toLowerCase();
  if (execName === "bun" || execName === "bun.exe") {
    return process.execPath;
  }
  return "bun";
}

function defaultInstall(webDir: string): void {
  const result = spawnSync(bunExecutable(), ["install", "--frozen-lockfile"], {
    cwd: webDir,
    stdio: "inherit",
  });
  if (result.error) {
    throw new InstallCommandError(
      `Failed to run \`bun install --frozen-lockfile\` in ${webDir}: ${result.error.message}`,
      1,
    );
  }
  if (result.status !== 0) {
    const code = result.status ?? 1;
    const detail = result.signal
      ? `terminated by signal ${result.signal}`
      : `exited with code ${code}`;
    throw new InstallCommandError(
      `\`bun install --frozen-lockfile\` in ${webDir} ${detail}.`,
      code,
    );
  }
}

export async function ensureDeps(options: EnsureDepsOptions): Promise<EnsureDepsResult> {
  const webDir = resolve(options.webDir);
  const install = options.install ?? defaultInstall;
  const lockTimeoutMs = options.lockTimeoutMs ?? DEFAULT_LOCK_TIMEOUT_MS;
  const pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
  const emptyLockGraceMs = options.emptyLockGraceMs ?? DEFAULT_EMPTY_LOCK_GRACE_MS;
  const isPidAlive = options.isPidAlive ?? defaultIsPidAlive;

  const initial = checkDepsState(webDir);
  if (initial.upToDate) {
    if (initial.reason === "mtime-fresh") {
      writeStampAtomic(webDir, initial.lockHash, true);
    }
    return { status: "up-to-date", reason: initial.reason, lockHash: initial.lockHash };
  }

  const release = await acquireLock(
    webDir,
    lockTimeoutMs,
    pollIntervalMs,
    emptyLockGraceMs,
    isPidAlive,
  );
  try {
    // Re-check under the lock: a peer starting cold at the same time may have finished.
    const rechecked = checkDepsState(webDir);
    if (rechecked.upToDate) {
      if (rechecked.reason === "mtime-fresh") {
        writeStampAtomic(webDir, rechecked.lockHash, true);
      }
      return { status: "up-to-date", reason: "installed-by-peer", lockHash: rechecked.lockHash };
    }

    await install(webDir);

    const vpPath = vpBinaryPath(webDir);
    if (!tryLstat(vpPath) || !tryStat(vpPath)) {
      throw new InstallCommandError(
        `\`bun install --frozen-lockfile\` finished, but ${vpPath} is still missing.`,
        1,
      );
    }

    writeStampAtomic(webDir, rechecked.lockHash, false);
    return { status: "installed", reason: rechecked.reason, lockHash: rechecked.lockHash };
  } finally {
    release();
  }
}

function isDirectEntrypoint(): boolean {
  const entry = process.argv[1];
  if (!entry || !import.meta.url.startsWith("file:")) return false;
  const selfPath = fileURLToPath(import.meta.url);
  try {
    return realpathSync(entry) === realpathSync(selfPath);
  } catch {
    return resolve(entry) === resolve(selfPath);
  }
}

if (isDirectEntrypoint()) {
  const webDir = resolve(dirname(fileURLToPath(import.meta.url)), "..");
  const lockPath = lockFilePath(webDir);
  const cleanupOnSignal = (signal: NodeJS.Signals) => {
    try {
      const text = tryReadText(lockPath);
      if (text !== null && parseLockPid(text) === process.pid) {
        tryUnlink(lockPath);
      }
    } catch {
      // Best-effort lock cleanup on signal.
    }
    process.exit(signal === "SIGINT" ? 130 : 143);
  };
  process.once("SIGINT", cleanupOnSignal);
  process.once("SIGTERM", cleanupOnSignal);

  ensureDeps({ webDir })
    .then(() => {
      process.off("SIGINT", cleanupOnSignal);
      process.off("SIGTERM", cleanupOnSignal);
    })
    .catch((error: unknown) => {
      process.off("SIGINT", cleanupOnSignal);
      process.off("SIGTERM", cleanupOnSignal);
      const message = error instanceof Error ? error.message : String(error);
      console.error(`ensure-deps: ${message}`);
      process.exitCode = error instanceof InstallCommandError ? error.exitCode : 1;
    });
}
