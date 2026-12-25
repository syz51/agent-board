import { spawn } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  symlinkSync,
  utimesSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, expect, test } from "vite-plus/test";
import {
  ensureDeps,
  hashLockfile,
  lockFilePath,
  reapFilePath,
  stampFilePath,
} from "./ensure-deps.ts";

const tempDirs: string[] = [];

function makeTempWebDir(lockContent = '{"lockfileVersion":1,"v":"1"}\n'): string {
  const dir = mkdtempSync(join(tmpdir(), "agent-board-ensure-deps-"));
  tempDirs.push(dir);
  writeFileSync(join(dir, "bun.lock"), lockContent, "utf8");
  return dir;
}

/** Create a realistic `node_modules/.bin/vp` symlink pointing at a target binary. */
function writeFakeVp(webDir: string): string {
  const targetDir = join(webDir, "node_modules", "vite-plus", "bin");
  const binDir = join(webDir, "node_modules", ".bin");
  mkdirSync(targetDir, { recursive: true });
  mkdirSync(binDir, { recursive: true });
  const target = join(targetDir, "vp");
  writeFileSync(target, "#!/bin/sh\nexit 0\n", "utf8");
  const link = join(binDir, process.platform === "win32" ? "vp.exe" : "vp");
  rmSync(link, { force: true });
  symlinkSync("../vite-plus/bin/vp", link);
  return link;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) rmSync(dir, { recursive: true, force: true });
  }
});

describe("ensureDeps", () => {
  test("installs when web/node_modules is missing and writes the lockfile stamp", async () => {
    const webDir = makeTempWebDir();
    let installs = 0;

    const result = await ensureDeps({
      webDir,
      install: (dir) => {
        installs += 1;
        writeFakeVp(dir);
      },
    });

    expect(installs).toBe(1);
    expect(result).toEqual({
      status: "installed",
      reason: "missing-vp",
      lockHash: hashLockfile(join(webDir, "bun.lock")),
    });
    expect(readFileSync(stampFilePath(webDir), "utf8").trim()).toBe(result.lockHash);
    expect(existsSync(lockFilePath(webDir))).toBe(false);
  });

  test("no-ops immediately on subsequent runs when vp and bun.lock are up to date", async () => {
    const webDir = makeTempWebDir();
    let installs = 0;
    const install = (dir: string) => {
      installs += 1;
      writeFakeVp(dir);
    };

    const first = await ensureDeps({ webDir, install });
    const second = await ensureDeps({ webDir, install });

    expect(first.status).toBe("installed");
    expect(second).toEqual({
      status: "up-to-date",
      reason: "stamp-match",
      lockHash: first.lockHash,
    });
    expect(installs).toBe(1);
  });

  test("reinstalls when bun.lock changes (stale stamp), then no-ops again", async () => {
    const webDir = makeTempWebDir('{"lockfileVersion":1,"v":"1"}\n');
    let installs = 0;
    const install = (dir: string) => {
      installs += 1;
      writeFakeVp(dir);
    };

    await ensureDeps({ webDir, install });
    expect(installs).toBe(1);

    // Update bun.lock even if its mtime is backdated: the stamp hash must still detect it.
    const lockPath = join(webDir, "bun.lock");
    writeFileSync(lockPath, '{"lockfileVersion":1,"v":"2"}\n', "utf8");
    const past = new Date(Date.now() - 60_000);
    utimesSync(lockPath, past, past);

    const updated = await ensureDeps({ webDir, install });
    expect(installs).toBe(2);
    expect(updated).toEqual({
      status: "installed",
      reason: "stamp-mismatch",
      lockHash: hashLockfile(lockPath),
    });

    const repeat = await ensureDeps({ webDir, install });
    expect(installs).toBe(2);
    expect(repeat).toEqual({
      status: "up-to-date",
      reason: "stamp-match",
      lockHash: updated.lockHash,
    });
  });

  test("adopts an up-to-date manual install without a stamp, and detects newer bun.lock", async () => {
    const webDir = makeTempWebDir('{"lockfileVersion":1,"v":"1"}\n');
    const lockPath = join(webDir, "bun.lock");
    const earlier = new Date(Date.now() - 10_000);
    utimesSync(lockPath, earlier, earlier);
    writeFakeVp(webDir);

    let installs = 0;
    const install = (dir: string) => {
      installs += 1;
      writeFakeVp(dir);
    };

    const adopted = await ensureDeps({ webDir, install });
    expect(installs).toBe(0);
    expect(adopted.status).toBe("up-to-date");
    expect(adopted.reason).toBe("mtime-fresh");
    expect(existsSync(stampFilePath(webDir))).toBe(true);

    // Without a stamp and with bun.lock newer than .bin/vp, preflight must reinstall.
    rmSync(stampFilePath(webDir), { force: true });
    const future = new Date(Date.now() + 10_000);
    utimesSync(lockPath, future, future);

    const stale = await ensureDeps({ webDir, install });
    expect(installs).toBe(1);
    expect(stale.status).toBe("installed");
    expect(stale.reason).toBe("mtime-stale");
  });

  test("reinstalls when node_modules/.bin/vp is a dangling symlink", async () => {
    const webDir = makeTempWebDir();
    const binDir = join(webDir, "node_modules", ".bin");
    mkdirSync(binDir, { recursive: true });
    symlinkSync(
      "../vite-plus/bin/vp",
      join(binDir, process.platform === "win32" ? "vp.exe" : "vp"),
    );

    let installs = 0;
    const result = await ensureDeps({
      webDir,
      install: (dir) => {
        installs += 1;
        writeFakeVp(dir);
      },
    });

    expect(installs).toBe(1);
    expect(result.status).toBe("installed");
    expect(result.reason).toBe("missing-vp");
  });

  test("serializes concurrent cold starts so only one installer runs", async () => {
    const webDir = makeTempWebDir();
    let installs = 0;
    let active = 0;
    let maxActive = 0;

    const install = async (dir: string) => {
      installs += 1;
      active += 1;
      maxActive = Math.max(maxActive, active);
      await new Promise((resolveDelay) => setTimeout(resolveDelay, 80));
      writeFakeVp(dir);
      active -= 1;
    };

    const [a, b, c] = await Promise.all([
      ensureDeps({ webDir, install, pollIntervalMs: 10 }),
      ensureDeps({ webDir, install, pollIntervalMs: 10 }),
      ensureDeps({ webDir, install, pollIntervalMs: 10 }),
    ]);

    expect(installs).toBe(1);
    expect(maxActive).toBe(1);
    const results = [a, b, c];
    expect(results.filter((r) => r.status === "installed")).toHaveLength(1);
    expect(results.filter((r) => r.status === "up-to-date")).toHaveLength(2);
    expect(existsSync(lockFilePath(webDir))).toBe(false);
  });

  test("recovers from a stale lock left by a dead process", async () => {
    const webDir = makeTempWebDir();
    writeFileSync(lockFilePath(webDir), "999999\n", "utf8");

    let installs = 0;
    const result = await ensureDeps({
      webDir,
      isPidAlive: () => false,
      pollIntervalMs: 10,
      install: (dir) => {
        installs += 1;
        writeFakeVp(dir);
      },
    });

    expect(installs).toBe(1);
    expect(result.status).toBe("installed");
    expect(existsSync(lockFilePath(webDir))).toBe(false);
  });

  test("does not write the stamp and releases the lock when install fails", async () => {
    const webDir = makeTempWebDir();

    await expect(
      ensureDeps({
        webDir,
        install: () => {
          throw new Error("simulated install failure");
        },
      }),
    ).rejects.toThrow("simulated install failure");

    expect(existsSync(stampFilePath(webDir))).toBe(false);
    expect(existsSync(lockFilePath(webDir))).toBe(false);
  });

  test("recovers from an abandoned empty lock file past the grace period", async () => {
    const webDir = makeTempWebDir();
    const lockPath = lockFilePath(webDir);
    writeFileSync(lockPath, "", "utf8");
    const past = new Date(Date.now() - 5_000);
    utimesSync(lockPath, past, past);

    let installs = 0;
    const result = await ensureDeps({
      webDir,
      emptyLockGraceMs: 1_000,
      pollIntervalMs: 10,
      install: (dir) => {
        installs += 1;
        writeFakeVp(dir);
      },
    });

    expect(installs).toBe(1);
    expect(result.status).toBe("installed");
    expect(existsSync(lockPath)).toBe(false);
  });

  test("times out with an actionable error when a live process holds the lock", async () => {
    const webDir = makeTempWebDir();
    writeFileSync(lockFilePath(webDir), `${process.pid}\n`, "utf8");

    await expect(
      ensureDeps({
        webDir,
        lockTimeoutMs: 40,
        pollIntervalMs: 10,
        install: (dir) => {
          writeFakeVp(dir);
        },
      }),
    ).rejects.toThrow(`held by PID ${process.pid}`);
  });

  test("enforces lockTimeoutMs without busy-spinning when a fresh .reap sentinel exists", async () => {
    const webDir = makeTempWebDir();
    writeFileSync(lockFilePath(webDir), "999999\n", "utf8");
    writeFileSync(reapFilePath(webDir), "", "utf8");

    let livenessChecks = 0;
    let installs = 0;
    let timerFired = false;
    const timer = setTimeout(() => {
      timerFired = true;
    }, 10);

    try {
      await expect(
        ensureDeps({
          webDir,
          lockTimeoutMs: 120,
          pollIntervalMs: 20,
          isPidAlive: () => {
            livenessChecks += 1;
            return false;
          },
          install: (dir) => {
            installs += 1;
            writeFakeVp(dir);
          },
        }),
      ).rejects.toThrow("held by PID 999999");
    } finally {
      clearTimeout(timer);
    }

    expect(installs).toBe(0);
    expect(timerFired).toBe(true);
    expect(livenessChecks).toBeGreaterThanOrEqual(1);
    expect(livenessChecks).toBeLessThanOrEqual(20);
    expect(existsSync(lockFilePath(webDir))).toBe(true);
    expect(existsSync(reapFilePath(webDir))).toBe(true);
  });

  test("reaps a stale lock after a peer removes the fresh .reap sentinel", async () => {
    const webDir = makeTempWebDir();
    writeFileSync(lockFilePath(webDir), "999999\n", "utf8");
    writeFileSync(reapFilePath(webDir), "", "utf8");

    let installs = 0;
    const releaseSentinel = setTimeout(() => {
      rmSync(reapFilePath(webDir), { force: true });
    }, 25);

    try {
      const result = await ensureDeps({
        webDir,
        lockTimeoutMs: 1_000,
        pollIntervalMs: 15,
        isPidAlive: () => false,
        install: (dir) => {
          installs += 1;
          writeFakeVp(dir);
        },
      });

      expect(installs).toBe(1);
      expect(result.status).toBe("installed");
      expect(existsSync(lockFilePath(webDir))).toBe(false);
      expect(existsSync(reapFilePath(webDir))).toBe(false);
    } finally {
      clearTimeout(releaseSentinel);
    }
  });

  test("fails with an actionable error when bun.lock is missing", async () => {
    const webDir = mkdtempSync(join(tmpdir(), "agent-board-ensure-deps-nolock-"));
    tempDirs.push(webDir);

    await expect(ensureDeps({ webDir })).rejects.toThrow("Missing");
  });

  test("serializes cold starts across separate OS processes", async () => {
    const webDir = makeTempWebDir();
    const countPath = join(webDir, "install-count.log");
    const modulePath = resolve(import.meta.dirname, "ensure-deps.ts");
    const childCode = `
      import { appendFileSync, mkdirSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
      import { join } from "node:path";
      import { ensureDeps } from ${JSON.stringify(modulePath)};
      const webDir = process.argv[1];
      const countPath = process.argv[2];
      const result = await ensureDeps({
        webDir,
        pollIntervalMs: 10,
        install: async (dir) => {
          appendFileSync(countPath, process.pid + "\\n", "utf8");
          await new Promise((r) => setTimeout(r, 120));
          const targetDir = join(dir, "node_modules", "vite-plus", "bin");
          const binDir = join(dir, "node_modules", ".bin");
          mkdirSync(targetDir, { recursive: true });
          mkdirSync(binDir, { recursive: true });
          writeFileSync(join(targetDir, "vp"), "#!/bin/sh\\nexit 0\\n", "utf8");
          const link = join(binDir, process.platform === "win32" ? "vp.exe" : "vp");
          rmSync(link, { force: true });
          symlinkSync("../vite-plus/bin/vp", link);
        },
      });
      console.log(JSON.stringify(result));
    `;

    const runChild = () =>
      new Promise<{ code: number | null; stdout: string; stderr: string }>((resolveRun) => {
        const proc = spawn("bun", ["-e", childCode, webDir, countPath], {
          stdio: ["ignore", "pipe", "pipe"],
        });
        let stdout = "";
        let stderr = "";
        proc.stdout.on("data", (chunk: Buffer) => {
          stdout += chunk.toString("utf8");
        });
        proc.stderr.on("data", (chunk: Buffer) => {
          stderr += chunk.toString("utf8");
        });
        proc.on("close", (code) => resolveRun({ code, stdout, stderr }));
      });

    const [first, second] = await Promise.all([runChild(), runChild()]);
    expect(first.stderr).toBe("");
    expect(second.stderr).toBe("");
    expect(first.code).toBe(0);
    expect(second.code).toBe(0);

    const parsed = [
      JSON.parse(first.stdout.trim()) as { status: string },
      JSON.parse(second.stdout.trim()) as { status: string },
    ];
    expect(parsed.filter((r) => r.status === "installed")).toHaveLength(1);
    expect(parsed.filter((r) => r.status === "up-to-date")).toHaveLength(1);
    const installLines = readFileSync(countPath, "utf8").trim().split("\n");
    expect(installLines).toHaveLength(1);
    expect(existsSync(lockFilePath(webDir))).toBe(false);
  });
});
