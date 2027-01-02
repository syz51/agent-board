import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, test } from "vite-plus/test";
import { ApiFailure, createApi, type Fetch } from "../src/api/client.ts";
import { surfaceTaskResponse } from "../src/api/schema.ts";
import { createDevApiRoutes } from "./server.ts";
import { DevApiError, DevState } from "./state.ts";

interface ClientRouteRef {
  method: string;
  pattern: string;
}

/**
 * Extract every `(method, /v1/...)` route referenced in `web/src/api/client.ts` by scanning
 * non-comment string and template literals, normalizing path interpolations to `:param` and
 * stripping `${query(...)}` suffixes.
 */
function extractClientV1Routes(source: string): ClientRouteRef[] {
  const found: ClientRouteRef[] = [];
  let stripped = "";
  let i = 0;

  const detectMethod = (prefix: string): string => {
    const match = /request(?:<[^()]*>)?\(\s*["'](GET|POST|PATCH|PUT|DELETE)["']\s*,\s*$/.exec(
      prefix,
    );
    return match?.[1] ?? "GET";
  };

  while (i < source.length) {
    const ch = source[i];
    const next = source[i + 1];

    // Line comment.
    if (ch === "/" && next === "/") {
      while (i < source.length && source[i] !== "\n") i += 1;
      continue;
    }
    // Block comment.
    if (ch === "/" && next === "*") {
      i += 2;
      while (i < source.length && !(source[i] === "*" && source[i + 1] === "/")) i += 1;
      i += 2;
      continue;
    }
    // Quoted string literal.
    if (ch === '"' || ch === "'") {
      const quote = ch;
      const prefix = stripped;
      let content = "";
      i += 1;
      while (i < source.length && source[i] !== quote) {
        if (source[i] === "\\" && i + 1 < source.length) {
          content += source[i + 1];
          i += 2;
        } else {
          content += source[i];
          i += 1;
        }
      }
      i += 1;
      if (content.startsWith("/v1/")) {
        const pattern = content.split("?")[0] ?? content;
        found.push({ method: detectMethod(prefix), pattern });
      }
      stripped += `${quote}${content}${quote}`;
      continue;
    }
    // Template literal with brace-balanced `${...}` expressions.
    if (ch === "`") {
      const prefix = stripped;
      let pattern = "";
      let raw = "`";
      i += 1;
      while (i < source.length && source[i] !== "`") {
        if (source[i] === "\\" && i + 1 < source.length) {
          pattern += source.charAt(i + 1);
          raw += source.slice(i, i + 2);
          i += 2;
        } else if (source[i] === "$" && source[i + 1] === "{") {
          raw += "${";
          i += 2;
          let depth = 1;
          let expr = "";
          while (i < source.length && depth > 0) {
            const c = source[i];
            if (c === '"' || c === "'" || c === "`") {
              const q = c;
              expr += c;
              raw += c;
              i += 1;
              while (i < source.length && source[i] !== q) {
                if (source[i] === "\\" && i + 1 < source.length) {
                  const pair = source.slice(i, i + 2);
                  expr += pair;
                  raw += pair;
                  i += 2;
                } else {
                  expr += source[i];
                  raw += source[i];
                  i += 1;
                }
              }
              if (i < source.length) {
                expr += source[i];
                raw += source[i];
                i += 1;
              }
              continue;
            }
            if (c === "{") depth += 1;
            else if (c === "}") depth -= 1;
            if (depth > 0) expr += c;
            raw += c;
            i += 1;
          }
          if (!expr.trim().startsWith("query(")) {
            pattern += ":param";
          }
        } else {
          pattern += source[i];
          raw += source[i];
          i += 1;
        }
      }
      raw += "`";
      i += 1;
      if (pattern.startsWith("/v1/")) {
        const cleaned = pattern.split("?")[0] ?? pattern;
        found.push({ method: detectMethod(prefix), pattern: cleaned });
      }
      stripped += raw;
      continue;
    }

    stripped += ch;
    i += 1;
  }

  // Deduplicate by `METHOD pattern`.
  const unique = new Map<string, ClientRouteRef>();
  for (const ref of found) {
    unique.set(`${ref.method} ${ref.pattern}`, ref);
  }
  return [...unique.values()].sort((a, b) =>
    `${a.pattern} ${a.method}`.localeCompare(`${b.pattern} ${b.method}`),
  );
}

function normalizeRoutePattern(routePath: string): string {
  return routePath.replace(/:[^/]+/g, ":param");
}

function createRouteFetch(routes: ReturnType<typeof createDevApiRoutes>): Fetch {
  const entries = Object.entries(routes)
    .filter(([path]) => !path.includes("*"))
    .map(([pattern, handler]) => {
      const paramNames: string[] = [];
      const regexSrc = pattern.replace(/:([^/]+)/g, (_, name: string) => {
        paramNames.push(name);
        return "([^/]+)";
      });
      return {
        pattern,
        regex: new RegExp(`^${regexSrc}$`),
        paramNames,
        handler,
      };
    });

  return async (input, init) => {
    const url = new URL(input, "http://board.test");
    const method = (init?.method ?? "GET").toUpperCase();
    for (const entry of entries) {
      const match = entry.regex.exec(url.pathname);
      if (!match) continue;
      const params: Record<string, string> = {};
      for (let idx = 0; idx < entry.paramNames.length; idx += 1) {
        const name = entry.paramNames[idx];
        const value = match[idx + 1];
        if (name !== undefined && value !== undefined) {
          params[name] = value;
        }
      }
      const req = Object.assign(new Request(url.toString(), init), {
        params,
      }) as unknown as Bun.BunRequest;
      const target = entry.handler;
      if (typeof target === "function") {
        return await target(req);
      }
      const methodHandler = (
        target as Record<string, ((r: Bun.BunRequest) => Promise<Response> | Response) | undefined>
      )[method];
      if (methodHandler) {
        return await methodHandler(req);
      }
      return Response.json(
        { code: "method_not_allowed", message: `${method} not allowed`, next: null },
        { status: 405 },
      );
    }
    return routes["/v1/*"]();
  };
}

describe("web/dev server & fixtures", () => {
  const fixedNow = () => Date.parse("2026-11-06T12:00:00Z");

  test("fixtures include device-rpc-v1 on at least one online heartbeat runner", () => {
    const state = new DevState(fixedNow);
    const eligible = state
      .devices()
      .filter(
        (d) =>
          d.role === "runner" &&
          d.status === "online" &&
          d.status_source === "heartbeat" &&
          d.protocol_features.includes("device-rpc-v1"),
      );
    expect(eligible.length).toBeGreaterThanOrEqual(1);
    expect(eligible.some((d) => d.name === "mac-pro")).toBe(true);
  });

  test("POST /v1/tasks/:id/surface decodes with surfaceTaskResponse and updates dev state", async () => {
    const state = new DevState(fixedNow);
    const routes = createDevApiRoutes(state);
    const api = createApi(createRouteFetch(routes));

    // Surface an open task with default device auto-selection.
    const surfaced = await api.surfaceTask("factory-15");
    expect(surfaceTaskResponse(surfaced, "")).toEqual(surfaced);
    expect(surfaced).toMatchObject({
      device: "mac-pro",
      host_kind: "t3",
      session_id: "thr-surface-1",
      agent_id: "t3:thr-surface-1",
      deep_link: "https://t3.example/threads/env-1/thr-surface-1",
      project: "factory",
      branch: "task/factory-15",
      ask_id: null,
      previous_owner: null,
    });
    expect(surfaced.note_id).toEqual(expect.any(Number));
    expect(surfaced.task.status).toBe("doing");
    expect(surfaced.task.owner).toBe("t3:thr-surface-1");

    // Task detail reflects ownership transfer, Trail Rule note, and task_taken event.
    const detail = await api.task("factory-15");
    expect(detail.task.owner).toBe("t3:thr-surface-1");
    expect(detail.notes.some((note) => note.id === surfaced.note_id)).toBe(true);
    expect(detail.history.some((ev) => ev.type === "task_taken")).toBe(true);

    // Explicit device & open ask_id are honored.
    const askSurfaced = await api.surfaceTask("factory-17", { device: "mac-pro", ask_id: 7 });
    expect(askSurfaced.device).toBe("mac-pro");
    expect(askSurfaced.ask_id).toBe(7);
    expect(askSurfaced.task.status).toBe("doing");
  });

  test("POST /v1/tasks/:id/surface rejects missing, closed, unaccepted proposal, and invalid requests", async () => {
    const state = new DevState(fixedNow);
    const routes = createDevApiRoutes(state);
    const api = createApi(createRouteFetch(routes));

    const expectFailure = async (promise: Promise<unknown>) => {
      try {
        await promise;
      } catch (error) {
        if (error instanceof ApiFailure) return error;
        throw error;
      }
      throw new Error("expected surfaceTask to fail");
    };

    // Unknown task -> 404 not_found.
    expect(await expectFailure(api.surfaceTask("factory-999"))).toMatchObject({
      status: 404,
      code: "not_found",
    });

    // Closed (done) task -> 400 invalid_transition.
    expect(await expectFailure(api.surfaceTask("factory-9"))).toMatchObject({
      status: 400,
      code: "invalid_transition",
    });

    // Unaccepted proposal -> 400 unaccepted_proposal.
    expect(await expectFailure(api.surfaceTask("web-view-4"))).toMatchObject({
      status: 400,
      code: "unaccepted_proposal",
    });

    // Device without device-rpc-v1 -> 409 refused.
    expect(
      await expectFailure(api.surfaceTask("factory-15", { device: "runner-linux-1" })),
    ).toMatchObject({
      status: 409,
      code: "refused",
    });

    // Ask not attached to task -> 400 invalid.
    expect(await expectFailure(api.surfaceTask("factory-15", { ask_id: 7 }))).toMatchObject({
      status: 400,
      code: "invalid",
    });

    // Answered ask on the same task -> 400 invalid_transition.
    await api.answerAsk(7, "The existing ops chat");
    expect(await expectFailure(api.surfaceTask("factory-17", { ask_id: 7 }))).toMatchObject({
      status: 400,
      code: "invalid_transition",
    });

    // Direct DevState error check for non-object body.
    expect(() => state.surfaceTask("factory-15", "not-an-object")).toThrow(DevApiError);
  });

  test("deletes usage buckets via DELETE /v1/usage/:provider/:account and emits usage_bucket_deleted", () => {
    const state = new DevState(fixedNow);
    const before = state.usageBuckets().length;
    const deleted = state.deleteUsageBucket("anthropic", "default");
    expect(deleted).toEqual({
      provider: "anthropic",
      account: "default",
      deleted_anchors: 1,
      deleted_samples: 6,
    });
    expect(state.usageBuckets().length).toBe(before - 1);
    expect(
      state
        .healthOverview(new URLSearchParams())
        .usage_buckets.some((b) => b.provider === "anthropic" && b.account === "default"),
    ).toBe(false);
    expect(state.events(0, 100, null).events.at(-1)).toMatchObject({
      type: "usage_bucket_deleted",
      payload: { provider: "anthropic", account: "default" },
    });
    expect(() => state.deleteUsageBucket("anthropic", "default")).toThrow(DevApiError);
  });

  test("every /v1/... route referenced in web/src/api/client.ts has a matching route entry in web/dev/server.ts", () => {
    const clientPath = resolve(import.meta.dirname, "../src/api/client.ts");
    const clientSource = readFileSync(clientPath, "utf8");
    const clientRoutes = extractClientV1Routes(clientSource);

    // Sanity check that the extractor actually found the client routes across HTTP methods.
    expect(clientRoutes.length).toBeGreaterThanOrEqual(25);
    expect(clientRoutes).toContainEqual({ method: "GET", pattern: "/v1/devices" });
    expect(clientRoutes).toContainEqual({ method: "PATCH", pattern: "/v1/tasks/:param" });
    expect(clientRoutes).toContainEqual({
      method: "POST",
      pattern: "/v1/tasks/:param/surface",
    });
    expect(clientRoutes).toContainEqual({
      method: "POST",
      pattern: "/v1/secrets/:param/submit",
    });

    const routes = createDevApiRoutes(new DevState(fixedNow));
    const devRouteMap = new Map<string, (typeof routes)[keyof typeof routes]>();
    for (const [routePath, handler] of Object.entries(routes)) {
      if (routePath.includes("*")) continue;
      devRouteMap.set(normalizeRoutePattern(routePath), handler);
    }

    const missing: string[] = [];
    for (const ref of clientRoutes) {
      const entry = devRouteMap.get(ref.pattern);
      if (!entry) {
        missing.push(`${ref.method} ${ref.pattern} (no route entry in web/dev/server.ts)`);
        continue;
      }
      if (typeof entry === "function") {
        if (ref.method !== "GET") {
          missing.push(
            `${ref.method} ${ref.pattern} (route in web/dev/server.ts is a GET-only handler; add explicit ${ref.method} method map)`,
          );
        }
      } else {
        const methods = entry as Record<string, unknown>;
        if (!(ref.method in methods)) {
          missing.push(
            `${ref.method} ${ref.pattern} (route exists in web/dev/server.ts without ${ref.method} handler)`,
          );
        }
      }
    }

    expect(missing).toEqual([]);
  });
});
