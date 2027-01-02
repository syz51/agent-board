// Dev server: serves the web view against fixture data with a fake event stream, so it
// runs without board-server. Not part of the build.
//
//   bun run dev                     the app on http://localhost:5173, rebuilt on every change
//   bun run preview                 the production build in dist/, same fixtures
//   bun dev/server.ts --events 0    no simulated events (stable screenshots)
//
// Controls, for checking the loading, error and reconnecting states by hand or from a script:
//   /__dev/outage?on=1   every API call answers 500 with an ApiError and live streams drop
//   /__dev/latency?ms=N  delay every API answer by N ms
//   /__dev/emit          produce one simulated event now

import { realpathSync, watch } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { DevApiError, DevState } from "./state.ts";

export interface DevApiRouteOptions {
  isOutage?: () => boolean;
  getLatencyMs?: () => number;
  streams?: Set<() => void>;
}

type Handler = (req: Bun.BunRequest, url: URL) => unknown;

async function body(req: Request): Promise<unknown> {
  try {
    return await req.json();
  } catch {
    throw new DevApiError(400, "invalid", "the body is not JSON", "send a JSON body");
  }
}

async function optionalBody(req: Request): Promise<unknown> {
  const text = (await req.text()).trim();
  if (!text) return {};
  try {
    return JSON.parse(text);
  } catch {
    throw new DevApiError(400, "invalid", "the body is not JSON", "send a JSON body");
  }
}

const notFound = () =>
  Response.json(
    { code: "not_found", message: "no such endpoint", next: "see docs/API.md" },
    { status: 404 },
  );

/**
 * Build the `/healthz` and `/v1/...` route table for the dev server. Exported so unit tests
 * can exercise handlers and assert route parity against `web/src/api/client.ts`.
 */
export function createDevApiRoutes(state: DevState, options: DevApiRouteOptions = {}) {
  const isOutage = options.isOutage ?? (() => false);
  const getLatencyMs = options.getLatencyMs ?? (() => 0);
  const streams = options.streams ?? new Set<() => void>();

  /** Wrap a handler: latency, the outage switch, JSON answers and `ApiError` bodies. */
  function api(handler: Handler) {
    return async (req: Bun.BunRequest) => {
      const latencyMs = getLatencyMs();
      if (latencyMs > 0) await Bun.sleep(latencyMs);
      if (isOutage()) {
        return Response.json(
          {
            code: "internal",
            message: "The board database is unavailable (simulated outage).",
            next: "retry in a minute",
          },
          { status: 500 },
        );
      }
      try {
        return Response.json(await handler(req, new URL(req.url)));
      } catch (error) {
        if (error instanceof DevApiError)
          return Response.json(error.body(), { status: error.status });
        throw error;
      }
    };
  }

  function eventStream(req: Request, since: number): Response {
    const encoder = new TextEncoder();
    let close = () => {};
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        const send = (text: string) => controller.enqueue(encoder.encode(text));
        const sendEvent = (event: { seq: number }) =>
          send(`id: ${event.seq}\ndata: ${JSON.stringify(event)}\n\n`);
        send(": connected\n\n");
        for (const event of state.eventsSince(since)) sendEvent(event);
        const unsubscribe = state.onEvent(sendEvent);
        const ping = setInterval(() => send(": ping\n\n"), 15_000);
        close = () => {
          unsubscribe();
          clearInterval(ping);
          streams.delete(close);
          try {
            controller.close();
          } catch {
            // Already closed by the client.
          }
        };
        streams.add(close);
        req.signal.addEventListener("abort", close);
      },
      cancel: () => close(),
    });
    return new Response(stream, {
      headers: { "content-type": "text/event-stream", "cache-control": "no-store" },
    });
  }

  return {
    "/healthz": () =>
      isOutage()
        ? new Response("unavailable", { status: 503 })
        : Response.json({ ok: true, seq: state.seq }),
    "/v1/boards": api(() => state.boards()),
    "/v1/boards/:slug": {
      GET: api((req) => state.board(req.params.slug ?? "")),
      PATCH: api(async (req) => state.updateBoard(req.params.slug ?? "", await body(req))),
    },
    "/v1/boards/:slug/rank": {
      POST: api(async (req) => state.rankTasks(req.params.slug ?? "", await body(req))),
    },
    "/v1/tasks": api((_, url) => state.tasks(url.searchParams)),
    "/v1/tasks/:id": {
      GET: api((req) => state.task(req.params.id ?? "")),
      PATCH: api(async (req) => state.updateTask(req.params.id ?? "", await body(req))),
    },
    "/v1/tasks/:id/surface": {
      POST: api(async (req) =>
        state.surfaceTask(decodeURIComponent(req.params.id ?? ""), await optionalBody(req)),
      ),
    },
    "/v1/agents": api((_, url) => state.agents(url.searchParams)),
    "/v1/agents/:id/handoff": api((req) => state.handoff(req.params.id ?? "")),
    "/v1/agents/:id/said": api((req, url) => state.said(req.params.id ?? "", url.searchParams)),
    "/v1/asks": api((_, url) => state.asks(url.searchParams)),
    "/v1/asks/:id": api((req) => state.ask(Number(req.params.id))),
    "/v1/asks/:id/answer": {
      POST: api(async (req) => state.answerAsk(Number(req.params.id), await body(req))),
    },
    "/v1/secrets": api(() => state.secrets()),
    "/v1/secrets/:id": api((req) => state.secret(req.params.id ?? "")),
    "/v1/secrets/:id/submit": {
      POST: api(async (req) => state.submitSecret(req.params.id ?? "", await body(req))),
    },
    "/v1/secrets/:id/decline": {
      POST: api((req) => state.declineSecret(req.params.id ?? "")),
    },
    "/v1/runs": api((_, url) => state.runs(url.searchParams)),
    "/v1/runs/:id": api((req) => state.run(req.params.id ?? "")),
    "/v1/runs/:id/events": async (req: Bun.BunRequest) => {
      const id = req.params.id ?? "";
      const url = new URL(req.url);
      if (req.headers.get("accept")?.includes("text/event-stream")) {
        if (isOutage()) return new Response("unavailable", { status: 503 });
        const lastEventId = Number(req.headers.get("last-event-id") ?? 0);
        const queryAfter = Number(url.searchParams.get("after_seq") ?? 0);
        const effectiveAfter = Math.max(
          Number.isFinite(lastEventId) ? lastEventId : 0,
          Number.isFinite(queryAfter) ? queryAfter : 0,
        );
        const effectiveParams = new URLSearchParams(url.searchParams);
        effectiveParams.set("after_seq", String(effectiveAfter));
        effectiveParams.delete("limit");
        let backlog;
        try {
          backlog = state.runEvents(id, effectiveParams);
        } catch (error) {
          if (error instanceof DevApiError) {
            return Response.json(error.body(), { status: error.status });
          }
          throw error;
        }
        const encoder = new TextEncoder();
        let close = () => {};
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            const send = (text: string) => controller.enqueue(encoder.encode(text));
            const sendEvent = (ev: { seq: number }) =>
              send(`id: ${ev.seq}\ndata: ${JSON.stringify(ev)}\n\n`);
            send(": connected\n\n");
            for (const ev of backlog) sendEvent(ev);
            const unsubscribe = state.onRunEvent(id, sendEvent);
            const ping = setInterval(() => send(": ping\n\n"), 15_000);
            close = () => {
              unsubscribe();
              clearInterval(ping);
              streams.delete(close);
              try {
                controller.close();
              } catch {
                // Already closed by the client.
              }
            };
            streams.add(close);
            req.signal.addEventListener("abort", close);
          },
          cancel: () => close(),
        });
        return new Response(stream, {
          headers: { "content-type": "text/event-stream", "cache-control": "no-store" },
        });
      }
      return api(() => state.runEvents(id, url.searchParams))(req);
    },
    "/v1/runs/:id/steer": {
      POST: api(async (req) => state.steerRun(req.params.id ?? "", await body(req))),
    },
    "/v1/runs/:id/cancel": {
      POST: api(async (req) => state.cancelRun(req.params.id ?? "", await body(req))),
    },
    "/v1/devices": api(() => state.devices()),
    "/v1/admin/devices/:name": {
      PATCH: api(async (req) => state.updateDevice(req.params.name ?? "", await body(req))),
    },
    "/v1/usage/buckets": api(() => state.usageBuckets()),
    "/v1/usage/:provider/:account": {
      DELETE: api((req) =>
        state.deleteUsageBucket(
          decodeURIComponent(req.params.provider ?? ""),
          decodeURIComponent(req.params.account ?? ""),
        ),
      ),
    },
    "/v1/scheduler/policy": api(() => state.schedulerPolicy()),
    "/v1/scheduler/evaluations": api((_, url) => state.schedulerEvaluations(url.searchParams)),
    "/v1/scheduler/evaluations/run": {
      POST: api(() => state.runSchedulerEvaluation()),
    },
    "/v1/stats/scheduler": api((_, url) => state.schedulerStats(url.searchParams)),
    "/v1/health/overview": api((_, url) => state.healthOverview(url.searchParams)),
    "/v1/health/refresh": {
      POST: api(() => state.refreshHealth()),
    },
    "/v1/schedules": api((_, url) => state.schedules(url.searchParams)),
    "/v1/schedules/:key/history": api((req) =>
      state.scheduleHistory(decodeURIComponent(req.params.key ?? "")),
    ),
    "/v1/events": async (req: Bun.BunRequest) => {
      const url = new URL(req.url);
      const since = Number(
        req.headers.get("last-event-id") ?? url.searchParams.get("since") ?? state.seq,
      );
      if (req.headers.get("accept")?.includes("text/event-stream")) {
        if (isOutage()) return new Response("unavailable", { status: 503 });
        return eventStream(req, since);
      }
      return api(() =>
        state.events(
          since,
          Number(url.searchParams.get("limit") ?? 100),
          url.searchParams.get("board"),
        ),
      )(req);
    },
    "/v1/*": notFound,
  };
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

async function startDevServer() {
  const [{ build }, { NONCE_PLACEHOLDER }] = await Promise.all([
    import("vite-plus"),
    import("../vite.config.ts"),
  ]);

  const { values: args } = parseArgs({
    options: {
      port: { type: "string", default: "5173" },
      events: { type: "string", default: "8000" },
      latency: { type: "string", default: "0" },
      dist: { type: "boolean", default: false },
    },
  });

  const state = new DevState();
  let outage = false;
  let latencyMs = Number(args.latency);
  const streams = new Set<() => void>();

  const root = join(import.meta.dir, "..");
  // The dev build goes to a cache directory, rebuilt when a source file changes; reload the
  // page to see the change. `--dist` serves the production build as it is.
  const distDir = args.dist ? join(root, "dist") : join(root, "node_modules", ".cache", "web-dev");

  async function rebuild(): Promise<void> {
    const started = performance.now();
    try {
      await build({
        root,
        configFile: join(root, "vite.config.ts"),
        mode: "development",
        logLevel: "warn",
        build: {
          outDir: distDir,
          emptyOutDir: true,
          minify: false,
          sourcemap: true,
        },
      });
      console.log(`built in ${Math.round(performance.now() - started)} ms`);
    } catch (error) {
      if (error instanceof AggregateError) for (const log of error.errors) console.error(log);
      console.error(error instanceof Error ? error.message : error);
    }
  }

  if (!args.dist) {
    await rebuild();
    // One build at a time, since each replaces the output directory; changes during a build
    // start one more build after it.
    let pending: ReturnType<typeof setTimeout> | undefined;
    let building: Promise<void> | undefined;
    let again = false;
    const run = async () => {
      if (building) {
        again = true;
        return;
      }
      do {
        again = false;
        building = rebuild();
        await building;
      } while (again);
      building = undefined;
    };
    const changed = () => {
      clearTimeout(pending);
      pending = setTimeout(() => void run(), 100);
    };
    watch(join(root, "src"), { recursive: true }, changed);
    watch(join(root, "index.html"), changed);
  }

  async function serveDist(req: Request): Promise<Response> {
    const path = new URL(req.url).pathname;
    if (path.startsWith("/assets/")) {
      const file = Bun.file(join(distDir, path));
      if (await file.exists()) return new Response(file);
      return new Response("not found", { status: 404 });
    }
    const index = Bun.file(join(distDir, "index.html"));
    // Missing while a rebuild replaces the output directory, or before the first build.
    if (!(await index.exists())) {
      return new Response("The web view is building; reload in a moment.", { status: 503 });
    }
    // A fresh style nonce per page, as board-server does.
    const nonce = crypto.randomUUID().replaceAll("-", "");
    const html = (await index.text()).replaceAll(NONCE_PLACEHOLDER, nonce);
    return new Response(html, {
      headers: { "content-type": "text/html", "cache-control": "no-store" },
    });
  }

  const server = Bun.serve({
    port: Number(args.port),
    idleTimeout: 0,
    routes: {
      ...createDevApiRoutes(state, {
        isOutage: () => outage,
        getLatencyMs: () => latencyMs,
        streams,
      }),
      "/__dev/outage": (req) => {
        outage = new URL(req.url).searchParams.get("on") !== "0";
        if (outage) for (const close of [...streams]) close();
        return Response.json({ outage });
      },
      "/__dev/latency": (req) => {
        latencyMs = Number(new URL(req.url).searchParams.get("ms") ?? 0);
        return Response.json({ latencyMs });
      },
      "/__dev/emit": () => Response.json(state.simulate()),
      "/*": serveDist,
    },
  });

  const every = Number(args.events);
  if (every > 0) setInterval(() => state.simulate(), every);

  console.log(
    `agent-board web (${args.dist ? "dist" : "dev"}) on ${server.url}` +
      (every > 0 ? `, a simulated event every ${every / 1000}s` : ", no simulated events"),
  );
}

if (isDirectEntrypoint()) {
  await startDevServer();
}
