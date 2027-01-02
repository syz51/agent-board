import type { QueryClient } from "@tanstack/react-query";
import { fireEvent, screen, waitFor } from "@testing-library/react";
import { describe, expect, test } from "vite-plus/test";
import { DevState } from "../../dev/state.ts";
import { renderRoute } from "../../test/render.tsx";
import { queries } from "../live/query.ts";

const now = Date.parse("2026-11-06T12:00:00Z");
const state = new DevState(() => now);

function seed(client: QueryClient) {
  client.setQueryData(queries.boards().queryKey, state.boards());
  client.setQueryData(queries.agents().queryKey, state.agents(new URLSearchParams()));
  client.setQueryData(
    queries.openAsks().queryKey,
    state.asks(new URLSearchParams({ status: "open" })),
  );
  client.setQueryData(
    queries.activeRuns().queryKey,
    state.runs(new URLSearchParams({ active: "true" })),
  );
  client.setQueryData(queries.devices().queryKey, state.devices());
  client.setQueryData(queries.usageBuckets().queryKey, state.usageBuckets());
  client.setQueryData(queries.schedulerPolicy().queryKey, state.schedulerPolicy());
  client.setQueryData(
    queries.schedulerStats(7).queryKey,
    state.schedulerStats(new URLSearchParams()),
  );
  client.setQueryData(
    queries.schedulerEvaluations(20).queryKey,
    state.schedulerEvaluations(new URLSearchParams()),
  );
  client.setQueryData(
    queries.healthOverview(7).queryKey,
    state.healthOverview(new URLSearchParams()),
  );
}

describe("Fleet redirect to HealthScreen", () => {
  test("redirects /fleet to /health and renders nodes, quota buckets, policy weights, telemetry, and autotune evaluations", async () => {
    const { container } = await renderRoute("/fleet", { seed });
    expect(screen.getByRole("heading", { name: "System Health" })).toBeTruthy();
    expect(screen.getAllByText("control-host").length).toBeGreaterThanOrEqual(1);
    expect(screen.getAllByText("mac-pro").length).toBeGreaterThanOrEqual(1);
    expect(screen.getByText("role=control:no_schedule")).toBeTruthy();
    expect(screen.getByText("weight=heavy:prefer_no_schedule")).toBeTruthy();
    expect(screen.getByText("4 / 12 units (8 free)")).toBeTruthy();
    expect(screen.getByText("antigravity/default")).toBeTruthy();
    expect(screen.getByText("anthropic/default")).toBeTruthy();
    expect(screen.getByText("v1-default")).toBeTruthy();
    expect(screen.getByText("w_kind")).toBeTruthy();
    expect(screen.getByText("conflict_key: 2")).toBeTruthy();
    // Automated evaluation & self-tuning panel.
    expect(screen.getByRole("heading", { name: /Automated evaluation/ })).toBeTruthy();
    expect(screen.getByText("mode: apply")).toBeTruthy();
    expect(screen.getByText("every 6h")).toBeTruthy();
    expect(screen.getAllByText("promoted").length).toBeGreaterThanOrEqual(1);
    expect(screen.getAllByText("v1-default → v2-auto-20261106").length).toBeGreaterThanOrEqual(1);
    expect(screen.getAllByText("+20.9%").length).toBeGreaterThanOrEqual(1);
    expect(screen.getByText("42.0s → 34.0s")).toBeTruthy();
    expect(screen.getByText("0.312 → 0.241")).toBeTruthy();
    expect(screen.getByText("keep")).toBeTruthy();
    // Devices disclose their runners/repos/capabilities.
    expect(screen.getAllByText(/os:linux, arch:amd64/).length).toBeGreaterThanOrEqual(1);
    // Verify zero inline style attributes for strict CSP compliance.
    expect(container.querySelectorAll("[style]").length).toBe(0);
  });

  test("renders empty state when no scheduler evaluations exist yet", async () => {
    await renderRoute("/fleet", {
      seed(client) {
        seed(client);
        client.setQueryData(queries.schedulerEvaluations(20).queryKey, {
          mode: "propose",
          enabled: false,
          interval_secs: 3600,
          evaluations: [],
        });
      },
    });
    expect(screen.getByText("paused")).toBeTruthy();
    expect(screen.getByText("mode: propose")).toBeTruthy();
    expect(screen.getByText("every 1h")).toBeTruthy();
    expect(screen.getByText(/No automated evaluations recorded yet/)).toBeTruthy();
  });

  test("preserves custom days query param in the telemetry window select", async () => {
    await renderRoute("/fleet?days=90", {
      seed(client) {
        seed(client);
        client.setQueryData(
          queries.healthOverview(90).queryKey,
          state.healthOverview(new URLSearchParams({ days: "90" })),
        );
        client.setQueryData(
          queries.schedulerStats(90).queryKey,
          state.schedulerStats(new URLSearchParams({ days: "90" })),
        );
      },
    });
    const select = screen.getByLabelText("Telemetry window") as HTMLSelectElement;
    expect(select.value).toBe("90");
    expect(screen.getByText("Last 90 days")).toBeTruthy();
  });

  test("renders pace hold, next day, stale state, boundary rollover, and hard line on QuotaBucketCard", async () => {
    const liveNow = Date.now();
    const iso = (deltaMs: number) => new Date(liveNow + deltaMs).toISOString();
    const hour = 60 * 60 * 1000;
    const min = 60 * 1000;
    await renderRoute("/fleet", {
      seed(client) {
        seed(client);
        client.setQueryData(queries.usageBuckets().queryKey, [
          {
            provider: "antigravity",
            account: "default",
            five_hour: { percent: 2.0, resets_at: iso(3 * hour) },
            seven_day: { percent: 23.4, resets_at: iso(6 * 24 * hour + 5 * hour) },
            read_at: iso(-2 * min),
            device: "mac-pro",
            reserve: 5.0,
            pace: {
              reserve: 5.0,
              day_start: iso(-19 * hour),
              anchor: 0.4,
              line: 13.9,
              projected: 23.4,
              hard_since: null,
            },
            reserve_until: null,
            reserve_prev: null,
          },
          {
            provider: "anthropic",
            account: "default",
            five_hour: { percent: 31.0, resets_at: iso(-48 * hour) },
            seven_day: { percent: 32.7, resets_at: iso(3 * 24 * hour) },
            read_at: iso(-72 * hour),
            device: "mac-pro",
            reserve: 5.0,
            pace: {
              reserve: 5.0,
              day_start: iso(-75 * hour),
              anchor: 2.9,
              line: 16.0,
              projected: 33.0,
              hard_since: null,
            },
            reserve_until: null,
            reserve_prev: null,
          },
          {
            provider: "openai",
            account: "default",
            five_hour: null,
            seven_day: { percent: 20.0, resets_at: iso(5 * 24 * hour) },
            read_at: iso(-2 * min),
            device: "mac-pro",
            reserve: 5.0,
            pace: {
              reserve: 5.0,
              day_start: iso(-24 * hour - min),
              anchor: 1.0,
              line: 15.0,
              projected: 20.0,
              hard_since: null,
            },
            reserve_until: iso(2 * hour),
            reserve_prev: 10.0,
          },
          {
            provider: "google",
            account: "hard",
            five_hour: { percent: 92.0, resets_at: iso(-2 * min) },
            seven_day: { percent: 96.0, resets_at: iso(3 * 24 * hour) },
            read_at: iso(-5 * min),
            device: "mac-pro",
            reserve: 5.0,
            pace: {
              reserve: 5.0,
              day_start: iso(-26 * hour),
              anchor: 80.0,
              line: 85.0,
              projected: 96.0,
              hard_since: iso(-2 * hour),
            },
            reserve_until: null,
            reserve_prev: null,
          },
        ]);
      },
    });
    expect(screen.getByText("Pace hold")).toBeTruthy();
    expect(screen.getByText(/Next day/)).toBeTruthy();
    expect(screen.getByText("Stale")).toBeTruthy();
    expect(screen.getByText("Pace inactive (stale reading)")).toBeTruthy();
    expect(screen.getByText("New pace day started · awaiting reading")).toBeTruthy();
    expect(screen.getByText(/Reserve 5\.0% \(until/)).toBeTruthy();
    expect(screen.getByText("Hard line")).toBeTruthy();
    expect(screen.getByText("Hard line 95.0% · holds until weekly reset")).toBeTruthy();
  });

  test("distinguishes telemetry-only control hosts and token-only identities from offline runners on /fleet", async () => {
    const baseOverview = state.healthOverview(new URLSearchParams());
    const baseDevices = state.devices();
    const { container } = await renderRoute("/fleet", {
      seed(client) {
        seed(client);
        client.setQueryData(queries.devices().queryKey, [
          ...baseDevices,
          {
            name: "board-host",
            role: "control",
            status: "online",
            status_source: "telemetry",
            drain: false,
            sleepable: false,
            os: null,
            arch: null,
            capacity: null,
            free_units: null,
            memory: null,
            capabilities: [],
            runners: [],
            repos: [],
            taints: [{ key: "role", value: "control", effect: "no_schedule" }],
            preference: 0,
            protocol_features: [],
            heartbeat_at: null,
            telemetry_at: "2026-11-06T11:59:30Z",
          },
          {
            name: "worker-host",
            role: "service_host",
            status: "stale",
            status_source: "telemetry",
            drain: false,
            sleepable: false,
            os: null,
            arch: null,
            capacity: null,
            free_units: null,
            memory: null,
            capabilities: [],
            runners: [],
            repos: [],
            taints: [{ key: "role", value: "service_host", effect: "no_schedule" }],
            preference: 0,
            protocol_features: [],
            heartbeat_at: null,
            telemetry_at: "2026-11-06T11:50:00Z",
          },
          {
            name: "edge-ctrl",
            role: "control",
            status: "offline",
            status_source: "telemetry",
            drain: false,
            sleepable: false,
            os: null,
            arch: null,
            capacity: null,
            free_units: null,
            memory: null,
            capabilities: [],
            runners: [],
            repos: [],
            taints: [{ key: "role", value: "control", effect: "no_schedule" }],
            preference: 0,
            protocol_features: [],
            heartbeat_at: null,
            telemetry_at: "2026-11-06T10:00:00Z",
          },
          {
            name: "mcp-http",
            role: "control",
            status: "offline",
            status_source: "token_only",
            drain: false,
            sleepable: false,
            os: null,
            arch: null,
            capacity: null,
            free_units: null,
            memory: null,
            capabilities: [],
            runners: [],
            repos: [],
            taints: [{ key: "role", value: "control", effect: "no_schedule" }],
            preference: 0,
            protocol_features: [],
            heartbeat_at: null,
            telemetry_at: null,
          },
          {
            name: "laptop-a-user",
            role: "control",
            status: "offline",
            status_source: "token_only",
            drain: false,
            sleepable: false,
            os: null,
            arch: null,
            capacity: null,
            free_units: null,
            memory: null,
            capabilities: [],
            runners: [],
            repos: [],
            taints: [],
            preference: 0,
            protocol_features: [],
            heartbeat_at: null,
            telemetry_at: null,
          },
        ]);
        client.setQueryData(queries.healthOverview(7).queryKey, {
          ...baseOverview,
          hosts: [
            ...baseOverview.hosts,
            {
              host: "board-host",
              device_role: "control",
              status: "online",
              sleepable: false,
              asleep: false,
              os: "linux",
              arch: "amd64",
              uptime_secs: 86400,
              reported_at: "2026-11-06T11:59:30Z",
              collectors: ["host"],
              resources: null,
              network: null,
              versions: {},
              containers: [],
              services: [],
              samples: [],
            },
          ],
        });
      },
    });

    expect(screen.getByText("Online (telemetry)")).toBeTruthy();
    expect(screen.getByText("Stale (telemetry)")).toBeTruthy();
    expect(screen.getByText("Offline (telemetry)")).toBeTruthy();
    expect(screen.getByText("Token-only API identities")).toBeTruthy();
    expect(screen.getByText("mcp-http")).toBeTruthy();
    expect(screen.getByText("laptop-a-user")).toBeTruthy();
    expect(screen.getAllByText("Token-only")).toHaveLength(2);
    expect(screen.queryByText("Offline")).toBeNull();
    expect(screen.queryByRole("button", { name: "Drain mcp-http" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Drain laptop-a-user" })).toBeNull();
    expect(container.querySelectorAll("[style]").length).toBe(0);
  });

  test("toggles drain and undrain on both host telemetry cards and unmerged device cards", async () => {
    const localState = new DevState(() => now);
    const calls: { url: string; method: string | undefined; body: string | undefined }[] = [];
    const original = globalThis.fetch;

    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const body = typeof init?.body === "string" ? init.body : undefined;
      calls.push({ url, method: init?.method, body });
      if (url.startsWith("/v1/admin/devices/") && init?.method === "PATCH") {
        const name = decodeURIComponent(url.slice("/v1/admin/devices/".length));
        return Response.json(localState.updateDevice(name, JSON.parse(body ?? "{}")));
      }
      if (url === "/v1/devices") {
        return Response.json(localState.devices());
      }
      if (url.startsWith("/v1/health/overview")) {
        return Response.json(localState.healthOverview(new URLSearchParams()));
      }
      if (url.startsWith("/v1/stats/scheduler")) {
        return Response.json(localState.schedulerStats(new URLSearchParams()));
      }
      if (url.startsWith("/v1/scheduler/policy")) {
        return Response.json(localState.schedulerPolicy());
      }
      if (url.startsWith("/v1/scheduler/evaluations")) {
        return Response.json(localState.schedulerEvaluations(new URLSearchParams()));
      }
      return Response.json({ code: "not_found", message: url, next: null }, { status: 404 });
    }) as typeof fetch;

    try {
      const { container } = await renderRoute("/fleet", {
        seed(client) {
          client.setQueryData(queries.boards().queryKey, localState.boards());
          client.setQueryData(queries.agents().queryKey, localState.agents(new URLSearchParams()));
          client.setQueryData(
            queries.openAsks().queryKey,
            localState.asks(new URLSearchParams({ status: "open" })),
          );
          client.setQueryData(
            queries.activeRuns().queryKey,
            localState.runs(new URLSearchParams({ active: "true" })),
          );
          client.setQueryData(queries.devices().queryKey, localState.devices());
          client.setQueryData(queries.usageBuckets().queryKey, localState.usageBuckets());
          client.setQueryData(queries.schedulerPolicy().queryKey, localState.schedulerPolicy());
          client.setQueryData(
            queries.schedulerStats(7).queryKey,
            localState.schedulerStats(new URLSearchParams()),
          );
          client.setQueryData(
            queries.schedulerEvaluations(20).queryKey,
            localState.schedulerEvaluations(new URLSearchParams()),
          );
          client.setQueryData(
            queries.healthOverview(7).queryKey,
            localState.healthOverview(new URLSearchParams()),
          );
        },
      });

      const drainMacPro = screen.getByRole("button", { name: "Drain mac-pro" });
      expect(drainMacPro.getAttribute("aria-pressed")).toBe("false");
      fireEvent.click(drainMacPro);

      await waitFor(() => {
        expect(
          calls.some(
            (c) =>
              c.method === "PATCH" &&
              c.url === "/v1/admin/devices/mac-pro" &&
              c.body === '{"drain":true}',
          ),
        ).toBe(true);
      });

      const undrainMacPro = await waitFor(() =>
        screen.getByRole("button", { name: "Undrain mac-pro" }),
      );
      expect(undrainMacPro.getAttribute("aria-pressed")).toBe("true");
      expect(screen.getAllByText("draining").length).toBeGreaterThanOrEqual(1);

      fireEvent.click(undrainMacPro);
      await waitFor(() => {
        expect(
          calls.some(
            (c) =>
              c.method === "PATCH" &&
              c.url === "/v1/admin/devices/mac-pro" &&
              c.body === '{"drain":false}',
          ),
        ).toBe(true);
      });
      await waitFor(() => {
        expect(screen.getByRole("button", { name: "Drain mac-pro" })).toBeTruthy();
      });

      expect(container.querySelectorAll("[style]").length).toBe(0);
    } finally {
      globalThis.fetch = original;
    }
  });

  test("edits device preference inline, validates range, and surfaces server errors", async () => {
    const localState = new DevState(() => now);
    const calls: { url: string; method: string | undefined; body: string | undefined }[] = [];
    const original = globalThis.fetch;
    let failNext = true;

    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const body = typeof init?.body === "string" ? init.body : undefined;
      calls.push({ url, method: init?.method, body });
      if (url.startsWith("/v1/admin/devices/") && init?.method === "PATCH") {
        if (failNext) {
          failNext = false;
          return Response.json(
            {
              code: "forbidden",
              message: "only the user may do this",
              next: "sign in via Tailscale",
            },
            { status: 403 },
          );
        }
        const name = decodeURIComponent(url.slice("/v1/admin/devices/".length));
        return Response.json(localState.updateDevice(name, JSON.parse(body ?? "{}")));
      }
      if (url === "/v1/devices") {
        return Response.json(localState.devices());
      }
      if (url.startsWith("/v1/health/overview")) {
        return Response.json(localState.healthOverview(new URLSearchParams()));
      }
      if (url.startsWith("/v1/stats/scheduler")) {
        return Response.json(localState.schedulerStats(new URLSearchParams()));
      }
      if (url.startsWith("/v1/scheduler/policy")) {
        return Response.json(localState.schedulerPolicy());
      }
      if (url.startsWith("/v1/scheduler/evaluations")) {
        return Response.json(localState.schedulerEvaluations(new URLSearchParams()));
      }
      return Response.json({ code: "not_found", message: url, next: null }, { status: 404 });
    }) as typeof fetch;

    try {
      const { container } = await renderRoute("/fleet", {
        seed(client) {
          client.setQueryData(queries.boards().queryKey, localState.boards());
          client.setQueryData(queries.agents().queryKey, localState.agents(new URLSearchParams()));
          client.setQueryData(
            queries.openAsks().queryKey,
            localState.asks(new URLSearchParams({ status: "open" })),
          );
          client.setQueryData(
            queries.activeRuns().queryKey,
            localState.runs(new URLSearchParams({ active: "true" })),
          );
          client.setQueryData(queries.devices().queryKey, localState.devices());
          client.setQueryData(queries.usageBuckets().queryKey, localState.usageBuckets());
          client.setQueryData(queries.schedulerPolicy().queryKey, localState.schedulerPolicy());
          client.setQueryData(
            queries.schedulerStats(7).queryKey,
            localState.schedulerStats(new URLSearchParams()),
          );
          client.setQueryData(
            queries.schedulerEvaluations(20).queryKey,
            localState.schedulerEvaluations(new URLSearchParams()),
          );
          client.setQueryData(
            queries.healthOverview(7).queryKey,
            localState.healthOverview(new URLSearchParams()),
          );
        },
      });

      const editBtn = screen.getByRole("button", { name: "Edit preference for mac-pro" });
      fireEvent.click(editBtn);

      const input = screen.getByLabelText("Preference for mac-pro");
      const saveBtn = screen.getByRole("button", { name: "Save" });

      fireEvent.change(input, { target: { value: "1001" } });
      expect((saveBtn as HTMLButtonElement).disabled).toBe(true);

      fireEvent.change(input, { target: { value: "20" } });
      expect((saveBtn as HTMLButtonElement).disabled).toBe(false);
      fireEvent.click(saveBtn);

      await waitFor(() => {
        expect(screen.getByText("only the user may do this")).toBeTruthy();
      });

      // Cancelling after an error closes the editor and clears the stale error banner.
      fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
      await waitFor(() => {
        expect(screen.queryByText("only the user may do this")).toBeNull();
      });

      // Re-open and save cleanly.
      fireEvent.click(screen.getByRole("button", { name: "Edit preference for mac-pro" }));
      fireEvent.change(screen.getByLabelText("Preference for mac-pro"), {
        target: { value: "20" },
      });
      fireEvent.click(screen.getByRole("button", { name: "Save" }));
      await waitFor(() => {
        expect(
          calls.some(
            (c) =>
              c.method === "PATCH" &&
              c.url === "/v1/admin/devices/mac-pro" &&
              c.body === '{"preference":20}',
          ),
        ).toBe(true);
      });
      await waitFor(() => {
        expect(
          screen.getByRole("button", { name: "Edit preference for mac-pro" }).textContent,
        ).toContain("Pref 20");
      });

      expect(container.querySelectorAll("[style]").length).toBe(0);
    } finally {
      globalThis.fetch = original;
    }
  });

  test("confirms and deletes a usage bucket, invalidates usage/health/scheduler queries, and surfaces API errors inline", async () => {
    const localState = new DevState(() => now);
    let buckets = [...localState.usageBuckets()];
    const calls: { url: string; method: string | undefined }[] = [];
    const original = globalThis.fetch;
    let failNext = true;

    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      calls.push({ url, method: init?.method });
      if (url === "/v1/usage/anthropic/default" && init?.method === "DELETE") {
        if (failNext) {
          failNext = false;
          return Response.json(
            {
              code: "forbidden",
              message: "only the user may delete usage buckets",
              next: "sign in via Tailscale",
            },
            { status: 403 },
          );
        }
        buckets = buckets.filter((b) => !(b.provider === "anthropic" && b.account === "default"));
        return Response.json({
          provider: "anthropic",
          account: "default",
          deleted_anchors: 2,
          deleted_samples: 14,
        });
      }
      if (url === "/v1/usage/buckets") {
        return Response.json(buckets);
      }
      if (url.startsWith("/v1/health/overview")) {
        return Response.json({
          ...localState.healthOverview(new URLSearchParams()),
          usage_buckets: buckets,
        });
      }
      if (url.startsWith("/v1/stats/scheduler")) {
        return Response.json(localState.schedulerStats(new URLSearchParams()));
      }
      if (url.startsWith("/v1/scheduler/policy")) {
        return Response.json(localState.schedulerPolicy());
      }
      if (url.startsWith("/v1/scheduler/evaluations")) {
        return Response.json(localState.schedulerEvaluations(new URLSearchParams()));
      }
      return Response.json({ code: "not_found", message: url, next: null }, { status: 404 });
    }) as typeof fetch;

    try {
      const { container } = await renderRoute("/fleet", {
        seed(client) {
          client.setQueryData(queries.boards().queryKey, localState.boards());
          client.setQueryData(queries.agents().queryKey, localState.agents(new URLSearchParams()));
          client.setQueryData(
            queries.openAsks().queryKey,
            localState.asks(new URLSearchParams({ status: "open" })),
          );
          client.setQueryData(
            queries.activeRuns().queryKey,
            localState.runs(new URLSearchParams({ active: "true" })),
          );
          client.setQueryData(queries.devices().queryKey, localState.devices());
          client.setQueryData(queries.usageBuckets().queryKey, buckets);
          client.setQueryData(queries.schedulerPolicy().queryKey, localState.schedulerPolicy());
          client.setQueryData(
            queries.schedulerStats(7).queryKey,
            localState.schedulerStats(new URLSearchParams()),
          );
          client.setQueryData(
            queries.schedulerEvaluations(20).queryKey,
            localState.schedulerEvaluations(new URLSearchParams()),
          );
          client.setQueryData(
            queries.healthOverview(7).queryKey,
            localState.healthOverview(new URLSearchParams()),
          );
        },
      });

      // Clicking Delete opens the confirmation dialog without issuing a request yet.
      fireEvent.click(screen.getByRole("button", { name: "Delete anthropic/default" }));
      expect(
        screen.getByRole("heading", { name: /Delete usage bucket anthropic\/default/ }),
      ).toBeTruthy();
      expect(calls.some((c) => c.method === "DELETE")).toBe(false);

      // Cancelling dismisses the dialog without deleting.
      fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
      expect(
        screen.queryByRole("heading", { name: /Delete usage bucket anthropic\/default/ }),
      ).toBeNull();
      expect(calls.some((c) => c.method === "DELETE")).toBe(false);

      // First confirmed attempt fails with 403 and surfaces the API error inline.
      fireEvent.click(screen.getByRole("button", { name: "Delete anthropic/default" }));
      fireEvent.click(screen.getByRole("button", { name: "Delete bucket" }));

      await waitFor(() => {
        expect(screen.getByText("only the user may delete usage buckets")).toBeTruthy();
      });
      expect(screen.getByText("sign in via Tailscale")).toBeTruthy();
      expect(screen.getByText("anthropic/default")).toBeTruthy();

      calls.length = 0;

      // Second confirmed attempt succeeds, removes the card, and invalidates usage, health, and scheduler queries.
      fireEvent.click(screen.getByRole("button", { name: "Delete anthropic/default" }));
      fireEvent.click(screen.getByRole("button", { name: "Delete bucket" }));

      await waitFor(() => {
        expect(
          calls.some((c) => c.method === "DELETE" && c.url === "/v1/usage/anthropic/default"),
        ).toBe(true);
      });
      await waitFor(() => {
        expect(screen.queryByText("anthropic/default")).toBeNull();
      });
      expect(screen.getByText("antigravity/default")).toBeTruthy();

      await waitFor(() => {
        expect(calls.some((c) => c.url === "/v1/usage/buckets")).toBe(true);
        expect(calls.some((c) => c.url.startsWith("/v1/health/overview"))).toBe(true);
        expect(calls.some((c) => c.url.startsWith("/v1/stats/scheduler"))).toBe(true);
        expect(calls.some((c) => c.url.startsWith("/v1/scheduler/policy"))).toBe(true);
      });

      expect(container.querySelectorAll("[style]").length).toBe(0);
    } finally {
      globalThis.fetch = original;
    }
  });
});
