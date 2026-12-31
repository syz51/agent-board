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

describe("HealthScreen", () => {
  test("renders all 7 pillars, separates Watchdog, switches token breakdown, and keeps zero inline styles", async () => {
    const { container } = await renderRoute("/health", { seed });

    // Top posture & incident chips
    expect(screen.getByRole("heading", { name: "System Health" })).toBeTruthy();
    expect(screen.getByText("Degraded")).toBeTruthy();
    expect(screen.getByText("Degraded cause:")).toBeTruthy();
    expect(screen.getByText(/Version skew on board/)).toBeTruthy();
    expect(screen.getByText("Watchdog alive")).toBeTruthy();
    expect(screen.getByText("Alert pipeline alive (Watchdog active)")).toBeTruthy();

    // Version skew banner + host cards + services
    expect(screen.getByText("Version skew detected")).toBeTruthy();
    expect(screen.getByText("board-server")).toBeTruthy();
    expect(screen.getByText("prometheus.service")).toBeTruthy();

    // Token analytics & breakdown tab switching
    expect(screen.getByText("Prompt cache hit")).toBeTruthy();
    expect(screen.getByText("84.0%")).toBeTruthy();
    fireEvent.click(screen.getByRole("tab", { name: "By model" }));
    expect(screen.getByText("gemini-4-neon")).toBeTruthy();

    // Storage, backups, Vault, CI, Certs, External alerts
    expect(screen.getByText("media-cold")).toBeTruthy();
    expect(screen.getByText("PostgreSQL primary")).toBeTruthy();
    expect(screen.getByText("StorageQuotaHigh")).toBeTruthy();
    expect(screen.getByText("Vault Internal CA")).toBeTruthy();
    expect(screen.getByText("unsealed")).toBeTruthy();

    // Strict CSP compliance
    expect(container.querySelectorAll("[style]").length).toBe(0);
  });

  test("separates token-only control identities from host cards and excludes clean-exited containers from problems", async () => {
    const baseOverview = state.healthOverview(new URLSearchParams());
    const baseDevices = state.devices();
    await renderRoute("/health", {
      seed(client) {
        seed(client);
        client.setQueryData(queries.devices().queryKey, [
          ...baseDevices,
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
        ]);
        client.setQueryData(queries.healthOverview(7).queryKey, {
          ...baseOverview,
          posture: "incident",
          posture_reasons: ["Control host offline: ctrl-real"],
          hosts: baseOverview.hosts.map((h, idx) =>
            idx === 0
              ? {
                  ...h,
                  containers: [
                    ...h.containers,
                    {
                      name: "dokploy.1.old-task",
                      image: "dokploy/dokploy:v0.31.4",
                      state: "exited",
                      health: "unhealthy",
                      uptime_secs: null,
                      restarts: 0,
                      status_text: "Exited (0) About an hour ago",
                    },
                  ],
                }
              : h,
          ),
        });
      },
    });

    expect(screen.getByText("Incident cause:")).toBeTruthy();
    expect(screen.getByText("Control host offline: ctrl-real")).toBeTruthy();
    expect(screen.getByText("Token-only API identities")).toBeTruthy();
    expect(screen.getByText("mcp-http")).toBeTruthy();
    expect(screen.getByText("Token-only")).toBeTruthy();
    expect(screen.queryByText("Offline")).toBeNull();
    expect(screen.getByText("dokploy.1.old-task")).toBeTruthy();
    expect(screen.getByText("exited (0)")).toBeTruthy();

    fireEvent.click(screen.getByRole("checkbox", { name: "Problems only" }));
    expect(screen.queryByText("dokploy.1.old-task")).toBeNull();
  });

  test("renders sleepable offline hosts as asleep without degraded posture", async () => {
    const baseOverview = state.healthOverview(new URLSearchParams());
    await renderRoute("/health", {
      seed(client) {
        seed(client);
        client.setQueryData(queries.healthOverview(7).queryKey, {
          ...baseOverview,
          posture: "healthy",
          posture_reasons: [],
          incidents: {
            ...baseOverview.incidents,
            firing_alerts: 0,
            failing_jobs: 0,
            overdue_jobs: 0,
            stale_hosts: 0,
            asleep_hosts: 1,
            version_skews: 0,
          },
          version_skews: [],
          hosts: baseOverview.hosts.map((h, idx) =>
            idx === 0 ? { ...h, status: "offline" as const, sleepable: true, asleep: true } : h,
          ),
        });
      },
    });

    expect(screen.getByText("Healthy")).toBeTruthy();
    expect(screen.getByText("host asleep")).toBeTruthy();
    expect(screen.getByText("Asleep")).toBeTruthy();
    expect(screen.queryByText("Degraded cause:")).toBeNull();
  });

  test("toggles drain on unmerged runner DeviceCard and shows errors inline on failure", async () => {
    const localState = new DevState(() => now);
    const baseOverview = localState.healthOverview(new URLSearchParams());
    const unmergedRunner = {
      name: "runner-unmerged",
      role: "runner" as const,
      status: "online" as const,
      status_source: "heartbeat" as const,
      drain: false,
      sleepable: false,
      os: "macos",
      arch: "arm64",
      capacity: { weight_units: 8, mem_gib: 32, cpu_cores: 10 },
      free_units: 6,
      memory: null,
      capabilities: ["os:macos"],
      runners: ["acp"],
      repos: [],
      taints: [],
      preference: 0,
      protocol_features: ["v1-json"],
      heartbeat_at: "2026-11-06T11:59:30Z",
      telemetry_at: null,
    };

    let failNext = true;
    const original = globalThis.fetch;
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      if (url === "/v1/admin/devices/runner-unmerged" && init?.method === "PATCH") {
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
        const patch = JSON.parse(typeof init.body === "string" ? init.body : "{}") as {
          drain?: boolean;
        };
        return Response.json({ ...unmergedRunner, drain: Boolean(patch.drain) });
      }
      if (url === "/v1/devices") {
        return Response.json([...localState.devices(), { ...unmergedRunner, drain: true }]);
      }
      if (url.startsWith("/v1/health/overview")) {
        return Response.json(baseOverview);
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
      const { container } = await renderRoute("/health", {
        seed(client) {
          seed(client);
          client.setQueryData(queries.devices().queryKey, [
            ...localState.devices(),
            unmergedRunner,
          ]);
        },
      });

      const drainBtn = screen.getByRole("button", { name: "Drain runner-unmerged" });
      fireEvent.click(drainBtn);
      await waitFor(() => {
        expect(screen.getByText("only the user may do this")).toBeTruthy();
      });

      fireEvent.click(screen.getByRole("button", { name: "Drain runner-unmerged" }));
      await waitFor(() => {
        expect(screen.getByRole("button", { name: "Undrain runner-unmerged" })).toBeTruthy();
      });
      expect(container.querySelectorAll("[style]").length).toBe(0);
    } finally {
      globalThis.fetch = original;
    }
  });

  test("renders hostile HTML-like tags in posture reasons, alert summary, and host/infra details as inert raw-tag chips", async () => {
    const baseOverview = state.healthOverview(new URLSearchParams());
    const hostileOverview = {
      ...baseOverview,
      posture: "degraded" as const,
      posture_reasons: ["Posture <posture-tag> degraded"],
      hosts: baseOverview.hosts.map((h, idx) =>
        idx === 0
          ? {
              ...h,
              containers: h.containers.map((c, cIdx) =>
                cIdx === 0 ? { ...c, status_text: "Up <container-tag> healthy" } : c,
              ),
              services: h.services.map((s, sIdx) =>
                sIdx === 0 ? { ...s, detail: "Daemon <service-tag> active" } : s,
              ),
            }
          : h,
      ),
      storage: baseOverview.storage.map((s, idx) =>
        idx === 0 ? { ...s, detail: "Pool <storage-tag> near quota" } : s,
      ),
      backups: baseOverview.backups.map((b, idx) =>
        idx === 0 ? { ...b, detail: "Snapshot <backup-tag> ok" } : b,
      ),
      alerts: baseOverview.alerts.map((a) =>
        !a.is_watchdog && a.name.toLowerCase() !== "watchdog"
          ? { ...a, summary: "Quota <script>alert(1)</script> exceeded" }
          : a,
      ),
      vault: baseOverview.vault.map((v, idx) =>
        idx === 0 ? { ...v, detail: "Seal <vault-tag> clear" } : v,
      ),
      ci: baseOverview.ci.map((c, idx) =>
        idx === 0 ? { ...c, detail: "Queue <ci-tag> idle" } : c,
      ),
      certs: baseOverview.certs.map((c, idx) =>
        idx === 0 ? { ...c, detail: "Issuer <cert-tag> valid" } : c,
      ),
    };

    const { container } = await renderRoute("/health", {
      seed(client) {
        seed(client);
        client.setQueryData(queries.healthOverview(7).queryKey, hostileOverview);
      },
    });

    expect(container.querySelector("script, img")).toBeNull();
    const rawTags = [...container.querySelectorAll("code.raw-tag")].map((node) => node.textContent);
    for (const expectedTag of [
      "<posture-tag>",
      "<container-tag>",
      "<service-tag>",
      "<storage-tag>",
      "<backup-tag>",
      "<script>",
      "</script>",
      "<vault-tag>",
      "<ci-tag>",
      "<cert-tag>",
    ]) {
      expect(rawTags).toContain(expectedTag);
    }
  });
});
