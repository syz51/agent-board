import type { QueryClient } from "@tanstack/react-query";
import { fireEvent, screen } from "@testing-library/react";
import { describe, expect, test } from "vite-plus/test";
import { DevState } from "../../dev/state.ts";
import { renderRoute } from "../../test/render.tsx";
import { queries } from "../live/query.ts";
import { safeJobLink } from "./schedules.tsx";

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
  client.setQueryData(queries.schedules({}).queryKey, state.schedules(new URLSearchParams()));
  client.setQueryData(
    queries.scheduleHistory("mac-pro:launchd:com.example.storage.prune").queryKey,
    state.scheduleHistory("mac-pro:launchd:com.example.storage.prune"),
  );
}

describe("SchedulesScreen", () => {
  test("renders KPI strip, grouped table, OS hidden badge, detail drawer, and 24h timeline with zero inline styles", async () => {
    const { container } = await renderRoute("/schedules", { seed });

    expect(screen.getByRole("heading", { name: "Schedules" })).toBeTruthy();
    expect(screen.getByText("Storage repository prune")).toBeTruthy();
    expect(screen.getByText("Daily engineering digest")).toBeTruthy();
    expect(screen.getByText("TLS certificate check")).toBeTruthy();
    // OS timer hidden by default
    expect(screen.queryByText("Daily apt download activities")).toBeNull();
    expect(screen.getByText("(1)")).toBeTruthy();

    // Open detail drawer for the failing job
    fireEvent.click(screen.getByRole("button", { name: "Storage repository prune" }));
    expect(await screen.findByText("Last error output (redacted)")).toBeTruthy();
    expect(screen.getAllByText(/stale lock held by old PID/).length).toBeGreaterThanOrEqual(1);
    expect(screen.getByText(/Recent run & state history/)).toBeTruthy();

    // Switch to 24h timeline view
    fireEvent.click(screen.getByRole("button", { name: "Close job details" }));
    fireEvent.click(screen.getByRole("tab", { name: "24h Timeline" }));
    expect(
      await screen.findByLabelText("24-hour JST scheduled jobs cadence timeline"),
    ).toBeTruthy();

    // Strict CSP compliance
    expect(container.querySelectorAll("[style]").length).toBe(0);
  });

  test("renders hostile HTML-like tags in job.name, job.last_error, and history error_summary as inert raw-tag chips", async () => {
    const base = state.schedules(new URLSearchParams());
    const baseHistory = state.scheduleHistory("mac-pro:launchd:com.example.storage.prune");
    const hostileJobKey = "mac-pro:launchd:com.example.storage.prune";
    const hostileSchedules = {
      ...base,
      jobs: base.jobs.map((job) =>
        job.job_key === hostileJobKey
          ? {
              ...job,
              name: "Prune <script>alert(1)</script>",
              last_error: 'Lock </board> <img src=x onerror="alert(2)">',
              schedule_raw: "StartInterval=900",
              schedule_human: "every 15m",
              expected_interval_secs: 900,
            }
          : job,
      ),
    };
    const hostileHistory = {
      ...baseHistory,
      entries: baseHistory.entries.map((entry, idx) =>
        idx === 0 ? { ...entry, error_summary: "Exit <history-tag> failed" } : entry,
      ),
    };

    const { container } = await renderRoute("/schedules", {
      seed(client) {
        seed(client);
        client.setQueryData(queries.schedules({}).queryKey, hostileSchedules);
        client.setQueryData(queries.scheduleHistory(hostileJobKey).queryKey, hostileHistory);
      },
    });

    expect(container.querySelector("script, img")).toBeNull();
    const rawTagsIn = (el: Element | null) =>
      [...(el?.querySelectorAll("code.raw-tag") ?? [])].map((node) => node.textContent);

    // Table row job.name button and inline job.last_error
    const rowButton = screen.getByRole("button", { name: /^Prune / });
    expect(rowButton.textContent).toBe("Prune <script>alert(1)</script>");
    expect(rawTagsIn(rowButton)).toEqual(["<script>", "</script>"]);
    const row = rowButton.closest("tr");
    expect(rawTagsIn(row)).toEqual([
      "<script>",
      "</script>",
      "</board>",
      '<img src=x onerror="alert(2)">',
    ]);

    // Open detail drawer and check DialogTitle + history error_summary
    fireEvent.click(rowButton);
    const dialog = await screen.findByRole("dialog");
    expect(rawTagsIn(dialog.querySelector("h2"))).toEqual(["<script>", "</script>"]);
    expect(rawTagsIn(dialog)).toContain("<history-tag>");
    expect(container.querySelector("script, img")).toBeNull();

    // Switch to 24h timeline view and check periodic pill job.name
    fireEvent.click(screen.getByRole("button", { name: "Close job details" }));
    fireEvent.click(screen.getByRole("tab", { name: "24h Timeline" }));
    const periodicHeading = await screen.findByRole("heading", {
      name: /Periodic \/ interval jobs/,
    });
    const periodicCard = periodicHeading.closest("div");
    expect(rawTagsIn(periodicCard)).toContain("<script>");
    expect(rawTagsIn(periodicCard)).toContain("</script>");
    expect(container.querySelector("script, img")).toBeNull();
  });

  test("safeJobLink preserves T3 links and generalizes non-T3 interactive harness links", () => {
    const bases = new Map([["env-1", "https://t3.example/threads/"]]);
    expect(safeJobLink("t3://thread/abc", bases)).toEqual({
      href: "t3://thread/abc",
      label: "Open in T3 Code",
    });
    expect(safeJobLink("t3-thread://v2/env-1/mcp:abc", bases)).toEqual({
      href: "https://t3.example/threads/env-1/mcp%3Aabc",
      label: "Open in T3 Code",
    });
    expect(safeJobLink("https://t3.example/threads/env-1/thread-1", bases)).toEqual({
      href: "https://t3.example/threads/env-1/thread-1",
      label: "Open in T3 Code",
    });
    expect(safeJobLink("https://herder.example/sessions/run-42", bases)).toEqual({
      href: "https://herder.example/sessions/run-42",
      label: "Open source session",
    });
    expect(safeJobLink("/tasks/factory-1", bases)).toEqual({
      href: "/tasks/factory-1",
      label: "Open target",
    });
    expect(safeJobLink("javascript:alert(1)", bases)).toBeNull();
    expect(safeJobLink("//evil.example/x", bases)).toBeNull();
  });
});
