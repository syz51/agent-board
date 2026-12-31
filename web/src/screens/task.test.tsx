import { describe, expect, test } from "vite-plus/test";
import type { QueryClient } from "@tanstack/react-query";
import { fireEvent, screen, waitFor, within } from "@testing-library/react";
import { DevState } from "../../dev/state.ts";
import { renderRoute } from "../../test/render.tsx";
import { queries } from "../live/query.ts";

const now = Date.parse("2026-11-06T12:00:00Z");
const state = new DevState(() => now);
const none = new URLSearchParams();

function seed(id: string) {
  return (client: QueryClient) => {
    const detail = state.task(id);
    client.setQueryData(queries.boards().queryKey, state.boards());
    client.setQueryData(queries.openAsks().queryKey, []);
    client.setQueryData(queries.agents().queryKey, state.agents(none));
    client.setQueryData(queries.devices().queryKey, []);
    client.setQueryData(queries.task(id).queryKey, detail);
    client.setQueryData(
      queries.boardTasks(detail.task.board).queryKey,
      state.tasks(new URLSearchParams({ board: detail.task.board })),
    );
  };
}

describe("a task's page", () => {
  test("says near the top what blocks the task and how many subtasks it has", async () => {
    await renderRoute("/tasks/factory-12", { seed: seed("factory-12") });
    const blockers = await waitFor(() =>
      screen.getByRole("link", { name: /^Blocked by factory-9$/ }),
    );
    const subtasks = screen.getByRole("link", { name: "6 subtasks" });
    // Each points at its full list lower on the page.
    for (const link of [blockers, subtasks]) {
      const target = document.getElementById(link.getAttribute("href")!.slice(1));
      expect(target?.closest("section")).not.toBeNull();
    }
    expect(document.getElementById("task-blocked-by")?.textContent).toContain("factory-9");
  });

  test("has no such line when the task links no other tasks", async () => {
    await renderRoute("/tasks/factory-9", { seed: seed("factory-9") });
    await waitFor(() => screen.getByRole("heading", { level: 1 }));
    expect(screen.queryByRole("link", { name: /^Blocked by/ })).toBeNull();
    expect(screen.queryByRole("link", { name: /subtasks?$/ })).toBeNull();
  });

  test("counts the subtasks by status and lists each with its status", async () => {
    await renderRoute("/tasks/factory-12", { seed: seed("factory-12") });
    const section = await waitFor(() => screen.getByRole("region", { name: /^Subtasks/ }));
    const tally = within(section).getByRole("list", { name: "Subtasks by status" });
    expect(
      Array.from(tally.querySelectorAll("li"), (li) => li.textContent?.replace(/\s+/g, " ")),
    ).toEqual(["2 done", "1 review", "1 blocked", "1 ready", "1 waiting"]);
    const rows = Array.from(section.querySelectorAll("[data-child]"), (row) => [
      row.getAttribute("data-child"),
      row.querySelector("[role=img]")?.getAttribute("aria-label"),
    ]);
    expect(rows).toEqual([
      ["factory-3", "Done"],
      ["factory-8", "Done"],
      ["factory-13", "Review"],
      ["factory-17", "Blocked"],
      ["factory-19", "Open"],
      ["factory-21", "Ready"],
    ]);
    expect(
      within(section)
        .getByRole("link", { name: /Open as a list/ })
        .getAttribute("href"),
    ).toBe("/boards/factory?parent=factory-12");
  });

  test("shows each subtask's owner from the detail alone", async () => {
    // No board list: it never arrives, and the detail itself says who works on each child.
    const original = globalThis.fetch;
    globalThis.fetch = (() => new Promise(() => {})) as unknown as typeof fetch;
    await renderRoute("/tasks/factory-12", {
      seed: (client) => {
        client.setQueryData(queries.boards().queryKey, state.boards());
        client.setQueryData(queries.openAsks().queryKey, []);
        client.setQueryData(queries.agents().queryKey, state.agents(none));
        client.setQueryData(queries.task("factory-12").queryKey, state.task("factory-12"));
      },
    });
    const section = await waitFor(() => screen.getByRole("region", { name: /^Subtasks/ }));
    const row = (id: string) => section.querySelector(`[data-child="${id}"]`)?.textContent;
    expect(row("factory-13")).toContain("t3:a91c");
    expect(row("factory-21")).toContain("Unowned");
    globalThis.fetch = original;
  });

  test("a subtask links its parent above its title", async () => {
    await renderRoute("/tasks/factory-21", { seed: seed("factory-21") });
    const link = await waitFor(() =>
      screen.getByRole("link", { name: /factory-12 Inject board delta/ }),
    );
    expect(link.getAttribute("href")).toBe("/tasks/factory-12");
    expect(link.closest("header")).not.toBeNull();
  });

  test("a task without children has no subtasks section", async () => {
    await renderRoute("/tasks/factory-9", { seed: seed("factory-9") });
    await waitFor(() => screen.getByRole("heading", { level: 1 }));
    expect(screen.queryByRole("region", { name: /^Subtasks/ })).toBeNull();
    expect(screen.queryByText("Subtask of")).toBeNull();
  });

  test.each([
    // A feedback task: Summary follows the Feedback section, so it keeps the section gap.
    ["docs-3", "mt-7"],
    // No feedback: Summary opens the main column with no gap.
    ["factory-9", ""],
  ])("on %s the Summary section has the class %p", async (id, className) => {
    await renderRoute(`/tasks/${id}`, { seed: seed(id) });
    const summary = await waitFor(() => screen.getByRole("region", { name: "Summary" }));
    expect(summary.className).toBe(className);
    expect(screen.queryByRole("region", { name: /^Feedback/ }) !== null).toBe(id === "docs-3");
  });

  test("toggles expedited via PATCH on an open task", async () => {
    const calls: { url: string; method: string | undefined; body: string | undefined }[] = [];
    const original = globalThis.fetch;
    const baseDetail = state.task("factory-12");
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const body = typeof init?.body === "string" ? init.body : undefined;
      calls.push({ url, method: init?.method, body });
      if (url === "/v1/tasks/factory-12" && init?.method === "PATCH") {
        const parsed = JSON.parse(body ?? "{}") as { expedited?: boolean };
        return Response.json({
          ...baseDetail.task,
          expedited: parsed.expedited ?? false,
          version: baseDetail.task.version + 1,
        });
      }
      return Response.json({ code: "not_found", message: url, next: null }, { status: 404 });
    }) as typeof fetch;

    try {
      await renderRoute("/tasks/factory-12", { seed: seed("factory-12") });
      const button = await waitFor(() => screen.getByRole("button", { name: "Expedite" }));
      expect(button.getAttribute("aria-pressed")).toBe("false");
      fireEvent.click(button);

      await waitFor(() => {
        expect(calls.some((c) => c.method === "PATCH" && c.url === "/v1/tasks/factory-12")).toBe(
          true,
        );
      });
      const patch = calls.find((c) => c.method === "PATCH" && c.url === "/v1/tasks/factory-12");
      expect(JSON.parse(patch?.body ?? "{}")).toMatchObject({
        agent: "user",
        version: baseDetail.task.version,
        expedited: true,
      });
    } finally {
      globalThis.fetch = original;
    }
  });

  test("shows the Expedited badge and Clear expedite toggle when already expedited", async () => {
    const calls: { url: string; method: string | undefined; body: string | undefined }[] = [];
    const original = globalThis.fetch;
    const baseDetail = state.task("factory-12");
    const expDetail = {
      ...baseDetail,
      task: { ...baseDetail.task, expedited: true },
    };
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const body = typeof init?.body === "string" ? init.body : undefined;
      calls.push({ url, method: init?.method, body });
      if (url === "/v1/tasks/factory-12" && init?.method === "PATCH") {
        return Response.json({
          ...baseDetail.task,
          expedited: false,
          version: baseDetail.task.version + 1,
        });
      }
      return Response.json({ code: "not_found", message: url, next: null }, { status: 404 });
    }) as typeof fetch;

    try {
      await renderRoute("/tasks/factory-12", {
        seed: (client) => {
          seed("factory-12")(client);
          client.setQueryData(queries.task("factory-12").queryKey, expDetail);
        },
      });
      const clearButton = await waitFor(() =>
        screen.getByRole("button", { name: "Clear expedite" }),
      );
      expect(clearButton.getAttribute("aria-pressed")).toBe("true");
      expect(document.querySelectorAll("[data-badge=expedited]").length).toBeGreaterThan(0);

      fireEvent.click(clearButton);
      await waitFor(() => {
        expect(calls.some((c) => c.method === "PATCH" && c.url === "/v1/tasks/factory-12")).toBe(
          true,
        );
      });
      const patch = calls.find((c) => c.method === "PATCH" && c.url === "/v1/tasks/factory-12");
      expect(JSON.parse(patch?.body ?? "{}")).toMatchObject({
        agent: "user",
        version: expDetail.task.version,
        expedited: false,
      });
    } finally {
      globalThis.fetch = original;
    }
  });

  test("hides the expedite toggle on closed tasks", async () => {
    await renderRoute("/tasks/factory-9", { seed: seed("factory-9") });
    await waitFor(() => screen.getByRole("heading", { level: 1 }));
    expect(screen.queryByRole("button", { name: /expedite/i })).toBeNull();
  });

  test("accepts an open pending proposal for autopilot via PATCH { version, auto: true }", async () => {
    const localState = new DevState(() => now);
    const calls: { url: string; method: string | undefined; body: string | undefined }[] = [];
    const original = globalThis.fetch;
    const baseDetail = localState.task("web-view-4");
    expect(baseDetail.task.proposal).toBe(true);

    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const body = typeof init?.body === "string" ? init.body : undefined;
      calls.push({ url, method: init?.method, body });
      if (url === "/v1/tasks/web-view-4" && init?.method === "PATCH") {
        return Response.json(localState.updateTask("web-view-4", JSON.parse(body ?? "{}")));
      }
      if (url === "/v1/tasks/web-view-4" && (!init?.method || init.method === "GET")) {
        return Response.json(localState.task("web-view-4"));
      }
      return Response.json({ code: "not_found", message: url, next: null }, { status: 404 });
    }) as typeof fetch;

    try {
      await renderRoute("/tasks/web-view-4", {
        seed: (client) => {
          client.setQueryData(queries.boards().queryKey, localState.boards());
          client.setQueryData(queries.openAsks().queryKey, []);
          client.setQueryData(queries.agents().queryKey, localState.agents(none));
          client.setQueryData(queries.task("web-view-4").queryKey, baseDetail);
          client.setQueryData(
            queries.boardTasks("web-view").queryKey,
            localState.tasks(new URLSearchParams({ board: "web-view" })),
          );
        },
      });

      const acceptButton = await waitFor(() => screen.getByRole("button", { name: "Accept" }));
      expect(screen.getByRole("button", { name: "Accept (manual)" })).toBeTruthy();

      fireEvent.click(acceptButton);

      await waitFor(() => {
        expect(calls.some((c) => c.method === "PATCH" && c.url === "/v1/tasks/web-view-4")).toBe(
          true,
        );
      });
      const patch = calls.find((c) => c.method === "PATCH" && c.url === "/v1/tasks/web-view-4");
      expect(JSON.parse(patch?.body ?? "{}")).toEqual({
        agent: "user",
        version: baseDetail.task.version,
        auto: true,
      });

      await waitFor(() => {
        expect(screen.queryByRole("button", { name: "Accept" })).toBeNull();
        expect(screen.queryByRole("button", { name: "Accept (manual)" })).toBeNull();
      });
      expect(screen.getByText("May start without you")).toBeTruthy();
    } finally {
      globalThis.fetch = original;
    }
  });

  test("accepts an open pending proposal as manual via PATCH { version, proposal: false }", async () => {
    const localState = new DevState(() => now);
    const calls: { url: string; method: string | undefined; body: string | undefined }[] = [];
    const original = globalThis.fetch;
    const baseDetail = localState.task("web-view-4");
    expect(baseDetail.task.proposal).toBe(true);

    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const body = typeof init?.body === "string" ? init.body : undefined;
      calls.push({ url, method: init?.method, body });
      if (url === "/v1/tasks/web-view-4" && init?.method === "PATCH") {
        return Response.json(localState.updateTask("web-view-4", JSON.parse(body ?? "{}")));
      }
      if (url === "/v1/tasks/web-view-4" && (!init?.method || init.method === "GET")) {
        return Response.json(localState.task("web-view-4"));
      }
      return Response.json({ code: "not_found", message: url, next: null }, { status: 404 });
    }) as typeof fetch;

    try {
      await renderRoute("/tasks/web-view-4", {
        seed: (client) => {
          client.setQueryData(queries.boards().queryKey, localState.boards());
          client.setQueryData(queries.openAsks().queryKey, []);
          client.setQueryData(queries.agents().queryKey, localState.agents(none));
          client.setQueryData(queries.task("web-view-4").queryKey, baseDetail);
          client.setQueryData(
            queries.boardTasks("web-view").queryKey,
            localState.tasks(new URLSearchParams({ board: "web-view" })),
          );
        },
      });

      const manualButton = await waitFor(() =>
        screen.getByRole("button", { name: "Accept (manual)" }),
      );
      fireEvent.click(manualButton);

      await waitFor(() => {
        expect(calls.some((c) => c.method === "PATCH" && c.url === "/v1/tasks/web-view-4")).toBe(
          true,
        );
      });
      const patch = calls.find((c) => c.method === "PATCH" && c.url === "/v1/tasks/web-view-4");
      expect(JSON.parse(patch?.body ?? "{}")).toEqual({
        agent: "user",
        version: baseDetail.task.version,
        proposal: false,
      });

      await waitFor(() => {
        expect(screen.queryByRole("button", { name: "Accept" })).toBeNull();
        expect(screen.queryByRole("button", { name: "Accept (manual)" })).toBeNull();
      });
      expect(screen.getByText("Needs you to start")).toBeTruthy();
      expect(localState.task("web-view-4").task).toMatchObject({
        auto: false,
        proposal: false,
        is_proposal: false,
        ready: true,
      });
    } finally {
      globalThis.fetch = original;
    }
  });

  test.each([
    ["manual non-proposal", "web-view-2"],
    ["auto open", "factory-15"],
    ["closed", "factory-9"],
  ])("hides Accept buttons on %s tasks (%s)", async (_label, id) => {
    await renderRoute(`/tasks/${id}`, { seed: seed(id) });
    await waitFor(() => screen.getByRole("heading", { level: 1 }));
    expect(screen.queryByRole("button", { name: /^Accept/ })).toBeNull();
  });

  test("surfaces an open task in cockpit with device selector and displays clickable deep-link", async () => {
    const calls: { url: string; method: string | undefined; body: string | undefined }[] = [];
    const original = globalThis.fetch;
    const baseDetail = state.task("factory-12");
    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const body = typeof init?.body === "string" ? init.body : undefined;
      calls.push({ url, method: init?.method, body });
      if (url === "/v1/tasks/factory-12/surface" && init?.method === "POST") {
        return Response.json({
          task: {
            ...baseDetail.task,
            status: "doing",
            owner: "t3:thr-surface-1",
            version: baseDetail.task.version + 1,
          },
          device: "mac-air",
          host_kind: "t3",
          session_id: "thr-surface-1",
          agent_id: "t3:thr-surface-1",
          deep_link: "https://app.t3.codes/threads/env-1/thr-surface-1",
          project: "agent-board",
          worktree: "/tmp/wt-surface-1",
          branch: "task/factory-12-20261226-090000",
          transcript_path: "/tmp/transcripts/run-1.jsonl",
          ask_id: null,
          note_id: 99,
          previous_owner: "acp:run-1",
        });
      }
      if (url === "/v1/tasks/factory-12" && (!init?.method || init.method === "GET")) {
        return Response.json(baseDetail);
      }
      return Response.json({ code: "not_found", message: url, next: null }, { status: 404 });
    }) as typeof fetch;

    try {
      await renderRoute("/tasks/factory-12", {
        seed: (client) => {
          seed("factory-12")(client);
          client.setQueryData(queries.devices().queryKey, [
            {
              name: "mac-pro",
              role: "runner",
              status: "online",
              status_source: "heartbeat",
              drain: false,
              sleepable: false,
              os: "macos",
              arch: "aarch64",
              capacity: { weight_units: 8, mem_gib: 32, cpu_cores: 12 },
              free_units: 6,
              memory: null,
              capabilities: [],
              runners: ["t3", "acp"],
              repos: [],
              taints: [],
              preference: 10,
              protocol_features: ["v1-json", "device-rpc-v1"],
              heartbeat_at: "2026-11-06T12:00:00Z",
              telemetry_at: null,
            },
            {
              name: "mac-air",
              role: "runner",
              status: "online",
              status_source: "heartbeat",
              drain: false,
              sleepable: false,
              os: "macos",
              arch: "aarch64",
              capacity: { weight_units: 4, mem_gib: 16, cpu_cores: 8 },
              free_units: 4,
              memory: null,
              capabilities: [],
              runners: ["t3", "acp"],
              repos: [],
              taints: [],
              preference: 5,
              protocol_features: ["v1-json", "device-rpc-v1"],
              heartbeat_at: "2026-11-06T12:00:00Z",
              telemetry_at: null,
            },
          ]);
        },
      });
      const select = await waitFor(() =>
        screen.getByRole("combobox", { name: "Target device for cockpit" }),
      );
      fireEvent.change(select, { target: { value: "mac-air" } });
      fireEvent.click(screen.getByRole("button", { name: "Open in Cockpit" }));

      const link = await waitFor(() => screen.getByRole("link", { name: "Open cockpit thread" }));
      expect(link.getAttribute("href")).toBe("https://app.t3.codes/threads/env-1/thr-surface-1");
      expect(screen.getByText(/Opened in t3 on mac-air/)).toBeTruthy();

      const post = calls.find(
        (c) => c.method === "POST" && c.url === "/v1/tasks/factory-12/surface",
      );
      expect(JSON.parse(post?.body ?? "{}")).toEqual({ device: "mac-air" });
    } finally {
      globalThis.fetch = original;
    }
  });

  test("DevState.updateTask supports proposal boolean updates and rejects invalid transitions", () => {
    const localState = new DevState(() => now);

    // Clearing proposal on an open pending proposal keeps auto=false and makes it ready.
    const proposalTask = localState.task("web-view-4").task;
    expect(proposalTask.proposal).toBe(true);
    const manual = localState.updateTask("web-view-4", {
      version: proposalTask.version,
      proposal: false,
    });
    expect(manual).toMatchObject({ auto: false, proposal: false, is_proposal: false, ready: true });

    // Marking an open auto task as a proposal turns auto off and marks proposal=true.
    const openAuto = localState.task("factory-15").task;
    const marked = localState.updateTask("factory-15", {
      version: openAuto.version,
      proposal: true,
    });
    expect(marked).toMatchObject({ auto: false, proposal: true, is_proposal: true, ready: false });

    // Rejects setting proposal=true with auto=true or on a closed task.
    const otherOpen = localState.task("factory-16").task;
    expect(() =>
      localState.updateTask("factory-16", {
        version: otherOpen.version,
        proposal: true,
        auto: true,
      }),
    ).toThrow(/auto=true/);

    const closed = localState.task("factory-9").task;
    expect(() =>
      localState.updateTask("factory-9", {
        version: closed.version,
        proposal: true,
      }),
    ).toThrow(/open or blocked/);
  });

  test("renders hostile HTML-like tags in board breadcrumb title as inert raw-tag chips", async () => {
    const hostileTitle = "Factory </board> <script>alert(1)</script>";
    const { container } = await renderRoute("/tasks/factory-12", {
      seed(client) {
        seed("factory-12")(client);
        client.setQueryData(
          queries.boards().queryKey,
          state
            .boards()
            .map((board) => (board.slug === "factory" ? { ...board, title: hostileTitle } : board)),
        );
      },
    });

    const breadcrumb = await waitFor(() => screen.getByRole("navigation", { name: "Breadcrumb" }));
    expect(container.querySelector("script")).toBeNull();
    const boardLink = within(breadcrumb).getByRole("link", { name: /Factory/ });
    const rawTags = [...boardLink.querySelectorAll("code.raw-tag")].map((node) => node.textContent);
    expect(rawTags).toEqual(["</board>", "<script>", "</script>"]);
  });

  test("omits Repo row on a single-repo board when task.repo is null", async () => {
    await renderRoute("/tasks/factory-12", { seed: seed("factory-12") });
    const aside = await waitFor(() => screen.getByRole("complementary", { name: "Properties" }));
    expect(within(aside).queryByText("Repo")).toBeNull();
    expect(within(aside).queryByRole("combobox", { name: /Target repo/ })).toBeNull();
  });

  test("shows read-only Repo on a single-repo board when task.repo is explicitly set", async () => {
    const baseDetail = state.task("factory-12");
    await renderRoute("/tasks/factory-12", {
      seed: (client) => {
        seed("factory-12")(client);
        client.setQueryData(queries.task("factory-12").queryKey, {
          ...baseDetail,
          task: { ...baseDetail.task, repo: "github.com/example/override" },
        });
      },
    });
    const asideWithRepo = await waitFor(() =>
      screen.getByRole("complementary", { name: "Properties" }),
    );
    const repoField = asideWithRepo.querySelector("[data-field=repo]");
    expect(repoField?.textContent).toBe("example/override");
    expect(repoField?.getAttribute("title")).toBe("github.com/example/override");
    expect(within(asideWithRepo).queryByRole("combobox", { name: /Target repo/ })).toBeNull();
  });

  test("displays and updates/clears task.repo via selector on non-closed tasks of multi-repo boards", async () => {
    const localState = new DevState(() => now);
    const calls: { url: string; method: string | undefined; body: string | undefined }[] = [];
    const original = globalThis.fetch;
    const multiRepos = ["github.com/example/factory", "github.com/example/factory-web"];
    const multiBoards = localState
      .boards()
      .map((board) => (board.slug === "factory" ? { ...board, repos: multiRepos } : board));
    const initialDetail = localState.task("factory-12");

    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const body = typeof init?.body === "string" ? init.body : undefined;
      calls.push({ url, method: init?.method, body });
      if (url === "/v1/tasks/factory-12" && init?.method === "PATCH") {
        return Response.json(localState.updateTask("factory-12", JSON.parse(body ?? "{}")));
      }
      if (url === "/v1/tasks/factory-12" && (!init?.method || init.method === "GET")) {
        return Response.json(localState.task("factory-12"));
      }
      if (url === "/v1/boards") {
        return Response.json(multiBoards);
      }
      return Response.json({ code: "not_found", message: url, next: null }, { status: 404 });
    }) as typeof fetch;

    try {
      await renderRoute("/tasks/factory-12", {
        seed: (client) => {
          client.setQueryData(queries.boards().queryKey, multiBoards);
          client.setQueryData(queries.openAsks().queryKey, []);
          client.setQueryData(queries.agents().queryKey, localState.agents(none));
          client.setQueryData(queries.devices().queryKey, []);
          client.setQueryData(queries.task("factory-12").queryKey, initialDetail);
          client.setQueryData(
            queries.boardTasks("factory").queryKey,
            localState.tasks(new URLSearchParams({ board: "factory" })),
          );
        },
      });

      const select = (await waitFor(() =>
        screen.getByRole("combobox", { name: "Target repo for factory-12" }),
      )) as HTMLSelectElement;
      expect(select.value).toBe("");
      expect(Array.from(select.options, (option) => [option.value, option.textContent])).toEqual([
        ["", "Auto (inferred)"],
        ["github.com/example/factory", "example/factory"],
        ["github.com/example/factory-web", "example/factory-web"],
      ]);

      // Set task.repo to one of the board's repos.
      fireEvent.change(select, { target: { value: "github.com/example/factory-web" } });
      await waitFor(() => {
        expect(select.value).toBe("github.com/example/factory-web");
      });
      const setPatch = calls.find((c) => c.method === "PATCH" && c.url === "/v1/tasks/factory-12");
      expect(JSON.parse(setPatch?.body ?? "{}")).toEqual({
        agent: "user",
        version: initialDetail.task.version,
        repo: "github.com/example/factory-web",
      });

      // Clear task.repo back to Auto (inferred) -> sends repo: null.
      fireEvent.change(select, { target: { value: "" } });
      await waitFor(() => {
        expect(select.value).toBe("");
      });
      const patches = calls.filter((c) => c.method === "PATCH" && c.url === "/v1/tasks/factory-12");
      expect(JSON.parse(patches[1]?.body ?? "{}")).toEqual({
        agent: "user",
        version: initialDetail.task.version + 1,
        repo: null,
      });
    } finally {
      globalThis.fetch = original;
    }
  });

  test("preserves an unlisted task.repo option in the multi-repo selector", async () => {
    const multiRepos = ["github.com/example/factory", "github.com/example/factory-web"];
    const multiBoards = state
      .boards()
      .map((board) => (board.slug === "factory" ? { ...board, repos: multiRepos } : board));
    const openDetail = state.task("factory-12");

    await renderRoute("/tasks/factory-12", {
      seed: (client) => {
        seed("factory-12")(client);
        client.setQueryData(queries.boards().queryKey, multiBoards);
        client.setQueryData(queries.task("factory-12").queryKey, {
          ...openDetail,
          task: { ...openDetail.task, repo: "gitlab.com/custom/service" },
        });
      },
    });
    const select = (await waitFor(() =>
      screen.getByRole("combobox", { name: "Target repo for factory-12" }),
    )) as HTMLSelectElement;
    expect(select.value).toBe("gitlab.com/custom/service");
  });

  test("renders Repo read-only without selector on closed tasks of multi-repo boards", async () => {
    const multiRepos = ["github.com/example/factory", "github.com/example/factory-web"];
    const multiBoards = state
      .boards()
      .map((board) => (board.slug === "factory" ? { ...board, repos: multiRepos } : board));
    const doneDetail = state.task("factory-9");

    await renderRoute("/tasks/factory-9", {
      seed: (client) => {
        seed("factory-9")(client);
        client.setQueryData(queries.boards().queryKey, multiBoards);
        client.setQueryData(queries.task("factory-9").queryKey, {
          ...doneDetail,
          task: { ...doneDetail.task, repo: "github.com/example/factory-web" },
        });
      },
    });
    const aside = await waitFor(() => screen.getByRole("complementary", { name: "Properties" }));
    expect(within(aside).queryByRole("combobox", { name: /Target repo/ })).toBeNull();
    expect(aside.querySelector("[data-field=repo]")?.textContent).toBe("example/factory-web");
    expect(aside.querySelector("[data-field=repo]")?.getAttribute("title")).toBe(
      "github.com/example/factory-web",
    );
  });

  test("shows Auto (inferred) read-only on closed tasks of multi-repo boards when task.repo is null", async () => {
    const multiRepos = ["github.com/example/factory", "github.com/example/factory-web"];
    const multiBoards = state
      .boards()
      .map((board) => (board.slug === "factory" ? { ...board, repos: multiRepos } : board));

    await renderRoute("/tasks/factory-9", {
      seed: (client) => {
        seed("factory-9")(client);
        client.setQueryData(queries.boards().queryKey, multiBoards);
      },
    });
    const aside = await waitFor(() => screen.getByRole("complementary", { name: "Properties" }));
    expect(within(aside).queryByRole("combobox", { name: /Target repo/ })).toBeNull();
    expect(aside.querySelector("[data-field=repo]")?.textContent).toBe("Auto (inferred)");
  });

  test("omits Requires row when task.requires is empty", async () => {
    await renderRoute("/tasks/factory-12", { seed: seed("factory-12") });
    const aside = await waitFor(() => screen.getByRole("complementary", { name: "Properties" }));
    expect(within(aside).queryByText("Requires")).toBeNull();
    expect(aside.querySelector("[data-field=requires]")).toBeNull();
    expect(aside.querySelectorAll("[data-badge=requires]").length).toBe(0);
  });

  test("renders Requires capability badges in Properties when task.requires is non-empty", async () => {
    const baseDetail = state.task("factory-12");
    const capabilities = ["os:macos", "device:mac-pro", "custody:prod"];
    await renderRoute("/tasks/factory-12", {
      seed: (client) => {
        seed("factory-12")(client);
        client.setQueryData(queries.task("factory-12").queryKey, {
          ...baseDetail,
          task: { ...baseDetail.task, requires: capabilities },
        });
      },
    });

    const aside = await waitFor(() => screen.getByRole("complementary", { name: "Properties" }));
    expect(within(aside).getByText("Requires")).toBeTruthy();
    const field = aside.querySelector("[data-field=requires]");
    expect(field).not.toBeNull();
    const badges = Array.from(aside.querySelectorAll("[data-badge=requires]"));
    expect(badges.map((badge) => badge.textContent)).toEqual(capabilities);
    expect(badges.map((badge) => badge.getAttribute("title"))).toEqual(
      capabilities.map((cap) => `Runner capability required: ${cap}`),
    );
  });

  test("omits Waits for device row and Clear device wait button when wait_for_device is null", async () => {
    await renderRoute("/tasks/factory-12", { seed: seed("factory-12") });
    const aside = await waitFor(() => screen.getByRole("complementary", { name: "Properties" }));
    expect(within(aside).queryByText("Waits for device")).toBeNull();
    expect(aside.querySelector("[data-field=wait_for_device]")).toBeNull();
    expect(within(aside).queryByRole("button", { name: "Clear device wait" })).toBeNull();
  });

  test("displays Waits for device and clears it via PATCH { wait_for_device: null } on non-closed tasks", async () => {
    const localState = new DevState(() => now);
    const calls: { url: string; method: string | undefined; body: string | undefined }[] = [];
    const original = globalThis.fetch;
    localState.updateTask("factory-15", {
      version: localState.task("factory-15").task.version,
      wait_for_device: "laptop-pro",
    });
    const waitingDetail = localState.task("factory-15");
    expect(waitingDetail.task.wait_for_device).toBe("laptop-pro");
    expect(waitingDetail.task.ready).toBe(false);

    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const body = typeof init?.body === "string" ? init.body : undefined;
      calls.push({ url, method: init?.method, body });
      if (url === "/v1/tasks/factory-15" && init?.method === "PATCH") {
        return Response.json(localState.updateTask("factory-15", JSON.parse(body ?? "{}")));
      }
      if (url === "/v1/tasks/factory-15" && (!init?.method || init.method === "GET")) {
        return Response.json(localState.task("factory-15"));
      }
      return Response.json({ code: "not_found", message: url, next: null }, { status: 404 });
    }) as typeof fetch;

    try {
      await renderRoute("/tasks/factory-15", {
        seed: (client) => {
          client.setQueryData(queries.boards().queryKey, localState.boards());
          client.setQueryData(queries.openAsks().queryKey, []);
          client.setQueryData(queries.agents().queryKey, localState.agents(none));
          client.setQueryData(queries.devices().queryKey, []);
          client.setQueryData(queries.task("factory-15").queryKey, waitingDetail);
          client.setQueryData(
            queries.boardTasks("factory").queryKey,
            localState.tasks(new URLSearchParams({ board: "factory" })),
          );
        },
      });

      const aside = await waitFor(() => screen.getByRole("complementary", { name: "Properties" }));
      expect(within(aside).getByText("Waits for device")).toBeTruthy();
      expect(aside.querySelector("[data-field=wait_for_device]")?.textContent).toBe("laptop-pro");

      const clearButton = within(aside).getByRole("button", { name: "Clear device wait" });
      fireEvent.click(clearButton);

      await waitFor(() => {
        expect(calls.some((c) => c.method === "PATCH" && c.url === "/v1/tasks/factory-15")).toBe(
          true,
        );
      });
      const patch = calls.find((c) => c.method === "PATCH" && c.url === "/v1/tasks/factory-15");
      expect(JSON.parse(patch?.body ?? "{}")).toEqual({
        agent: "user",
        version: waitingDetail.task.version,
        wait_for_device: null,
      });

      await waitFor(() => {
        expect(aside.querySelector("[data-field=wait_for_device]")).toBeNull();
        expect(within(aside).queryByRole("button", { name: "Clear device wait" })).toBeNull();
      });
      expect(localState.task("factory-15").task.wait_for_device).toBeNull();
      expect(localState.task("factory-15").task.ready).toBe(true);
    } finally {
      globalThis.fetch = original;
    }
  });

  test("exposes Clear device wait on review tasks waiting for a device", async () => {
    const baseDetail = state.task("factory-13");
    expect(baseDetail.task.status).toBe("review");

    await renderRoute("/tasks/factory-13", {
      seed: (client) => {
        seed("factory-13")(client);
        client.setQueryData(queries.task("factory-13").queryKey, {
          ...baseDetail,
          task: { ...baseDetail.task, wait_for_device: "mac-air" },
        });
      },
    });

    const aside = await waitFor(() => screen.getByRole("complementary", { name: "Properties" }));
    expect(aside.querySelector("[data-field=wait_for_device]")?.textContent).toBe("mac-air");
    expect(within(aside).getByRole("button", { name: "Clear device wait" })).toBeTruthy();
  });

  test("hides Clear device wait on closed tasks and escapes hostile device names", async () => {
    const doneDetail = state.task("factory-9");
    expect(doneDetail.task.status).toBe("done");

    const { container } = await renderRoute("/tasks/factory-9", {
      seed: (client) => {
        seed("factory-9")(client);
        client.setQueryData(queries.task("factory-9").queryKey, {
          ...doneDetail,
          task: { ...doneDetail.task, wait_for_device: "box<script>alert(1)</script>" },
        });
      },
    });

    const aside = await waitFor(() => screen.getByRole("complementary", { name: "Properties" }));
    expect(container.querySelector("script")).toBeNull();
    const field = aside.querySelector("[data-field=wait_for_device]");
    expect(
      [...(field?.querySelectorAll("code.raw-tag") ?? [])].map((node) => node.textContent),
    ).toEqual(["<script>", "</script>"]);
    expect(within(aside).queryByRole("button", { name: "Clear device wait" })).toBeNull();
  });

  test("omits asks sections when detail.asks is empty", async () => {
    const detail = state.task("factory-12");
    expect(detail.asks).toEqual([]);
    await renderRoute("/tasks/factory-12", { seed: seed("factory-12") });
    await waitFor(() => screen.getByRole("heading", { level: 1 }));
    expect(screen.queryByRole("region", { name: /^Waiting on you/ })).toBeNull();
    expect(screen.queryByRole("region", { name: /^(Past )?Asks/ })).toBeNull();
  });

  test("surfaces open asks above Description with /asks/$id links, attached change/task_change, and safe escaping", async () => {
    const baseDetail = state.task("factory-17");
    const openAsk = baseDetail.asks[0]!;
    const dropAsk = {
      ...openAsk,
      id: 71,
      created_at: "2026-11-06T11:55:00Z",
      question: "Drop duplicate </board> <script>alert(1)</script> task?",
      options: ["Apply: drop <script>x</script> factory-17", "Keep open"],
      change: null,
      task_change: {
        drop: true,
        reason: "Superseded by </board> <script>alert(2)</script> factory-9",
      },
    };
    const boardChangeAsk = {
      ...openAsk,
      id: 70,
      created_at: "2026-11-06T11:50:00Z",
      question: "Temporarily raise parallelism?",
      options: ["Apply: parallel_tasks=4", "Keep current settings"],
      change: {
        parallel_tasks: 4,
        usage_stop_at: null,
        temporary: true,
        reserve_exempt: null,
        until: "2026-11-07T14:00:00Z",
      },
      task_change: null,
    };

    const { container } = await renderRoute("/tasks/factory-17", {
      seed: (client) => {
        seed("factory-17")(client);
        client.setQueryData(queries.task("factory-17").queryKey, {
          ...baseDetail,
          asks: [boardChangeAsk, dropAsk],
        });
      },
    });

    const openRegion = await waitFor(() => screen.getByRole("region", { name: /^Waiting on you/ }));
    const description = screen.getByRole("region", { name: "Description" });
    expect(
      openRegion.compareDocumentPosition(description) & Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();
    expect(description.className).toBe("mt-7");
    expect(screen.queryByRole("region", { name: /^(Past )?Asks/ })).toBeNull();

    // Newest open ask renders first, each linking to /asks/$id.
    const askLinks = within(openRegion).getAllByRole("link", { name: /^Ask #\d+$/ });
    expect(askLinks.map((link) => link.getAttribute("href"))).toEqual(["/asks/71", "/asks/70"]);

    // Attached task_change and board change summaries render without executing injected tags.
    expect(container.querySelector("script")).toBeNull();
    const summaries = within(openRegion).getAllByRole("region", {
      name: "Attached server action",
    });
    expect(summaries).toHaveLength(2);
    expect(summaries[0]!.textContent).toContain("Drop task factory-17");
    expect(
      [...summaries[0]!.querySelectorAll("code.raw-tag")].map((node) => node.textContent),
    ).toEqual(["</board>", "<script>", "</script>"]);
    expect(summaries[1]!.textContent).toContain("parallel_tasks=4, temporary=true");

    // Hostile tags in ask options also render as inert raw-tag chips.
    const optionRawTags = [...openRegion.querySelectorAll("fieldset code.raw-tag")].map(
      (node) => node.textContent,
    );
    expect(optionRawTags).toEqual(["<script>", "</script>"]);
  });

  test("answers an open ask inline on /tasks/$id and moves it into Asks after refresh", async () => {
    const localState = new DevState(() => now);
    const calls: { url: string; method: string | undefined; body: string | undefined }[] = [];
    const original = globalThis.fetch;
    const baseDetail = localState.task("factory-17");
    const ask = baseDetail.asks[0]!;
    expect(ask.status).toBe("open");

    globalThis.fetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const body = typeof init?.body === "string" ? init.body : undefined;
      calls.push({ url, method: init?.method, body });
      if (url === `/v1/asks/${ask.id}/answer` && init?.method === "POST") {
        return Response.json(localState.answerAsk(ask.id, JSON.parse(body ?? "{}")));
      }
      if (url === "/v1/tasks/factory-17" && (!init?.method || init.method === "GET")) {
        return Response.json(localState.task("factory-17"));
      }
      return Response.json({ code: "not_found", message: url, next: null }, { status: 404 });
    }) as typeof fetch;

    try {
      await renderRoute("/tasks/factory-17", {
        seed: (client) => {
          client.setQueryData(queries.boards().queryKey, structuredClone(localState.boards()));
          client.setQueryData(
            queries.openAsks().queryKey,
            structuredClone(localState.asks(new URLSearchParams({ status: "open" }))),
          );
          client.setQueryData(queries.agents().queryKey, structuredClone(localState.agents(none)));
          client.setQueryData(queries.devices().queryKey, []);
          client.setQueryData(queries.task("factory-17").queryKey, structuredClone(baseDetail));
          client.setQueryData(
            queries.boardTasks("factory").queryKey,
            structuredClone(localState.tasks(new URLSearchParams({ board: "factory" }))),
          );
        },
      });

      const openRegion = await waitFor(() =>
        screen.getByRole("region", { name: /^Waiting on you/ }),
      );
      const chosen = ask.options[0]!;
      fireEvent.click(within(openRegion).getByRole("radio", { name: new RegExp(chosen) }));
      fireEvent.click(within(openRegion).getByRole("button", { name: "Send answer" }));

      await waitFor(() => {
        expect(
          calls.some((c) => c.method === "POST" && c.url === `/v1/asks/${ask.id}/answer`),
        ).toBe(true);
      });
      const post = calls.find((c) => c.method === "POST" && c.url === `/v1/asks/${ask.id}/answer`);
      expect(JSON.parse(post?.body ?? "{}")).toEqual({ answer: chosen });

      await waitFor(() => {
        expect(screen.queryByRole("region", { name: /^Waiting on you/ })).toBeNull();
      });
      const resolvedRegion = screen.getByRole("region", { name: /^Asks/ });
      expect(within(resolvedRegion).getByText(/Answered via the web view/)).toBeTruthy();
      expect(within(resolvedRegion).getByText(chosen)).toBeTruthy();
    } finally {
      globalThis.fetch = original;
    }
  });

  test("places answered asks in Asks below Notes without pushing Description down", async () => {
    // factory-8 is a done task with only an answered ask (#5).
    await renderRoute("/tasks/factory-8", { seed: seed("factory-8") });
    const asksRegion = await waitFor(() => screen.getByRole("region", { name: /^Asks/ }));
    expect(screen.queryByRole("region", { name: /^Waiting on you/ })).toBeNull();
    expect(screen.getByRole("region", { name: "Description" }).className).toBe("");
    const notesRegion = screen.getByRole("region", { name: /^Notes/ });
    expect(
      notesRegion.compareDocumentPosition(asksRegion) & Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();
    expect(within(asksRegion).getByRole("link", { name: "Ask #5" }).getAttribute("href")).toBe(
      "/asks/5",
    );
    expect(within(asksRegion).getByText(/Answered via Telegram/)).toBeTruthy();
  });

  test("splits open asks into Waiting on you and resolved asks into Past asks when both exist", async () => {
    const baseDetail = state.task("factory-17");
    const openAsk = baseDetail.asks[0]!;
    const withdrawnAsk = {
      ...openAsk,
      id: 4,
      status: "withdrawn" as const,
      created_at: "2026-11-05T10:00:00Z",
    };
    await renderRoute("/tasks/factory-17", {
      seed: (client) => {
        seed("factory-17")(client);
        client.setQueryData(queries.task("factory-17").queryKey, {
          ...baseDetail,
          asks: [withdrawnAsk, openAsk],
        });
      },
    });
    const openRegion = await waitFor(() => screen.getByRole("region", { name: /^Waiting on you/ }));
    const pastRegion = screen.getByRole("region", { name: /^Past asks/ });
    expect(within(openRegion).getByRole("link", { name: `Ask #${openAsk.id}` })).toBeTruthy();
    expect(within(openRegion).queryByRole("link", { name: "Ask #4" })).toBeNull();
    expect(within(pastRegion).getByRole("link", { name: "Ask #4" })).toBeTruthy();
    expect(within(pastRegion).getByText("The agent withdrew this ask.")).toBeTruthy();
  });

  test("lists cross-board blockers and blocks with their titles and statuses", async () => {
    const localState = new DevState(() => now);
    const original = globalThis.fetch;
    const requested: string[] = [];
    const baseDetail = localState.task("factory-12");
    const doneBlocker = localState.task("docs-2");
    const openBlocker = localState.task("web-view-2");
    const crossBlocked = localState.task("web-view-4");

    globalThis.fetch = (async (input: string | URL | Request) => {
      const rawUrl =
        typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const url = new URL(rawUrl, "http://localhost");
      requested.push(url.pathname);
      if (url.pathname.startsWith("/v1/tasks/")) {
        const taskId = decodeURIComponent(url.pathname.slice("/v1/tasks/".length));
        return Response.json(localState.task(taskId));
      }
      return Response.json(
        { code: "not_found", message: url.pathname, next: null },
        { status: 404 },
      );
    }) as typeof fetch;

    try {
      await renderRoute("/tasks/factory-12", {
        seed: (client) => {
          client.setQueryData(queries.boards().queryKey, localState.boards());
          client.setQueryData(queries.openAsks().queryKey, []);
          client.setQueryData(queries.agents().queryKey, localState.agents(none));
          client.setQueryData(queries.devices().queryKey, []);
          client.setQueryData(
            queries.boardTasks("factory").queryKey,
            localState.tasks(new URLSearchParams({ board: "factory" })),
          );
          client.setQueryData(queries.task("factory-12").queryKey, {
            ...baseDetail,
            task: { ...baseDetail.task, blockers: ["docs-2", "web-view-2"] },
            blocks: ["web-view-4"],
          });
        },
      });

      const blockedBy = await waitFor(() => {
        const section = document.getElementById("task-blocked-by");
        expect(section).not.toBeNull();
        expect(section?.textContent).toContain(doneBlocker.task.title);
        expect(section?.textContent).toContain(openBlocker.task.title);
        return section!;
      });

      const doneLink = within(blockedBy).getByRole("link", {
        name: new RegExp(`docs-2.*${doneBlocker.task.title}`),
      });
      expect(doneLink.getAttribute("href")).toBe("/tasks/docs-2");
      expect(doneLink.querySelector("[role=img]")?.getAttribute("aria-label")).toBe("Done");

      const openLink = within(blockedBy).getByRole("link", {
        name: new RegExp(`web-view-2.*${openBlocker.task.title}`),
      });
      expect(openLink.getAttribute("href")).toBe("/tasks/web-view-2");
      expect(openLink.querySelector("[role=img]")?.getAttribute("aria-label")).toBe("Ready");

      const blocksSection = document.getElementById("task-blocks")!;
      await waitFor(() => {
        expect(blocksSection.textContent).toContain(crossBlocked.task.title);
      });
      const blockedLink = within(blocksSection).getByRole("link", {
        name: /web-view-4/,
      });
      expect(blockedLink.getAttribute("href")).toBe("/tasks/web-view-4");
      expect(blockedLink.querySelector("[role=img]")?.getAttribute("aria-label")).toBe("Open");

      expect(requested).toContain("/v1/tasks/docs-2");
      expect(requested).toContain("/v1/tasks/web-view-2");
      expect(requested).toContain("/v1/tasks/web-view-4");
    } finally {
      globalThis.fetch = original;
    }
  });

  test("shows a cross-board feedback resolution task with its status badge", async () => {
    const localState = new DevState(() => now);
    const original = globalThis.fetch;
    const baseDetail = localState.task("docs-3");

    globalThis.fetch = (async (input: string | URL | Request) => {
      const rawUrl =
        typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const url = new URL(rawUrl, "http://localhost");
      if (url.pathname === "/v1/tasks/factory-12") {
        return Response.json(localState.task("factory-12"));
      }
      return Response.json(
        { code: "not_found", message: url.pathname, next: null },
        { status: 404 },
      );
    }) as typeof fetch;

    try {
      await renderRoute("/tasks/docs-3", {
        seed: (client) => {
          client.setQueryData(queries.boards().queryKey, localState.boards());
          client.setQueryData(queries.openAsks().queryKey, []);
          client.setQueryData(queries.agents().queryKey, localState.agents(none));
          client.setQueryData(queries.devices().queryKey, []);
          client.setQueryData(
            queries.boardTasks("docs").queryKey,
            localState.tasks(new URLSearchParams({ board: "docs" })),
          );
          client.setQueryData(queries.task("docs-3").queryKey, {
            ...baseDetail,
            task: {
              ...baseDetail.task,
              feedback: {
                ...baseDetail.task.feedback!,
                resolution: {
                  ...baseDetail.task.feedback!.resolution!,
                  task: "factory-12",
                },
              },
            },
          });
        },
      });

      const feedbackSection = await waitFor(() => screen.getByRole("region", { name: "Feedback" }));
      await waitFor(() => {
        expect(within(feedbackSection).getByText("Doing")).toBeTruthy();
      });
      expect(
        within(feedbackSection).getByRole("link", { name: "factory-12" }).getAttribute("href"),
      ).toBe("/tasks/factory-12");
    } finally {
      globalThis.fetch = original;
    }
  });

  test("falls back to the bare cross-board blocker id when fetching it fails", async () => {
    const localState = new DevState(() => now);
    const original = globalThis.fetch;
    const baseDetail = localState.task("factory-12");

    globalThis.fetch = (async () =>
      Response.json(
        { code: "not_found", message: "missing", next: null },
        { status: 404 },
      )) as unknown as typeof fetch;

    try {
      await renderRoute("/tasks/factory-12", {
        seed: (client) => {
          seed("factory-12")(client);
          client.setQueryData(queries.task("factory-12").queryKey, {
            ...baseDetail,
            task: { ...baseDetail.task, blockers: ["other-99"] },
          });
        },
      });

      const blockedBy = await waitFor(() => {
        const section = document.getElementById("task-blocked-by");
        expect(section).not.toBeNull();
        return section!;
      });
      const link = within(blockedBy).getByRole("link", { name: "other-99" });
      expect(link.getAttribute("href")).toBe("/tasks/other-99");
      expect(link.querySelector("[role=img]")).toBeNull();
    } finally {
      globalThis.fetch = original;
    }
  });
});
