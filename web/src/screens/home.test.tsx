import { afterEach, describe, expect, test } from "vite-plus/test";
import type { QueryClient } from "@tanstack/react-query";
import { fireEvent, screen, waitFor, within } from "@testing-library/react";
import { DevState } from "../../dev/state.ts";
import { renderInApp } from "../../test/render.tsx";
import type { Board } from "../api/schema.ts";
import { queries } from "../live/query.ts";
import { HOME_ROWS, HomeScreen, inProgress } from "./boards.tsx";

const now = Date.parse("2026-11-06T12:00:00Z");
const originalFetch = globalThis.fetch;
const state = new DevState(() => now);
const none = new URLSearchParams();
const active = () => [
  ...state.tasks(new URLSearchParams({ status: "doing" })),
  ...state.tasks(new URLSearchParams({ status: "review" })),
];

afterEach(() => {
  globalThis.fetch = originalFetch;
  localStorage.clear();
});

function seed(client: QueryClient) {
  client.setQueryData(queries.boards().queryKey, state.boards());
  client.setQueryData(
    queries.openAsks().queryKey,
    state.asks(new URLSearchParams({ status: "open" })),
  );
  client.setQueryData(queries.activeTasks().queryKey, active());
  client.setQueryData(queries.agents().queryKey, state.agents(none));
}

describe("inProgress", () => {
  test("lists doing then review tasks, newest update first, without closed boards", () => {
    const tasks = active();
    const listed = inProgress(tasks, new Set());
    expect(listed.length).toBe(tasks.length);
    const firstReview = listed.findIndex((task) => task.status === "review");
    expect(listed.slice(0, firstReview).every((task) => task.status === "doing")).toBe(true);
    expect(listed.slice(firstReview).every((task) => task.status === "review")).toBe(true);
    const board = tasks[0]?.board ?? "";
    expect(inProgress(tasks, new Set([board])).some((task) => task.board === board)).toBe(false);
  });
});

describe("home", () => {
  test("shows waiting asks, boards and tasks in progress, in that order", async () => {
    await renderInApp(<HomeScreen />, { seed });
    const titles = screen
      .getAllByRole("heading", { level: 2 })
      .map((heading) => heading.textContent?.replace(/\d.*$/, ""));
    expect(titles).toEqual(["Waiting on you", "Boards", "In progress"]);
  });

  test("shows how much of ready is auto, and ready alone from an older server", async () => {
    const [board, other] = state.boards();
    // A server that predates ready_auto leaves it out, which decodes to null.
    const boards = [
      { ...board!, counts: { ...board!.counts, ready: 3, ready_auto: 2 } },
      { ...other!, counts: { ...other!.counts, ready: 4, ready_auto: null } },
    ];
    await renderInApp(<HomeScreen />, {
      seed: (client) => {
        seed(client);
        client.setQueryData(queries.boards().queryKey, boards);
      },
    });
    const tallies = screen.getAllByRole("list", { name: "Tasks by status" });
    const ready = (list: HTMLElement) =>
      within(list).getByText("ready").closest("li")?.textContent?.replace(/\s+/g, " ").trim();
    expect(ready(tallies[0]!)).toBe("3 ready (auto 2)");
    expect(ready(tallies[1]!)).toBe("4 ready");
  });

  test("lists every task in progress, so its counts match its rows", async () => {
    await renderInApp(<HomeScreen />, { seed });
    const progress = screen.getByRole("region", { name: /In progress/ });
    const listed = inProgress(active(), new Set());
    for (const task of listed) {
      expect(within(progress).getByText(task.title)).toBeTruthy();
    }
    const heading = screen.getByRole("heading", { level: 2, name: /In progress/ });
    expect(heading.textContent).toBe(`In progress${listed.length}`);
    expect(within(progress).queryByRole("button", { name: /^Show/ })).toBeNull();
  });

  test("marks each waiting ask's row with its kind's colour and lists at most four", async () => {
    await renderInApp(<HomeScreen />, { seed });
    const asks = screen.getByRole("region", { name: /Waiting on you/ });
    const rows = within(asks)
      .getAllByRole("link")
      .filter((link) => link.closest("li"));
    const open = state.asks(new URLSearchParams({ status: "open" }));
    expect(rows.length).toBe(Math.min(open.length, HOME_ROWS));
    for (const row of rows) {
      const ask = open.find((item) => row.getAttribute("href") === `/asks/${item.id}`)!;
      expect(row.className).toContain(
        ask.kind === "action" ? "before:bg-amber" : "before:bg-status-review",
      );
    }
  });

  test("splits tasks in progress into Doing and Review, each under its own heading", async () => {
    await renderInApp(<HomeScreen />, { seed });
    const progress = screen.getByRole("region", { name: /In progress/ });
    const groups = within(progress)
      .getAllByRole("heading", { level: 3 })
      .map((heading) => heading.textContent);
    const tasks = active();
    const doing = tasks.filter((task) => task.status === "doing");
    const review = tasks.filter((task) => task.status === "review");
    expect(doing.length).toBeGreaterThan(0);
    expect(review.length).toBeGreaterThan(0);
    expect(groups).toEqual([`Doing${doing.length}`, `Review${review.length}`]);
    const reviewGroup = within(progress).getByRole("region", { name: /^Review/ });
    for (const task of review) {
      expect(within(reviewGroup).getByText(task.title)).toBeTruthy();
    }
    for (const task of doing) {
      expect(within(reviewGroup).queryByText(task.title)).toBeNull();
    }
  });

  test("renders hostile HTML-like tags in board title and goal as inert raw-tag chips", async () => {
    const [board] = state.boards();
    const hostileBoard = {
      ...board!,
      title: "Ops <script>alert(1)</script>",
      goal: 'Keep </board> <img src=x onerror="alert(2)"> safe',
    };
    const { container } = await renderInApp(<HomeScreen />, {
      seed: (client) => {
        seed(client);
        client.setQueryData(queries.boards().queryKey, [hostileBoard]);
      },
    });

    expect(container.querySelector("script, img")).toBeNull();
    const rawTagsIn = (el: Element | null) =>
      [...(el?.querySelectorAll("code.raw-tag") ?? [])].map((node) => node.textContent);

    const boardsSection = screen.getByRole("region", { name: /Boards/ });
    const titleHeading = within(boardsSection).getByRole("heading", { level: 3 });
    const titleLink = within(titleHeading).getByRole("link");
    expect(titleLink.textContent).toBe("Ops <script>alert(1)</script>");
    expect(rawTagsIn(titleLink)).toEqual(["<script>", "</script>"]);

    const goalButton = within(boardsSection).getByRole("button", {
      name: /Keep/,
    });
    expect(goalButton.textContent).toBe('Keep </board> <img src=x onerror="alert(2)"> safe');
    expect(rawTagsIn(goalButton)).toEqual(["</board>", '<img src=x onerror="alert(2)">']);

    const autopilotSwitch = within(boardsSection).getByRole("switch", { name: "Autopilot" });
    fireEvent.click(autopilotSwitch);
    const confirmTitle = document.getElementById("confirm-title");
    expect(confirmTitle).not.toBeNull();
    expect(confirmTitle?.textContent).toContain("Ops <script>alert(1)</script>?");
    expect(rawTagsIn(confirmTitle)).toEqual(["<script>", "</script>"]);
    expect(container.querySelector("script, img")).toBeNull();
  });
});

interface RecordedPatch {
  slug: string;
  body: unknown;
}

function setupBoardServer(
  initialBoards?: Board[],
  options: {
    failSlugs?: ReadonlySet<string>;
    keepActiveSlugs?: ReadonlySet<string>;
  } = {},
) {
  const localState = new DevState(() => now);
  const boards = (initialBoards ?? localState.boards()).map((board) => ({ ...board }));
  const patches: RecordedPatch[] = [];

  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const rawUrl =
      typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    const url = new URL(rawUrl, "http://localhost");
    const method = init?.method ?? "GET";
    const parsedBody: unknown =
      typeof init?.body === "string" && init.body ? JSON.parse(init.body) : undefined;

    if (method === "GET" && url.pathname === "/v1/boards") {
      return Response.json(boards.map((board) => ({ ...board })));
    }
    if (method === "PATCH" && url.pathname.startsWith("/v1/boards/")) {
      const slug = decodeURIComponent(url.pathname.slice("/v1/boards/".length));
      patches.push({ slug, body: parsedBody });
      if (options.failSlugs?.has(slug)) {
        return Response.json(
          {
            code: "forbidden",
            message: "Unable to update board status.",
            next: "Try again shortly.",
          },
          { status: 403 },
        );
      }
      const target = boards.find((board) => board.slug === slug);
      if (!target) {
        return Response.json(
          { code: "not_found", message: `board ${slug} not found`, next: null },
          { status: 404 },
        );
      }
      const nextStatus = (parsedBody as { status?: Board["status"] } | undefined)?.status;
      if (nextStatus) {
        const keepActive =
          nextStatus === "paused" &&
          (target.kind === "inbox" || options.keepActiveSlugs?.has(slug));
        if (!keepActive) {
          target.status = nextStatus;
          target.paused_at = nextStatus === "paused" ? new Date(now).toISOString() : null;
        }
      }
      return Response.json({ ...target });
    }
    return Response.json(
      { code: "not_found", message: `No fixture for ${url.pathname}`, next: null },
      { status: 404 },
    );
  }) as typeof fetch;

  const seedBoards = (client: QueryClient) => {
    seed(client);
    client.setQueryData(
      queries.boards().queryKey,
      boards.map((board) => ({ ...board })),
    );
  };

  return { boards, patches, seedBoards };
}

describe("home pause-all and resume-all", () => {
  test("pauses every active board, names the boards changed, then resumes every paused board", async () => {
    const { patches, seedBoards } = setupBoardServer();
    await renderInApp(<HomeScreen />, { seed: seedBoards });

    const boardsSection = screen.getByRole("region", { name: /Boards/ });
    const pauseAll = within(boardsSection).getByRole("button", { name: "Pause all" });
    expect(within(boardsSection).queryByRole("button", { name: "Resume all" })).toBeNull();

    fireEvent.click(pauseAll);

    await waitFor(() =>
      expect(within(boardsSection).getByRole("button", { name: "Resume all" })).toBeTruthy(),
    );

    // Only the 4 active boards are patched; sandbox was already paused.
    expect(patches).toEqual([
      { slug: "factory", body: { status: "paused" } },
      { slug: "web-view", body: { status: "paused" } },
      { slug: "docs", body: { status: "paused" } },
      { slug: "release-engineering", body: { status: "paused" } },
    ]);

    const pauseNotice = within(boardsSection).getByRole("status");
    expect(pauseNotice.textContent).toContain("Paused 4 boards");
    expect(pauseNotice.textContent).toContain("Agent factory");
    expect(pauseNotice.textContent).toContain("Board web view");
    expect(pauseNotice.textContent).toContain("Docs refresh");
    expect(pauseNotice.textContent).toContain("Release engineering");
    expect(pauseNotice.textContent).not.toContain("Sandbox");

    patches.length = 0;

    // Now the single control resumes all 5 paused boards (including sandbox).
    fireEvent.click(within(boardsSection).getByRole("button", { name: "Resume all" }));

    await waitFor(() =>
      expect(within(boardsSection).getByRole("button", { name: "Pause all" })).toBeTruthy(),
    );

    expect(patches).toEqual([
      { slug: "factory", body: { status: "active" } },
      { slug: "web-view", body: { status: "active" } },
      { slug: "docs", body: { status: "active" } },
      { slug: "release-engineering", body: { status: "active" } },
      { slug: "sandbox", body: { status: "active" } },
    ]);

    const resumeNotice = within(boardsSection).getByRole("status");
    expect(resumeNotice.textContent).toContain("Resumed 5 boards");
    expect(resumeNotice.textContent).toContain("Agent factory");
    expect(resumeNotice.textContent).toContain("Sandbox");

    fireEvent.click(within(resumeNotice).getByRole("button", { name: "Dismiss" }));
    expect(within(boardsSection).queryByRole("status")).toBeNull();
  });

  test("skips closed and inbox boards on Pause all, and handles older servers keeping feedback active", async () => {
    const base = state.boards();
    const customBoards: Board[] = [
      { ...base[0]!, status: "active", kind: "project" },
      { ...base[1]!, slug: "inbox-board", title: "Feedback", status: "active", kind: "inbox" },
      { ...base[2]!, slug: "legacy-feedback", title: "Legacy FB", status: "active", kind: null },
      { ...base[3]!, slug: "archived", title: "Archived", status: "closed", kind: "project" },
      { ...base[4]!, status: "paused", kind: "project" },
    ];
    const { patches, seedBoards } = setupBoardServer(customBoards, {
      keepActiveSlugs: new Set(["legacy-feedback"]),
    });

    await renderInApp(<HomeScreen />, { seed: seedBoards });
    const boardsSection = screen.getByRole("region", { name: /Boards/ });

    fireEvent.click(within(boardsSection).getByRole("button", { name: "Pause all" }));

    await waitFor(() =>
      expect(within(boardsSection).getByRole("button", { name: "Resume all" })).toBeTruthy(),
    );

    // Skipped inbox-board (kind === "inbox"), archived (closed), and sandbox (already paused).
    expect(patches).toEqual([
      { slug: "factory", body: { status: "paused" } },
      { slug: "legacy-feedback", body: { status: "paused" } },
    ]);

    const notice = within(boardsSection).getByRole("status");
    expect(notice.textContent).toContain("Paused 1 board");
    expect(notice.textContent).toContain("Agent factory");
    expect(notice.textContent).toContain("Stayed active: Legacy FB");
    expect(notice.textContent).not.toContain("Archived");

    patches.length = 0;

    // Resuming touches only paused boards (factory and sandbox), never archived or inbox.
    fireEvent.click(within(boardsSection).getByRole("button", { name: "Resume all" }));
    await waitFor(() =>
      expect(within(boardsSection).getByRole("button", { name: "Pause all" })).toBeTruthy(),
    );
    expect(patches).toEqual([
      { slug: "factory", body: { status: "active" } },
      { slug: "sandbox", body: { status: "active" } },
    ]);
  });

  test("hides the control when no boards can be paused or resumed", async () => {
    const base = state.boards();
    const onlyNonToggleable: Board[] = [
      { ...base[0]!, status: "closed", kind: "project" },
      { ...base[1]!, status: "active", kind: "inbox" },
    ];
    const { seedBoards } = setupBoardServer(onlyNonToggleable);
    await renderInApp(<HomeScreen />, { seed: seedBoards });

    const boardsSection = screen.getByRole("region", { name: /Boards/ });
    expect(
      within(boardsSection).queryByRole("button", { name: /Pause all|Resume all/ }),
    ).toBeNull();
  });

  test("reports partial failures alongside changed boards and renders hostile titles safely", async () => {
    const base = state.boards();
    const boards: Board[] = [
      { ...base[0]!, title: "Ops <script>alert(1)</script>", status: "active" },
      { ...base[1]!, status: "active" },
    ];
    const { seedBoards } = setupBoardServer(boards, {
      failSlugs: new Set(["web-view"]),
    });

    const { container } = await renderInApp(<HomeScreen />, { seed: seedBoards });
    const boardsSection = screen.getByRole("region", { name: /Boards/ });
    fireEvent.click(within(boardsSection).getByRole("button", { name: "Pause all" }));

    const notice = await waitFor(() => within(boardsSection).getByRole("status"));
    expect(notice.textContent).toContain("Paused 1 board");
    expect(notice.textContent).toContain("Ops <script>alert(1)</script>");
    expect([...notice.querySelectorAll("code.raw-tag")].map((node) => node.textContent)).toEqual([
      "<script>",
      "</script>",
    ]);
    expect(container.querySelector("script")).toBeNull();

    const alert = within(boardsSection).getByRole("alert");
    expect(alert.textContent).toContain("Could not pause web-view");
    expect(alert.textContent).toContain("Unable to update board status.");
  });

  test("shows only the error notice when every board update fails", async () => {
    const base = state.boards();
    const boards: Board[] = [
      { ...base[0]!, status: "active" },
      { ...base[1]!, status: "active" },
    ];
    const { seedBoards } = setupBoardServer(boards, {
      failSlugs: new Set(["factory", "web-view"]),
    });

    await renderInApp(<HomeScreen />, { seed: seedBoards });
    const boardsSection = screen.getByRole("region", { name: /Boards/ });
    fireEvent.click(within(boardsSection).getByRole("button", { name: "Pause all" }));

    const alert = await waitFor(() => within(boardsSection).getByRole("alert"));
    expect(alert.textContent).toContain("Could not pause 2 boards (factory, web-view)");
    expect(within(boardsSection).queryByRole("status")).toBeNull();

    fireEvent.click(within(boardsSection).getByRole("button", { name: "Dismiss error" }));
    expect(within(boardsSection).queryByRole("alert")).toBeNull();
  });
});
