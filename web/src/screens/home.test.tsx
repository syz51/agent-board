import { afterEach, describe, expect, test } from "vite-plus/test";
import type { QueryClient } from "@tanstack/react-query";
import { fireEvent, screen, within } from "@testing-library/react";
import { DevState } from "../../dev/state.ts";
import { renderInApp } from "../../test/render.tsx";
import { queries } from "../live/query.ts";
import { HOME_ROWS, HomeScreen, inProgress } from "./boards.tsx";

const now = Date.parse("2026-11-06T12:00:00Z");
const state = new DevState(() => now);
const none = new URLSearchParams();
const active = () => [
  ...state.tasks(new URLSearchParams({ status: "doing" })),
  ...state.tasks(new URLSearchParams({ status: "review" })),
];

afterEach(() => localStorage.clear());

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
