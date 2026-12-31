import { describe, expect, test } from "vite-plus/test";
import { screen, waitFor, within } from "@testing-library/react";
import { DevState } from "../../dev/state.ts";
import { renderInApp, renderRoute } from "../../test/render.tsx";
import type { Task } from "../api/schema.ts";
import { queries } from "../live/query.ts";
import { agentIndex, formatAbsolute, formatDay } from "../ui/common.tsx";
import { TaskList } from "./board.tsx";

const now = Date.parse("2026-11-06T12:00:00Z");
const state = new DevState(() => now);
const agents = agentIndex(state.agents(new URLSearchParams()));
const base = state.tasks(new URLSearchParams())[0]!;

const row = async (task: Task, done: ReadonlySet<string> = new Set(), showRepo = false) => {
  await renderInApp(
    <TaskList tasks={[task]} agents={agents} done={done} now={now} showRepo={showRepo} />,
  );
  return screen.getByRole("listitem");
};

describe("task rows", () => {
  test("open blockers read as muted text with links, not as a tag", async () => {
    const item = await row({ ...base, status: "open", blockers: ["factory-14", "factory-2"] });
    const blockers = item.querySelector("[data-dependency=blockers]");
    expect(blockers?.textContent).toBe("blocked by factory-14, factory-2");
    expect(blockers?.closest("[data-slot=badge]")).toBeNull();
    expect(within(item).getByRole("link", { name: "factory-14" }).getAttribute("href")).toBe(
      "/tasks/factory-14",
    );
  });

  test("a blocker already done drops out", async () => {
    const item = await row({ ...base, blockers: ["factory-14"] }, new Set(["factory-14"]));
    expect(item.querySelector("[data-dependency=blockers]")).toBeNull();
  });

  test("a task held only by closed blockers says so", async () => {
    const held = { ...base, status: "blocked" as const, blockers: ["factory-14"] };
    const item = await row({ ...held, blockers_closed: true }, new Set(["factory-14"]));
    expect(item.querySelector("[data-dependency=closed]")?.textContent).toBe(
      "every blocker is done or dropped",
    );
  });

  test("a task that still waits on a blocker in progress does not", async () => {
    const item = await row({ ...base, status: "blocked", blockers: ["factory-14"] });
    expect(item.querySelector("[data-dependency=closed]")).toBeNull();
  });

  test("a start date ahead shows as a short day, with the full time on hover", async () => {
    const at = "2026-11-22T11:47:00Z";
    const item = await row({ ...base, status: "open", not_before: at });
    const waits = item.querySelector("[data-dependency=date]");
    expect(waits?.textContent).toBe(`waits until ${formatDay(at, now)}`);
    expect(waits?.closest("[data-slot=badge]")).toBeNull();
    expect(waits?.querySelector("time")?.getAttribute("title")).toBe(formatAbsolute(at));
  });

  test("a start date already past shows nothing", async () => {
    const item = await row({ ...base, status: "open", not_before: "2026-11-01T00:00:00Z" });
    expect(item.querySelector("[data-dependency=date]")).toBeNull();
  });

  test("a task waiting on a device shows muted text, not a badge", async () => {
    const item = await row({ ...base, status: "open", wait_for_device: "laptop-pro" });
    const device = item.querySelector("[data-dependency=device]");
    expect(device?.textContent).toBe("waits for laptop-pro");
    expect(device?.getAttribute("title")).toBe("Waiting for device laptop-pro to come online");
    expect(device?.closest("[data-slot=badge]")).toBeNull();
  });

  test("a review task waiting on a device also renders the device wait", async () => {
    const item = await row({ ...base, status: "review", wait_for_device: "mac-air" });
    expect(item.querySelector("[data-dependency=device]")?.textContent).toBe("waits for mac-air");
  });

  test("omits the device wait indicator when wait_for_device is null", async () => {
    const item = await row({ ...base, status: "open", wait_for_device: null });
    expect(item.querySelector("[data-dependency=device]")).toBeNull();
  });

  test("escapes HTML-like tags in wait_for_device as inert raw-tag chips", async () => {
    const item = await row({
      ...base,
      status: "open",
      wait_for_device: "dev<script>alert(1)</script>",
    });
    const device = item.querySelector("[data-dependency=device]");
    expect(item.querySelector("script")).toBeNull();
    expect(
      [...(device?.querySelectorAll("code.raw-tag") ?? [])].map((node) => node.textContent),
    ).toEqual(["<script>", "</script>"]);
  });
});

describe("formatDay", () => {
  test("drops the year only within this year", () => {
    expect(formatDay("2026-11-22T11:47:00Z", now)).not.toMatch(/2026/);
    expect(formatDay("2027-01-03T12:00:00Z", now)).toMatch(/2027/);
    expect(formatDay("2026-11-22T11:47:00Z", now)).not.toMatch(/:/);
  });
});

describe("an umbrella task's row", () => {
  test("links its child count to the list narrowed to its children", async () => {
    const item = await row({ ...base, id: "factory-12", board: "factory", child_count: 6 });
    const children = item.querySelector("[data-dependency=children]");
    expect(children?.textContent).toBe("6 subtasks");
    expect(children?.getAttribute("href")).toBe("/boards/factory?parent=factory-12");
  });

  test("a task without children has no such link", async () => {
    const item = await row({ ...base, child_count: 0 });
    expect(item.querySelector("[data-dependency=children]")).toBeNull();
  });

  test("shows an Expedited badge when task.expedited is true", async () => {
    const expeditedItem = await row({ ...base, expedited: true });
    expect(expeditedItem.querySelector("[data-badge=expedited]")?.textContent).toBe("Expedited");
  });

  test("omits the Expedited badge when task.expedited is false", async () => {
    const normalItem = await row({ ...base, id: "factory-99", expedited: false });
    expect(normalItem.querySelector("[data-badge=expedited]")).toBeNull();
  });

  test("shows a compact repo badge when showRepo is enabled and task.repo is set", async () => {
    const withGithubRepo = await row(
      { ...base, repo: "github.com/example/factory-web" },
      new Set(),
      true,
    );
    const badge = withGithubRepo.querySelector("[data-badge=repo]");
    expect(badge?.textContent).toBe("example/factory-web");
    expect(badge?.getAttribute("title")).toBe("github.com/example/factory-web");
  });

  test("preserves non-github host in the repo badge", async () => {
    const withGitlabRepo = await row(
      { ...base, id: "factory-98", repo: "gitlab.com/team/service" },
      new Set(),
      true,
    );
    const badge = withGitlabRepo.querySelector("[data-badge=repo]");
    expect(badge?.textContent).toBe("gitlab.com/team/service");
    expect(badge?.getAttribute("title")).toBe("gitlab.com/team/service");
  });

  test("omits the repo badge when showRepo is false", async () => {
    const hiddenSingleRepo = await row(
      { ...base, id: "factory-97", repo: "github.com/example/factory" },
      new Set(),
      false,
    );
    expect(hiddenSingleRepo.querySelector("[data-badge=repo]")).toBeNull();
  });

  test("omits the repo badge when task.repo is null", async () => {
    const unsetRepo = await row({ ...base, id: "factory-96", repo: null }, new Set(), true);
    expect(unsetRepo.querySelector("[data-badge=repo]")).toBeNull();
  });
});

describe("multi-repo board task rows", () => {
  const factoryTasksWithRepo = () =>
    state
      .tasks(new URLSearchParams({ board: "factory" }))
      .map((task) =>
        task.id === "factory-15" ? { ...task, repo: "github.com/example/factory-web" } : task,
      );

  test("displays repo badges on multi-repo boards when task.repo is set", async () => {
    const multiBoards = state
      .boards()
      .map((board) =>
        board.slug === "factory"
          ? { ...board, repos: ["github.com/example/factory", "github.com/example/factory-web"] }
          : board,
      );

    await renderRoute("/boards/factory", {
      seed: (client) => {
        client.setQueryData(queries.boards().queryKey, multiBoards);
        client.setQueryData(queries.openAsks().queryKey, []);
        client.setQueryData(queries.agents().queryKey, state.agents(new URLSearchParams()));
        client.setQueryData(queries.devices().queryKey, []);
        client.setQueryData(queries.boardTasks("factory").queryKey, factoryTasksWithRepo());
      },
    });
    const upNext = await waitFor(() => screen.getByRole("region", { name: /Up Next/ }));
    const badges = upNext.querySelectorAll("[data-badge=repo]");
    expect(badges.length).toBe(1);
    expect(badges[0]?.textContent).toBe("example/factory-web");
    expect(badges[0]?.getAttribute("title")).toBe("github.com/example/factory-web");
  });

  test("omits repo badges on single-repo boards even when task.repo is set", async () => {
    await renderRoute("/boards/factory", {
      seed: (client) => {
        client.setQueryData(queries.boards().queryKey, state.boards());
        client.setQueryData(queries.openAsks().queryKey, []);
        client.setQueryData(queries.agents().queryKey, state.agents(new URLSearchParams()));
        client.setQueryData(queries.devices().queryKey, []);
        client.setQueryData(queries.boardTasks("factory").queryKey, factoryTasksWithRepo());
      },
    });
    const singleUpNext = await waitFor(() => screen.getByRole("region", { name: /Up Next/ }));
    expect(singleUpNext.querySelector("[data-badge=repo]")).toBeNull();
  });
});
