import { describe, expect, test } from "vite-plus/test";
import type { QueryClient } from "@tanstack/react-query";
import { screen } from "@testing-library/react";
import { renderInApp } from "../test/render.tsx";
import { DevState } from "../dev/state.ts";
import { queries } from "./live/query.ts";
import { BoardLinks, Nav } from "./app.tsx";

const now = Date.parse("2026-11-06T12:00:00Z");
const state = new DevState(() => now);

function seed(client: QueryClient) {
  client.setQueryData(
    queries.openAsks().queryKey,
    state.asks(new URLSearchParams({ status: "open" })),
  );
  client.setQueryData(
    queries.activeRuns().queryKey,
    state.runs(new URLSearchParams({ active: "true" })),
  );
  client.setQueryData(queries.boards().queryKey, state.boards());
}

const marked = (value: string) =>
  screen
    .getAllByRole("link")
    .filter((link) => link.getAttribute("aria-current") === value)
    .map((link) => link.textContent);

describe("navigation", () => {
  test.each([
    ["/", "Home"],
    ["/asks/3", "Needs you"],
    ["/runs", "Runs"],
    ["/runs/run-01a2b3c4", "Runs"],
    ["/health", "Health"],
    ["/fleet", "Health"],
    ["/schedules", "Schedules"],
    ["/agents?state=running", "Agents"],
  ])("on %s only %s is the current page", async (path, label) => {
    await renderInApp(<Nav />, { path, seed });
    const links = marked("page");
    expect(links.length).toBe(1);
    expect(links[0]?.startsWith(label)).toBe(true);
    expect(marked("true")).toEqual([]);
  });

  test.each(["/boards/factory?ready=1", "/tasks/factory-9"])(
    "on %s Home holds the page but is not it, so only the board is shown current",
    async (path) => {
      await renderInApp(<Nav />, { path, seed });
      expect(marked("page")).toEqual([]);
      const holders = marked("true");
      expect(holders.length).toBe(1);
      expect(holders[0]?.startsWith("Home")).toBe(true);
    },
  );

  test("Needs you counts the open asks in filled amber and Runs counts active runs", async () => {
    await renderInApp(<Nav />, { seed });
    const open = state.asks(new URLSearchParams({ status: "open" })).length;
    const asks = screen.getByLabelText(`${open} waiting on you`);
    expect(asks.textContent).toBe(String(open));
    expect(asks.className).toMatch(/(^| )bg-amber( |$)/);
    const active = state.runs(new URLSearchParams({ active: "true" })).length;
    const runs = screen.getByLabelText(`${active} active ${active === 1 ? "run" : "runs"}`);
    expect(runs.textContent).toBe(String(active));
    const home = screen.getByRole("link", { name: /Home/ });
    expect(home.textContent).toBe("Home");
    expect(screen.getByRole("link", { name: /Needs you/ }).textContent).not.toMatch(/unseen/);
  });

  test("there is no Events item", async () => {
    await renderInApp(<Nav />, { seed });
    expect(screen.queryByRole("link", { name: /Events/ })).toBeNull();
  });
});

describe("board links", () => {
  // A board named `web` is a prefix of `web-view`: a task of web-view must not mark it.
  function seedWithPrefix(client: QueryClient) {
    const web = { ...state.board("web-view"), slug: "web", title: "Web" };
    client.setQueryData(queries.boards().queryKey, [web, ...state.boards()]);
  }

  test.each([
    ["/tasks/web-view-3", "web-view"],
    ["/tasks/web-3", "web"],
    ["/boards/web", "web"],
  ])("on %s only the %s board is current", async (path, slug) => {
    await renderInApp(<BoardLinks />, { path, seed: seedWithPrefix });
    const current = screen
      .getAllByRole("link")
      .filter((link) => link.getAttribute("aria-current") === "page")
      .map((link) => link.getAttribute("href"));
    expect(current).toEqual([`/boards/${slug}`]);
  });

  // An auto grid column grows to a nowrap title's full width and widens the sidebar.
  test("a long title truncates inside a column that cannot grow", async () => {
    const title = "A board title far longer than the sidebar is wide";
    await renderInApp(<BoardLinks />, {
      seed: (client) =>
        client.setQueryData(queries.boards().queryKey, [{ ...state.board("web-view"), title }]),
    });
    const label = screen.getByText(title);
    expect(label.className).toMatch(/(^| )truncate( |$)/);
    expect(label.closest("ul")?.className).toMatch(/(^| )grid-cols-\[minmax\(0,1fr\)\]( |$)/);
  });

  test("renders hostile HTML-like tags in sidebar board.title as inert raw-tag chips while keeping truncate", async () => {
    const title = "Ops </board> <script>alert(1)</script>";
    const { container } = await renderInApp(<BoardLinks />, {
      seed: (client) =>
        client.setQueryData(queries.boards().queryKey, [{ ...state.board("web-view"), title }]),
    });
    expect(container.querySelector("script")).toBeNull();
    const link = screen.getByRole("link");
    const rawTags = [...link.querySelectorAll("code.raw-tag")].map((node) => node.textContent);
    expect(rawTags).toEqual(["</board>", "<script>", "</script>"]);
    const label = link.querySelector("span.truncate");
    expect(label).not.toBeNull();
    expect(label?.className).toMatch(/(^| )whitespace-nowrap( |$)/);
  });
});
