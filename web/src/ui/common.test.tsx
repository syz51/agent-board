import { describe, expect, test } from "vite-plus/test";
import { fireEvent, render, screen } from "@testing-library/react";
import type { Agent } from "../api/schema.ts";
import { DevState } from "../../dev/state.ts";
import { renderInApp } from "../../test/render.tsx";
import {
  agentAnchor,
  agentIndex,
  formatRelative,
  sessionLink,
  threadLink,
  Who,
} from "./common.tsx";
import { ExpandableLine } from "./common.tsx";

const state = new DevState(() => Date.parse("2026-11-06T12:00:00Z"));
const agents = state.agents(new URLSearchParams());
const index = agentIndex(agents);
const withLink = (link: string): Agent => ({
  ...agents[0]!,
  native_ids: { t3_thread: "thread-1", t3_link: link },
});

describe("threadLink", () => {
  test("takes only an https link", () => {
    expect(threadLink(withLink("https://t3.example/threads/env-1/thread-1"))).toBe(
      "https://t3.example/threads/env-1/thread-1",
    );
    expect(threadLink(withLink("http://t3.example/threads/env-1/thread-1"))).toBeNull();
    expect(threadLink(withLink("javascript:alert(1)"))).toBeNull();
    expect(threadLink(withLink("not a url"))).toBeNull();
    expect(threadLink({ ...agents[0]!, native_ids: {} })).toBeNull();
    expect(threadLink(undefined)).toBeNull();
  });

  test("resolves generic session_link and thread_link with harness-appropriate labels while preserving T3 Code", () => {
    const t3 = sessionLink({
      ...agents[0]!,
      id: "t3:thread-1",
      native_ids: { t3_link: "https://t3.example/threads/env-1/thread-1" },
    });
    expect(t3).toEqual({
      href: "https://t3.example/threads/env-1/thread-1",
      harness: "T3 Code",
      label: "Open in T3 Code",
    });

    const orca = sessionLink({
      ...agents[0]!,
      id: "orca:3540ecf3-47c3-4876-b825-81bf5d6b3595",
      runtime: "antigravity",
      native_ids: { session_link: "https://orca.example/sessions/3540ecf3" },
    });
    expect(orca).toEqual({
      href: "https://orca.example/sessions/3540ecf3",
      harness: "Orca",
      label: "Open in Orca",
    });

    const herder = sessionLink({
      ...agents[0]!,
      id: "herder:worker-1",
      runtime: "herder",
      native_ids: { session_link: "https://herder.example/sessions/worker-1" },
    });
    expect(herder).toEqual({
      href: "https://herder.example/sessions/worker-1",
      harness: "Herder",
      label: "Open in Herder",
    });

    const pi = sessionLink({
      ...agents[0]!,
      id: "pi:sess-2",
      runtime: "pi",
      native_ids: { thread_link: "https://pi.example/s/2" },
    });
    expect(pi).toEqual({
      href: "https://pi.example/s/2",
      harness: "Pi",
      label: "Open in Pi",
    });

    const generic = sessionLink({
      ...agents[0]!,
      id: "script:job-1",
      native_ids: { session_link: "https://custom.example/runs/1" },
    });
    expect(generic).toEqual({
      href: "https://custom.example/runs/1",
      harness: null,
      label: "Open session",
    });
  });
});

describe("Who", () => {
  test("links a non-T3 interactive agent using its harness name instead of T3 Code", async () => {
    const herderAgent: Agent = {
      ...agents[0]!,
      id: "herder:w-9",
      handle: "herder:9a1b",
      runtime: "herder",
      title: "Build release",
      native_ids: { session_link: "https://herder.example/sessions/w-9" },
    };
    const map = agentIndex([...agents, herderAgent]);
    await renderInApp(<Who id={herderAgent.id} agents={map} />);
    const link = screen.getByRole("link", { name: /herder:9a1b/ });
    expect(link.getAttribute("href")).toBe("https://herder.example/sessions/w-9");
    expect(link.getAttribute("title")).toBe("Open “Build release” in Herder");
    expect(link.textContent).toContain("(opens its Herder session)");
  });
  test("links an agent with a thread link to its T3 thread, in a new tab", async () => {
    const agent = agents.find((item) => item.native_ids.t3_link)!;
    await renderInApp(<Who id={agent.id} agents={index} />);
    const link = screen.getByRole("link", { name: new RegExp(agent.handle) });
    expect(link.getAttribute("href")).toBe(agent.native_ids.t3_link ?? "");
    expect(link.getAttribute("target")).toBe("_blank");
    expect(link.getAttribute("rel")).toBe("noopener noreferrer");
    expect(link.getAttribute("title")).toContain(agent.title ?? "");
  });

  test("links an agent without one to its card on the Agents page", async () => {
    const agent = agents.find((item) => !item.native_ids.t3_link && item.state !== "ended")!;
    await renderInApp(<Who id={agent.id} agents={index} />);
    const link = screen.getByRole("link", { name: new RegExp(agent.handle) });
    expect(link.getAttribute("href")).toBe(`/agents#${agentAnchor(agent.handle)}`);
  });

  test("shows the thread title under the handle when asked", async () => {
    const agent = agents.find((item) => item.title)!;
    await renderInApp(<Who id={agent.id} agents={index} withTitle />);
    expect(screen.getByText(agent.title!)).toBeTruthy();
  });

  test("renders hostile HTML-like tags in agent.title as inert raw-tag chips when withTitle is set", async () => {
    const hostileAgent: Agent = {
      ...agents[0]!,
      id: "herder:hostile-1",
      handle: "herder:dead",
      title: "Deploy </board> <script>alert(1)</script>",
      native_ids: {},
    };
    const map = agentIndex([...agents, hostileAgent]);
    const { container } = await renderInApp(<Who id={hostileAgent.id} agents={map} withTitle />);
    expect(container.querySelector("script")).toBeNull();
    const link = screen.getByRole("link", { name: /herder:dead/ });
    const rawTags = [...link.querySelectorAll("code.raw-tag")].map((node) => node.textContent);
    expect(rawTags).toEqual(["</board>", "<script>", "</script>"]);
    const titleSpan = link.querySelector("span.line-clamp-2");
    expect(titleSpan?.className).toContain("whitespace-normal");
  });

  test("an unknown agent and the user are plain text", async () => {
    await renderInApp(
      <>
        <Who id="t3:unknown" agents={index} />
        <Who id="user" agents={index} />
      </>,
    );
    expect(screen.queryByRole("link")).toBeNull();
    expect(screen.getByText("you")).toBeTruthy();
  });
});

// ErrorNotice is covered through the whole app, with the connection banner, in outage.test.tsx.

describe("ExpandableLine", () => {
  test("cuts to the lines asked for, and shows the whole text when pressed", () => {
    render(<ExpandableLine text="A long goal" lines={1} />);
    const line = screen.getByRole("button", { name: "A long goal" });
    expect(line.className).toContain("line-clamp-1");
    fireEvent.click(line);
    expect(line.getAttribute("aria-expanded")).toBe("true");
    expect(line.className).not.toContain("line-clamp");
  });

  test("renders hostile HTML-like tags as inert raw-tag chips while collapsed and expanded", () => {
    const { container } = render(
      <ExpandableLine text="Keep </board> <script>alert(1)</script> safe" lines={2} />,
    );
    expect(container.querySelector("script")).toBeNull();
    const line = screen.getByRole("button");
    const rawTags = () =>
      [...line.querySelectorAll("code.raw-tag")].map((node) => node.textContent);
    expect(rawTags()).toEqual(["</board>", "<script>", "</script>"]);
    expect(line.querySelector("span")?.className).toContain("[white-space:inherit]");

    fireEvent.click(line);
    expect(line.getAttribute("aria-expanded")).toBe("true");
    expect(rawTags()).toEqual(["</board>", "<script>", "</script>"]);
    expect(container.querySelector("script")).toBeNull();
  });
});

describe("formatRelative", () => {
  test("formats relative times consistently in English", () => {
    const base = Date.parse("2026-11-26T12:00:00Z");
    expect(formatRelative(new Date(base - 10_000).toISOString(), base)).toBe("just now");
    expect(formatRelative(new Date(base - 5 * 60_000).toISOString(), base)).toBe("5m ago");
    expect(formatRelative(new Date(base - 2 * 3_600_000).toISOString(), base)).toBe("2h ago");
    expect(formatRelative(new Date(base - 3 * 86_400_000).toISOString(), base)).toBe("3d ago");
  });
});
