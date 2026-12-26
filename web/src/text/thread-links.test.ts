import { describe, expect, test } from "vite-plus/test";
import type { Agent } from "@/api/schema.ts";
import { isT3ThreadWebUrl, resolveCockpitLink, threadBases, threadUrl } from "./thread-links.ts";

const withNativeIds = (native_ids: Record<string, string>): Agent => ({ native_ids }) as Agent;
const withLink = (t3_link?: string): Agent =>
  withNativeIds(t3_link === undefined ? {} : { t3_link });

const BASES = threadBases([withLink("https://t3.example/threads/env-1/thread-1")]);

describe("threadBases", () => {
  test("reads each environment's base from an https t3_link or matching session/thread_link", () => {
    const bases = threadBases([
      withLink(),
      withLink("https://t3.example/threads/env-1/thread%3Aone"),
      withLink("https://t3.example/app/threads/env-2/thread-2"),
      withLink("https://other.example/threads/env-1/thread-3"),
      withNativeIds({ session_link: "https://t3.example/threads/env-3/thread-4" }),
      withNativeIds({ session_link: "https://herder.example/sessions/abc" }),
    ]);
    expect([...bases]).toEqual([
      ["env-1", "https://t3.example/threads/"],
      ["env-2", "https://t3.example/app/threads/"],
      ["env-3", "https://t3.example/threads/"],
    ]);
    expect(isT3ThreadWebUrl("https://t3.example/threads/env-1/thread-1")).toBe(true);
    expect(isT3ThreadWebUrl("https://herder.example/sessions/abc")).toBe(false);
  });

  test.each([
    ["http://t3.example/threads/env-1/thread-1"],
    ["javascript:alert(1)"],
    ["not a url"],
    ["https://t3.example/thread/env-1/thread-1"],
    ["https://t3.example/threads/env-1"],
    ["https://t3.example/threads/env%2F1/thread-1"],
  ])("ignores %p", (link) => {
    expect(threadBases([withLink(link)]).size).toBe(0);
  });

  test("is empty without agents", () => {
    expect(threadBases(undefined).size).toBe(0);
  });
});

describe("threadUrl", () => {
  test("maps a thread link to the thread's https page", () => {
    expect(threadUrl("t3-thread://v2/env-1/mcp:abc", BASES)).toBe(
      "https://t3.example/threads/env-1/mcp%3Aabc",
    );
  });

  test("encodes the id as written, as T3's own links do", () => {
    expect(threadUrl("t3-thread://v2/env-1/thread:task:cmd%3Amcp%3Aabc", BASES)).toBe(
      "https://t3.example/threads/env-1/thread%3Atask%3Acmd%253Amcp%253Aabc",
    );
  });

  test.each([
    ["a launch id", "t3-thread://v2/env-1/mcp:launch:abc"],
    ["an unknown environment", "t3-thread://v2/env-9/mcp:abc"],
    ["another version", "t3-thread://v1/env-1/mcp:abc"],
    ["an extra segment", "t3-thread://v2/env-1/mcp:abc/more"],
    ["a query", "t3-thread://v2/env-1/mcp:abc?x=1"],
    ["a missing id", "t3-thread://v2/env-1/"],
    ["another scheme", "t3code://v2/env-1/mcp:abc"],
    ["plain text", "env-1 mcp:abc"],
  ])("leaves %s unmapped", (_, href) => {
    expect(threadUrl(href, BASES)).toBeNull();
  });

  test("maps nothing before the agents load", () => {
    expect(threadUrl("t3-thread://v2/env-1/mcp:abc", new Map())).toBeNull();
  });
});

describe("resolveCockpitLink", () => {
  test("maps t3-thread:// to https when base is known, else keeps t3-thread://", () => {
    expect(resolveCockpitLink("t3-thread://v2/env-1/mcp:abc", BASES)).toEqual({
      href: "https://t3.example/threads/env-1/mcp%3Aabc",
      external: true,
    });
    expect(resolveCockpitLink("t3-thread://v2/env-9/mcp:abc", BASES)).toEqual({
      href: "t3-thread://v2/env-9/mcp:abc",
      external: false,
    });
  });

  test("allows https/http and allowlisted desktop cockpit schemes and rejects unsafe schemes", () => {
    expect(resolveCockpitLink("https://app.t3.codes/threads/env-1/thr-1", BASES)).toEqual({
      href: "https://app.t3.codes/threads/env-1/thr-1",
      external: true,
    });
    expect(resolveCockpitLink("orca://session/orca-99", BASES)).toEqual({
      href: "orca://session/orca-99",
      external: false,
    });
    expect(resolveCockpitLink("herdr://session/h-1", BASES)).toEqual({
      href: "herdr://session/h-1",
      external: false,
    });
    expect(resolveCockpitLink("javascript:alert(1)", BASES)).toBeNull();
    expect(resolveCockpitLink("data:text/html,<h1>hi</h1>", BASES)).toBeNull();
    expect(resolveCockpitLink("", BASES)).toBeNull();
  });
});
