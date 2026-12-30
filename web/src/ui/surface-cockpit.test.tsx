import { describe, expect, test } from "vite-plus/test";
import type { Agent, Ask } from "../api/schema.ts";
import { isHeadlessTaskAsk } from "./surface-cockpit.tsx";

function sampleAsk(overrides: Partial<Ask> = {}): Ask {
  return {
    id: 42,
    board: "agent-board",
    task: "agent-board-1083",
    agent: "acp:run-1",
    kind: "decision",
    question: "Proceed with option A?",
    options: ["Option A", "Option B"],
    status: "open",
    answer: null,
    answered_via: null,
    created_at: "2026-12-26T08:00:00Z",
    answered_at: null,
    change: null,
    task_change: null,
    ...overrides,
  };
}

function sampleAgent(overrides: Partial<Agent> = {}): Agent {
  return {
    id: "orca:sess-1",
    handle: "orca:1a2b",
    runtime: "antigravity",
    device: "mac-pro",
    role: "worker",
    title: "Orca session",
    repo: "github.com/syz51/agent-board",
    branch: "task/agent-board-1083",
    cwd: "/tmp/wt",
    native_ids: { orca_session_id: "sess-1" },
    forked_from: null,
    parent_agent: null,
    wakeable: true,
    state: "running",
    paused_until: null,
    boards: ["agent-board"],
    last_seen: "2026-12-26T08:00:00Z",
    created_at: "2026-12-26T08:00:00Z",
    ...overrides,
  };
}

describe("isHeadlessTaskAsk", () => {
  test("returns false for orca:* asks even when agent metadata is missing or stale", () => {
    const ask = sampleAsk({ agent: "orca:3540ecf3-47c3-4876-b825-81bf5d6b3595" });
    const emptyAgents = new Map<string, Agent>();
    expect(isHeadlessTaskAsk(ask, emptyAgents)).toBe(false);

    const staleAcpOrca = sampleAgent({
      id: ask.agent,
      runtime: "acp",
      wakeable: false,
    });
    expect(isHeadlessTaskAsk(ask, new Map([[staleAcpOrca.id, staleAcpOrca]]))).toBe(false);

    const healthyOrca = sampleAgent({
      id: ask.agent,
      runtime: "antigravity",
      wakeable: true,
    });
    expect(isHeadlessTaskAsk(ask, new Map([[healthyOrca.id, healthyOrca]]))).toBe(false);
  });

  test("returns false for t3:* asks even when agent metadata is missing or stale", () => {
    const ask = sampleAsk({ agent: "t3:thr-1" });
    expect(isHeadlessTaskAsk(ask, new Map())).toBe(false);

    const staleAcpT3 = sampleAgent({
      id: ask.agent,
      runtime: "acp",
      wakeable: false,
    });
    expect(isHeadlessTaskAsk(ask, new Map([[staleAcpT3.id, staleAcpT3]]))).toBe(false);
  });

  test("returns true for acp:* and non-wakeable headless asks, false when closed or detached", () => {
    const acpAsk = sampleAsk({ agent: "acp:run-99" });
    expect(isHeadlessTaskAsk(acpAsk, new Map())).toBe(true);

    const answeredAsk = sampleAsk({ agent: "acp:run-99", status: "answered" });
    expect(isHeadlessTaskAsk(answeredAsk, new Map())).toBe(false);

    const boardOnlyAsk = sampleAsk({ agent: "acp:run-99", task: null });
    expect(isHeadlessTaskAsk(boardOnlyAsk, new Map())).toBe(false);

    const wakeableClaude = sampleAgent({
      id: "claude:sess-1",
      runtime: "claude",
      wakeable: true,
    });
    expect(
      isHeadlessTaskAsk(
        sampleAsk({ agent: wakeableClaude.id }),
        new Map([[wakeableClaude.id, wakeableClaude]]),
      ),
    ).toBe(false);

    const nonWakeableClaude = sampleAgent({
      id: "claude:sess-2",
      runtime: "claude",
      wakeable: false,
    });
    expect(
      isHeadlessTaskAsk(
        sampleAsk({ agent: nonWakeableClaude.id }),
        new Map([[nonWakeableClaude.id, nonWakeableClaude]]),
      ),
    ).toBe(true);
  });
});
