import { describe, expect, test } from "vite-plus/test";
import type { Agent, BoardEvent } from "../api/schema.ts";
import { plainLine } from "./asks.tsx";
import { describe as describeEvent, detail, eventMark } from "./events.tsx";
import { monogram } from "../ui/icons.tsx";

const event = (type: string, payload: unknown, task: string | null = "factory-9"): BoardEvent => ({
  seq: 1,
  at: "2026-11-06T12:00:00Z",
  board: "factory",
  actor: "t3:a91c",
  type,
  task,
  payload,
});

describe("event sentences", () => {
  test("say when a board change went through your approval, and keep its words", () => {
    const said = event(
      "board_updated",
      { fields: ["parallel_tasks"], parallel_tasks: 2, approved: "said", said: "make it 2" },
      null,
    );
    expect(describeEvent(said)).toEqual(["updated", "with your approval, as quoted"]);
    expect(detail(said)).toContain("said: make it 2");
    expect(detail(said)).toContain("parallel_tasks: 2");
    expect(
      describeEvent(event("board_updated", { fields: [], approved: "ask", ask: 4 }, null)),
    ).toEqual(["updated", "by your answer to an ask"]);
    expect(describeEvent(event("board_updated", { fields: ["goal"] }, null))).toEqual([
      "updated",
      "",
    ]);
  });

  test("say when a task drop went through your approval", () => {
    const said = event("task_updated", {
      fields: ["status"],
      from: "blocked",
      to: "dropped",
      approved: "said",
      said: "drop it",
      reason: "moved",
    });
    expect(describeEvent(said)).toEqual(["dropped", "with your approval, as quoted"]);
    expect(detail(said)).toContain("said: drop it");
    expect(detail(said)).toContain("reason: moved");
    expect(
      describeEvent(
        event("task_updated", {
          fields: ["status"],
          from: "blocked",
          to: "dropped",
          approved: "ask",
          ask: 283,
        }),
      ),
    ).toEqual(["dropped", "by your answer to an ask"]);
    expect(
      describeEvent(event("task_updated", { fields: ["status"], from: "open", to: "dropped" })),
    ).toEqual(["moved", "to dropped"]);
  });

  test("say what happened around the task link", () => {
    expect(describeEvent(event("task_updated", { from: "doing", to: "review" }))).toEqual([
      "moved",
      "to review",
    ]);
    expect(describeEvent(event("task_done", { from: "doing", to: "done" }))).toEqual([
      "finished",
      "",
    ]);
    expect(describeEvent(event("ask_created", { ask: 8, kind: "action" }))).toEqual([
      "asked you to act on",
      "",
    ]);
    expect(
      describeEvent(event("agent_state_changed", { from: "running", to: "idle" }, null)),
    ).toEqual(["went idle", ""]);
    expect(describeEvent(event("something_new", {}))).toEqual(["something new", ""]);
  });

  test("say a handover hands the task to the new owner's handle", () => {
    const handover = event("task_updated", {
      fields: ["owner"],
      owner: "t3:019a2b3c-new",
      previous_owner: "t3:a91c",
    });
    const agents = new Map([["t3:019a2b3c-new", { handle: "t3:e4b7" } as Agent]]);
    expect(describeEvent(handover, agents)).toEqual(["handed", "to t3:e4b7"]);
    // An unknown agent keeps its id.
    expect(describeEvent(handover)).toEqual(["handed", "to t3:019a2b3c-new"]);
    // The previous owner handed it over itself, so the sentence says it all.
    expect(detail(handover)).toBe("");
    // Someone else handed it over: the previous owner stays in the details.
    expect(detail({ ...handover, actor: "t3:c2d0" })).toBe("previous_owner: t3:a91c");
    // A status change with a new owner still reads as a move; other edits stay updates.
    expect(
      describeEvent(event("task_updated", { from: "open", to: "doing", owner: "t3:e4b7" })),
    ).toEqual(["moved", "to doing"]);
    expect(describeEvent(event("task_updated", { fields: ["title"], title: "New" }))).toEqual([
      "updated",
      "",
    ]);
  });

  test("details leave out what the sentence already says", () => {
    expect(detail(event("task_updated", { from: "open", to: "blocked" }))).toBe("");
    expect(
      detail(event("task_done", { from: "doing", to: "done", evidence: "commit 4e1c2ab" })),
    ).toBe("evidence: commit 4e1c2ab");
    expect(detail(event("ask_created", { ask: 7, kind: "decision" }))).toBe("Ask #7");
    expect(detail(event("evidence_added", { kind: "check", exit_code: 101 }))).toBe(
      "check · exit 101",
    );
    expect(detail(event("lease_created", { globs: ["claude/hooks/**"] }))).toBe(
      'globs: ["claude/hooks/**"]',
    );
  });
});

describe("plainLine", () => {
  test("keeps the first line of agent markdown without its markup", () => {
    expect(plainLine("Log in to `desktop` so **bun publish** runs.\nSecond line")).toBe(
      "Log in to desktop so bun publish runs.",
    );
    expect(plainLine("See [the guide](https://example.com/guide)")).toBe("See the guide");
    expect(plainLine("</board> <script>x</script>")).toBe("</board> <script>x</script>");
  });
});

describe("monogram", () => {
  test("takes two characters after the runtime prefix", () => {
    expect(monogram("t3:c2d0")).toBe("C2");
    expect(monogram("claude:5be1")).toBe("5B");
    expect(monogram("user")).toBe("US");
    expect(monogram("::")).toBe("?");
  });
});

describe("event marks", () => {
  test("show the state an event leaves behind, by one rule", () => {
    expect(eventMark(event("task_updated", { from: "doing", to: "review" })).status).toBe("review");
    expect(eventMark(event("task_done", { from: "doing", to: "done" })).status).toBe("done");
    expect(eventMark(event("task_claimed", {})).status).toBe("doing");
    expect(eventMark(event("task_taken", { from: "t3:aa", status: "review" })).status).toBe(
      "review",
    );
    expect(eventMark(event("task_taken", { from: "t3:aa", status: "doing" })).status).toBe("doing");
    expect(eventMark(event("task_released", { from: "doing" })).status).toBe("open");
    expect(eventMark(event("ask_created", { ask: 8, kind: "action" })).icon).toBe("hand");
    expect(eventMark(event("evidence_added", { kind: "check", exit_code: 1 })).icon).toBe("cross");
    expect(eventMark(event("evidence_added", { kind: "check", exit_code: 0 })).icon).toBe("shield");
    expect(eventMark(event("handoff_updated", {}, null))).toEqual({
      icon: "handoff",
      tone: "text-subtle-foreground",
    });
  });

  test("give each agent state its own shape", () => {
    const state = (to: string) =>
      eventMark(event("agent_state_changed", { from: "running", to }, null)).icon;
    expect(state("paused")).toBe("pause");
    expect(state("idle")).toBe("idle");
    expect(state("running")).toBe("agent");
    expect(new Set([state("paused"), state("idle"), state("running")]).size).toBe(3);
  });
});
