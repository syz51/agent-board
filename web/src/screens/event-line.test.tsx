import { describe, expect, test } from "vite-plus/test";
import type { BoardEvent } from "../api/schema.ts";
import { renderInApp } from "../../test/render.tsx";
import { EventLine } from "./events.tsx";

describe("EventLine", () => {
  test("renders hostile HTML-like tags in event payload summaries as inert raw-tag chips", async () => {
    const event: BoardEvent = {
      seq: 42,
      at: "2026-11-06T12:00:00Z",
      board: "factory",
      actor: "t3:a91c",
      type: "task_done",
      task: "factory-9",
      payload: {
        from: "doing",
        to: "done",
        evidence: 'commit <script>alert(1)</script> </board> <img src=x onerror="alert(2)">',
      },
    };

    const { container } = await renderInApp(
      <ol>
        <EventLine event={event} agents={new Map()} />
      </ol>,
    );

    expect(container.querySelector("script, img")).toBeNull();
    const rawTags = [...container.querySelectorAll("code.raw-tag")].map((node) => node.textContent);
    expect(rawTags).toEqual([
      "<script>",
      "</script>",
      "</board>",
      '<img src=x onerror="alert(2)">',
    ]);
  });
});
