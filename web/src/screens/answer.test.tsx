import { afterEach, describe, expect, test } from "vite-plus/test";
import { act, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { DevState } from "../../dev/state.ts";
import { renderInApp } from "../../test/render.tsx";
import { agentIndex, formatAbsolute } from "../ui/common.tsx";
import { AnswerForm, AskCard, answerOf } from "./asks.tsx";

const state = new DevState(() => Date.parse("2026-11-06T12:00:00Z"));
const asks = state.asks(new URLSearchParams({ status: "open" }));
const withOptions = asks.find((ask) => ask.options.length > 1)!;
const original = globalThis.fetch;
afterEach(() => {
  globalThis.fetch = original;
  Reflect.deleteProperty(document, "execCommand");
});

describe("answerOf", () => {
  test("written text wins over a chosen option, and blank text does not count", () => {
    expect(answerOf({ choice: "Yes", text: "  No, wait  " })).toBe("No, wait");
    expect(answerOf({ choice: "Yes", text: "   " })).toBe("Yes");
    expect(answerOf({ choice: "", text: "" })).toBe("");
  });
});

describe("answer form", () => {
  test("sending nothing says what to do, marks the field and focuses it; a change clears it", async () => {
    await renderInApp(<AnswerForm ask={withOptions} />);
    await act(() => fireEvent.click(screen.getByRole("button", { name: "Send answer" })));
    const alert = await screen.findByRole("alert");
    expect(alert.textContent).toBe("Choose an answer or write your own first.");
    const field = screen.getByRole("textbox", { name: "Or write your own answer" });
    expect(field.getAttribute("aria-invalid")).toBe("true");
    expect(field.getAttribute("aria-describedby")).toBe(alert.id);
    expect(document.activeElement).toBe(field);

    await act(() => fireEvent.change(field, { target: { value: "Later" } }));
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.getByText(/Sends “/).textContent).toBe("Sends “Later”");
  });

  test("sends the chosen option to the ask's answer endpoint", async () => {
    const requests: { url: string; body: unknown }[] = [];
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const raw = typeof init?.body === "string" ? init.body : "";
      requests.push({ url, body: JSON.parse(raw) });
      return Response.json(state.ask(withOptions.id));
    }) as typeof fetch;
    await renderInApp(<AnswerForm ask={withOptions} />);
    const option = withOptions.options[0]!;
    await act(() =>
      fireEvent.click(screen.getByRole("radio", { name: new RegExp(option.slice(0, 20)) })),
    );
    await act(() => fireEvent.click(screen.getByRole("button", { name: "Send answer" })));
    await waitFor(() => expect(requests.length).toBe(1));
    expect(requests[0]!.url.endsWith(`/v1/asks/${withOptions.id}/answer`)).toBe(true);
    expect(requests[0]!.body).toEqual({ answer: option });
  });

  test("Cmd or Ctrl with Enter in the field sends the text; Enter alone does not", async () => {
    const requests: unknown[] = [];
    globalThis.fetch = (async (_input: RequestInfo | URL, init?: RequestInit) => {
      const raw = typeof init?.body === "string" ? init.body : "";
      requests.push(JSON.parse(raw));
      return Response.json(state.ask(withOptions.id));
    }) as typeof fetch;
    await renderInApp(<AnswerForm ask={withOptions} />);
    const field = screen.getByRole("textbox", { name: "Or write your own answer" });
    expect(field.getAttribute("aria-keyshortcuts")).toBe("Meta+Enter Control+Enter");
    await act(() => fireEvent.change(field, { target: { value: "Later" } }));
    await act(() => fireEvent.keyDown(field, { key: "Enter" }));
    expect(requests).toEqual([]);
    await act(() => fireEvent.keyDown(field, { key: "Enter", ctrlKey: true }));
    await waitFor(() => expect(requests).toEqual([{ answer: "Later" }]));
  });

  test("a paste inserts the event's own text at the caret, without reading the clipboard again", async () => {
    await renderInApp(<AnswerForm ask={withOptions} />);
    const field = screen.getByRole<HTMLTextAreaElement>("textbox", {
      name: "Or write your own answer",
    });
    await act(() => fireEvent.change(field, { target: { value: "Ship after review" } }));
    field.setSelectionRange(5, 5);
    // As a dictation app's synthetic ⌘V: the event carries the take. happy-dom lacks
    // execCommand; browsers insert through it, and the field falls back when it fails.
    const commands: unknown[][] = [];
    let inserts = true;
    document.execCommand = (...args: unknown[]) => (commands.push(args), inserts);
    const paste = () => fireEvent.paste(field, { clipboardData: { getData: () => "it today " } });
    expect(await act(paste)).toBe(false);
    expect(commands).toEqual([["insertText", false, "it today "]]);
    expect(field.value).toBe("Ship after review");

    inserts = false;
    expect(await act(paste)).toBe(false);
    expect(field.value).toBe("Ship it today after review");
    expect(screen.getByText(/Sends “/).textContent).toBe("Sends “Ship it today after review”");

    // A paste without text, such as an image, is left to the browser.
    const plain = await act(() => fireEvent.paste(field, { clipboardData: { getData: () => "" } }));
    expect(plain).toBe(true);
    expect(field.value).toBe("Ship it today after review");
  });

  test("a second submit before the first settles sends nothing more", async () => {
    let requests = 0;
    let settle!: () => void;
    globalThis.fetch = (async (_input: RequestInfo | URL, _init?: RequestInit) => {
      requests++;
      await new Promise<void>((resolve) => (settle = resolve));
      return Response.json(state.ask(withOptions.id));
    }) as typeof fetch;
    await renderInApp(<AnswerForm ask={withOptions} />);
    const field = screen.getByRole("textbox", { name: "Or write your own answer" });
    await act(() => fireEvent.change(field, { target: { value: "Later" } }));
    const form = screen.getByRole("button", { name: "Send answer" }).closest("form")!;
    // Two presses of Enter in the same tick, before React renders the pending state.
    await act(async () => {
      fireEvent.submit(form);
      fireEvent.submit(form);
    });
    await waitFor(() => expect(requests).toBe(1));
    await act(async () => settle());
    expect(requests).toBe(1);
  });

  test("renders hostile HTML-like tags in ask options and answer preview as inert raw-tag chips", async () => {
    const hostileAsk = {
      ...withOptions,
      options: [
        "Use <script>alert(1)</script> now",
        'Keep </board> <img src=x onerror="alert(2)">',
      ],
    };
    const { container } = await renderInApp(<AnswerForm ask={hostileAsk} />);

    expect(container.querySelector("script, img")).toBeNull();
    const rawTagsIn = (el: Element | null) =>
      [...(el?.querySelectorAll("code.raw-tag") ?? [])].map((node) => node.textContent);

    const fieldset = container.querySelector("fieldset");
    expect(rawTagsIn(fieldset)).toEqual([
      "<script>",
      "</script>",
      "</board>",
      '<img src=x onerror="alert(2)">',
    ]);

    const radios = screen.getAllByRole("radio");
    await act(() => fireEvent.click(radios[0]!));
    expect(container.querySelector("script, img")).toBeNull();
    const preview = screen.getByText(/Sends “/).closest("span");
    expect(rawTagsIn(preview)).toEqual(["<script>", "</script>"]);

    const field = screen.getByRole("textbox", { name: "Or write your own answer" });
    await act(() =>
      fireEvent.change(field, { target: { value: "Reply </board> <svg onload=x>" } }),
    );
    expect(container.querySelector("svg[onload]")).toBeNull();
    const updatedPreview = screen.getByText(/Sends “/).closest("span");
    expect(rawTagsIn(updatedPreview)).toEqual(["</board>", "<svg onload=x>"]);
  });
});

describe("AskCard attached change and task_change summary", () => {
  const agents = agentIndex(state.agents(new URLSearchParams()));

  test("omits the server action box on ordinary asks without change or task_change", async () => {
    await renderInApp(<AskCard ask={withOptions} agents={agents} />);
    expect(screen.queryByRole("region", { name: "Attached server action" })).toBeNull();
  });

  test("renders board change settings and optional until timestamp", async () => {
    const until = "2026-11-07T14:00:00Z";
    const boardChangeAsk = {
      ...withOptions,
      options: [
        "Apply: parallel_tasks=4, usage_stop_at=85, reserve_exempt=true until 2026-11-07 14:00Z",
        "Keep current settings",
      ],
      change: {
        parallel_tasks: 4,
        usage_stop_at: 85,
        temporary: null,
        reserve_exempt: true,
        until,
      },
      task_change: null,
    };
    await renderInApp(<AskCard ask={boardChangeAsk} agents={agents} />);

    const summary = screen.getByRole("region", { name: "Attached server action" });
    expect(within(summary).getByText("Option 1 applies on the server")).toBeTruthy();
    expect(
      within(summary).getByText("parallel_tasks=4, usage_stop_at=85, reserve_exempt=true"),
    ).toBeTruthy();
    const time = summary.querySelector("time");
    expect(time?.getAttribute("dateTime")).toBe(until);
    expect(time?.textContent).toBe(formatAbsolute(until));
  });

  test("renders task_change drop target and untrusted reason safely via PlainText", async () => {
    const taskDropAsk = {
      ...withOptions,
      task: "factory-17",
      options: ["Apply: drop factory-17", "Keep task open"],
      change: null,
      task_change: {
        drop: true,
        reason: "Duplicate of </board> <script>alert(1)</script> factory-9",
      },
    };
    const { container } = await renderInApp(<AskCard ask={taskDropAsk} agents={agents} />);

    expect(container.querySelector("script")).toBeNull();
    const summary = screen.getByRole("region", { name: "Attached server action" });
    expect(within(summary).getByText("Option 1 applies on the server")).toBeTruthy();
    expect(summary.textContent).toContain("Drop task factory-17");
    expect(summary.textContent).toContain("Reason:");
    const rawTags = [...summary.querySelectorAll("code.raw-tag")].map((node) => node.textContent);
    expect(rawTags).toEqual(["</board>", "<script>", "</script>"]);
  });

  test("omits blank reason and uses historical heading on answered asks", async () => {
    const answeredDropAsk = {
      ...withOptions,
      status: "answered" as const,
      answer: "Apply: drop factory-17",
      answered_via: "web",
      answered_at: "2026-11-06T12:05:00Z",
      task: "factory-17",
      change: null,
      task_change: {
        drop: true,
        reason: "   ",
      },
    };
    await renderInApp(<AskCard ask={answeredDropAsk} agents={agents} />);

    const summary = screen.getByRole("region", { name: "Attached server action" });
    expect(within(summary).getByText("Attached server action")).toBeTruthy();
    expect(summary.textContent).toContain("Drop task factory-17");
    expect(summary.textContent).not.toContain("Reason:");
  });
});
