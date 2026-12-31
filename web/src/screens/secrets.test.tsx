import { afterEach, describe, expect, test } from "vite-plus/test";
import type { QueryClient } from "@tanstack/react-query";
import { fireEvent, screen, waitFor } from "@testing-library/react";
import { DevState } from "../../dev/state.ts";
import { renderRoute } from "../../test/render.tsx";
import type { SecretPrompt } from "../api/schema.ts";
import { queries } from "../live/query.ts";
import { safeExternalUrl } from "./secrets.tsx";

const now = Date.parse("2026-11-06T12:00:00Z");
const state = new DevState(() => now);
const originalFetch = globalThis.fetch;

afterEach(() => {
  globalThis.fetch = originalFetch;
});

function makePrompt(overrides: Partial<SecretPrompt> = {}): SecretPrompt {
  return {
    request_id: "sec-1234567890abcdef12345678",
    device: "laptop-a",
    agent: "t3:thread-1",
    label: "Sudo password",
    reason: "Install LaunchAgent on laptop-a",
    fields: [{ name: "password", label: "Password", optional: false }],
    url: "https://example.com/tokens",
    sudo_scope: "alice@laptop-a",
    ttl_secs: 86_400,
    status: "pending",
    created_at: "2026-11-06T12:00:00Z",
    expires_at: "2026-11-06T12:15:00Z",
    web_url: "https://board.example.ts.net/secrets/sec-1234567890abcdef12345678",
    ...overrides,
  };
}

function seedShell(client: QueryClient) {
  client.setQueryData(queries.boards().queryKey, state.boards());
  client.setQueryData(queries.openAsks().queryKey, []);
  client.setQueryData(queries.activeRuns().queryKey, []);
  client.setQueryData(queries.agents().queryKey, []);
}

describe("secret fallback card", () => {
  test("safeExternalUrl only permits http and https", () => {
    expect(safeExternalUrl("https://example.com/login")).toBe("https://example.com/login");
    expect(safeExternalUrl("http://localhost:8080/auth")).toBe("http://localhost:8080/auth");
    expect(safeExternalUrl("javascript:alert(1)")).toBeNull();
    expect(safeExternalUrl("data:text/html,hi")).toBeNull();
    expect(safeExternalUrl("mailto:ops@example.com")).toBeNull();
    expect(safeExternalUrl("file:///etc/passwd")).toBeNull();
    expect(safeExternalUrl("/relative/login")).toBeNull();
    expect(safeExternalUrl(null)).toBeNull();
  });

  test("submits masked secret values directly and never renders plaintext after delivery", async () => {
    const prompt = makePrompt();
    const submitted: Record<string, string>[] = [];
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const rawUrl =
        typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const path = new URL(rawUrl, "http://localhost").pathname;
      if (path === `/v1/secrets/${prompt.request_id}` && (!init?.method || init.method === "GET")) {
        return Response.json(prompt);
      }
      if (path === `/v1/secrets/${prompt.request_id}/submit` && init?.method === "POST") {
        const rawBody = typeof init.body === "string" ? init.body : "{}";
        const body = JSON.parse(rawBody) as { values: Record<string, string> };
        submitted.push(body.values);
        return Response.json({ ...prompt, status: "saved" });
      }
      return Response.json(
        { code: "not_found", message: "not found", next: null },
        { status: 404 },
      );
    }) as typeof fetch;

    await renderRoute(`/secrets/${prompt.request_id}`, { seed: seedShell });

    const input = (await screen.findByLabelText("Password")) as HTMLInputElement;
    expect(input.type).toBe("password");
    const signInLink = screen.getByRole("link", { name: /Open sign-in page/ });
    expect(signInLink.getAttribute("href")).toBe("https://example.com/tokens");
    expect(signInLink.getAttribute("rel")).toContain("noopener");
    expect(signInLink.getAttribute("rel")).toContain("noreferrer");
    expect(screen.getByText("(example.com)").getAttribute("title")).toBe(
      "https://example.com/tokens",
    );

    fireEvent.click(screen.getByRole("button", { name: "Show" }));
    expect(input.type).toBe("text");
    fireEvent.click(screen.getByRole("button", { name: "Hide" }));
    expect(input.type).toBe("password");

    fireEvent.change(input, { target: { value: "correct-horse-battery" } });
    fireEvent.click(screen.getByRole("button", { name: "Deliver to laptop-a" }));

    await waitFor(() => expect(screen.getByText("Delivered securely to laptop-a")).toBeTruthy());
    expect(submitted).toEqual([{ password: "correct-horse-battery" }]);
    expect(document.body.textContent).not.toContain("correct-horse-battery");
  });

  test("declines a pending secret prompt cleanly", async () => {
    const prompt = makePrompt({ fields: [], url: null, sudo_scope: null });
    let declined = false;
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const rawUrl =
        typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const path = new URL(rawUrl, "http://localhost").pathname;
      if (path === `/v1/secrets/${prompt.request_id}` && (!init?.method || init.method === "GET")) {
        return Response.json(prompt);
      }
      if (path === `/v1/secrets/${prompt.request_id}/decline` && init?.method === "POST") {
        declined = true;
        return Response.json({ ...prompt, status: "declined" });
      }
      return Response.json(
        { code: "not_found", message: "not found", next: null },
        { status: 404 },
      );
    }) as typeof fetch;

    await renderRoute(`/secrets/${prompt.request_id}`, { seed: seedShell });

    const declineBtn = await screen.findByRole("button", { name: "Decline" });
    fireEvent.click(declineBtn);

    await waitFor(() => expect(screen.getByText("You declined this secret request.")).toBeTruthy());
    expect(declined).toBe(true);
  });

  test("rejects malformed secret request ids without fetching", async () => {
    const fetched: string[] = [];
    globalThis.fetch = (async (input: RequestInfo | URL) => {
      const rawUrl =
        typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      fetched.push(rawUrl);
      return Response.json({}, { status: 404 });
    }) as typeof fetch;

    await renderRoute("/secrets/bad..id", { seed: seedShell });
    expect(screen.getByText("“bad..id” is not a valid secret request id")).toBeTruthy();
    expect(fetched).toEqual([]);
  });

  test("renders hostile HTML-like tags in secret prompt fields as inert raw-tag chips on /secrets/$id", async () => {
    const prompt = makePrompt({
      label: "API key <script>alert(1)</script>",
      reason: 'Need token </board> <img src=x onerror="alert(2)">',
      sudo_scope: 'alice@laptop-a <b onclick="x()">root</b>',
      fields: [{ name: "token", label: "Token <svg onload=alert(3)>", optional: false }],
      url: "https://github.com@auth.example.com:8443/login?next=1",
    });
    globalThis.fetch = (async (input: RequestInfo | URL) => {
      const rawUrl =
        typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const path = new URL(rawUrl, "http://localhost").pathname;
      if (path === `/v1/secrets/${prompt.request_id}`) return Response.json(prompt);
      return Response.json(
        { code: "not_found", message: "not found", next: null },
        { status: 404 },
      );
    }) as typeof fetch;

    const { container } = await renderRoute(`/secrets/${prompt.request_id}`, { seed: seedShell });

    await screen.findByText("(auth.example.com:8443)");

    // No hostile elements may be injected as real DOM nodes.
    expect(container.querySelector("script, img, b")).toBeNull();
    expect(container.querySelector("svg[onload]")).toBeNull();

    const rawTagsIn = (el: Element | null) =>
      [...(el?.querySelectorAll("code.raw-tag") ?? [])].map((node) => node.textContent);

    // Breadcrumb and PageHeader neutralize prompt.label via PlainText.
    expect(rawTagsIn(container.querySelector('nav[aria-label="Breadcrumb"]'))).toEqual([
      "<script>",
      "</script>",
    ]);
    expect(rawTagsIn(container.querySelector("h1"))).toEqual(["<script>", "</script>"]);

    // Card renders prompt.sudo_scope, prompt.reason, and field.label through PlainText.
    const article = container.querySelector("article");
    expect(rawTagsIn(article)).toEqual([
      '<b onclick="x()">',
      "</b>",
      "</board>",
      '<img src=x onerror="alert(2)">',
      "<svg onload=alert(3)>",
    ]);

    // Submitting with an empty required field also neutralizes field.label in the validation alert.
    fireEvent.click(screen.getByRole("button", { name: "Deliver to laptop-a" }));
    const alert = await screen.findByRole("alert");
    expect(rawTagsIn(alert)).toEqual(["<svg onload=alert(3)>"]);

    // Sign-in link displays the actual destination host (immune to userinfo spoofing) + full URL tooltip.
    const signIn = screen.getByRole("link", { name: /Open sign-in page/ });
    expect(signIn.getAttribute("href")).toBe(
      "https://github.com@auth.example.com:8443/login?next=1",
    );
    expect(signIn.getAttribute("target")).toBe("_blank");
    expect(signIn.getAttribute("rel")).toContain("noopener");
    expect(signIn.getAttribute("rel")).toContain("noreferrer");
    expect(signIn.getAttribute("referrerpolicy")).toBe("no-referrer");
    const targetChip = container.querySelector(".link-target");
    expect(targetChip?.textContent).toBe("(auth.example.com:8443)");
    expect(targetChip?.getAttribute("title")).toBe(
      "https://github.com@auth.example.com:8443/login?next=1",
    );
  });

  test("renders hostile prompt.label via PlainText and rejects unsafe sign-in schemes on /secrets", async () => {
    const prompts = [
      makePrompt({
        request_id: "sec-111111111111111111111111",
        label: "Deploy key <script>boom()</script>",
        url: "javascript:alert(1)",
      }),
      makePrompt({
        request_id: "sec-222222222222222222222222",
        label: "Mail token",
        url: "mailto:ops@example.com",
      }),
    ];
    globalThis.fetch = (async (input: RequestInfo | URL) => {
      const rawUrl =
        typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const path = new URL(rawUrl, "http://localhost").pathname;
      if (path === "/v1/secrets") return Response.json(prompts);
      return Response.json(
        { code: "not_found", message: "not found", next: null },
        { status: 404 },
      );
    }) as typeof fetch;

    const { container } = await renderRoute("/secrets", { seed: seedShell });

    await screen.findByText("Mail token");

    // List card heading neutralizes prompt.label via PlainText.
    const h2 = container.querySelector("article h2");
    expect([...(h2?.querySelectorAll("code.raw-tag") ?? [])].map((n) => n.textContent)).toEqual([
      "<script>",
      "</script>",
    ]);

    // Unsafe sign-in URLs (javascript:, mailto:) are rejected and never rendered as links.
    expect(screen.queryByRole("link", { name: /Open sign-in page/ })).toBeNull();
    expect(container.querySelector(".link-target")).toBeNull();
    expect(container.querySelector('a[href^="javascript:"], a[href^="mailto:"]')).toBeNull();
  });

  test("DevState serves synthetic /v1/secrets fixtures and handles submit and decline transitions", async () => {
    const localState = new DevState(() => now);
    const pending = localState.secrets();
    expect(pending.length).toBeGreaterThanOrEqual(2);
    expect(pending.every((item) => item.status === "pending")).toBe(true);

    const first = pending[0]!;
    const second = pending[1]!;
    expect(localState.secret(first.request_id).request_id).toBe(first.request_id);
    expect(() => localState.secret("bad..id")).toThrow();
    expect(() => localState.submitSecret(first.request_id, { values: {} })).toThrow();

    const submitted = localState.submitSecret(first.request_id, {
      values: { password: "placeholder-not-real" },
    });
    expect(submitted.status).toBe("saved");
    expect(localState.secret(first.request_id).status).toBe("saved");
    expect(localState.secrets().map((item) => item.request_id)).not.toContain(first.request_id);
    expect(() =>
      localState.submitSecret(first.request_id, { values: { password: "again" } }),
    ).toThrow();

    const declined = localState.declineSecret(second.request_id);
    expect(declined.status).toBe("declined");
    expect(localState.secret(second.request_id).status).toBe("declined");
    expect(localState.secrets().map((item) => item.request_id)).not.toContain(second.request_id);
    expect(() => localState.declineSecret(second.request_id)).toThrow();
  });
});
