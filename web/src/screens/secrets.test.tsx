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
    expect(screen.getByRole("link", { name: /Open sign-in page/ }).getAttribute("href")).toBe(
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
});
