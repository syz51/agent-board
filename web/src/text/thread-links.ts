// Interactive thread and session link helpers. T3 tells agents to cite a thread as
// `t3-thread://v2/<environment>/<thread id>`. No browser opens that scheme, and T3 Code does
// not register it with the OS, so the web view maps it to T3's https thread page using the
// https base read from registered agents' `t3_link` (or `thread_link`/`session_link` when
// using the same `/threads/<environment>/<thread>` layout).

import { createContext } from "react";
import type { Agent } from "@/api/schema.ts";

/** Interactive thread-page bases, such as `https://t3.example/threads/`, by environment id. */
export type ThreadBases = ReadonlyMap<string, string>;

/** The bases for links in rendered text; empty, so nothing maps, until the agents load. */
export const ThreadBasesContext = createContext<ThreadBases>(new Map());

/** An environment id: T3 uses UUIDs, which need no escaping in a URL path. */
const ENVIRONMENT = /^[A-Za-z0-9_-]+$/;

/** The thread page path of a T3 web link: `…/threads/<environment>/<thread>`. */
const THREAD_PATH = /^(.*\/threads\/)([^/]+)\/[^/]+$/;

/** Whether an https URL matches the T3 web thread path layout. */
export function isT3ThreadWebUrl(href: string): boolean {
  let url: URL;
  try {
    url = new URL(href);
  } catch {
    return false;
  }
  const match = THREAD_PATH.exec(url.pathname);
  return url.protocol === "https:" && Boolean(match?.[1] && match[2] && ENVIRONMENT.test(match[2]));
}

/**
 * Each environment's thread-page base, read from the https `t3_link` (or matching
 * `thread_link` / `session_link`) agents registered.
 */
export function threadBases(agents: readonly Agent[] | undefined): ThreadBases {
  const bases = new Map<string, string>();
  for (const agent of agents ?? []) {
    const candidates = [
      agent.native_ids.t3_link,
      agent.native_ids.thread_link,
      agent.native_ids.session_link,
    ];
    for (const link of candidates) {
      if (!link) continue;
      let url: URL;
      try {
        url = new URL(link);
      } catch {
        continue;
      }
      const match = THREAD_PATH.exec(url.pathname);
      if (url.protocol !== "https:" || !match) continue;
      const [, prefix, environment] = match;
      if (!prefix || !environment || !ENVIRONMENT.test(environment)) continue;
      if (!bases.has(environment)) bases.set(environment, url.origin + prefix);
    }
  }
  return bases;
}

const T3_THREAD = /^t3-thread:\/\/v2\/([^/?#\s]+)\/([^/?#\s]+)$/;

/** A launch id (`mcp:launch:…`) names a pending launch, not a thread T3 can show. */
const LAUNCH = /(^|:)launch:/;

/**
 * The https URL of the thread a `t3-thread://v2/<environment>/<thread id>` link names, or
 * null when the link has another shape, names a launch, or no agent gave its environment's
 * base.
 */
export function threadUrl(href: string, bases: ThreadBases): string | null {
  const match = T3_THREAD.exec(href.trim());
  if (!match) return null;
  const [, environment, thread] = match;
  if (!environment || !thread || !ENVIRONMENT.test(environment) || LAUNCH.test(thread)) {
    return null;
  }
  const base = bases.get(environment);
  // The id is used as written: T3's own links percent-encode it once more, `%` included.
  return base ? `${base}${environment}/${encodeURIComponent(thread)}` : null;
}

const COCKPIT_APP_SCHEMES = new Set(["t3-thread:", "t3:", "orca:", "herdr:"]);

/**
 * Resolves a cockpit deep-link returned by `POST /v1/tasks/{id}/surface` into a safe clickable
 * `href`. Prefers an https T3 web link when `t3-thread://v2/...` maps through `bases`, then
 * allows `https:`/`http:` URLs and strictly allowlisted desktop cockpit schemes (`t3-thread:`,
 * `t3:`, `orca:`, `herdr:`), rejecting unsafe schemes such as `javascript:` or `data:`.
 */
export function resolveCockpitLink(
  raw: string | null | undefined,
  bases: ThreadBases,
): { href: string; external: boolean } | null {
  const trimmed = raw?.trim();
  if (!trimmed || /\s/.test(trimmed)) return null;
  const mapped = threadUrl(trimmed, bases);
  if (mapped) return { href: mapped, external: true };
  let url: URL;
  try {
    url = new URL(trimmed);
  } catch {
    return null;
  }
  if (url.protocol === "https:" || url.protocol === "http:") {
    return { href: url.href, external: true };
  }
  if (COCKPIT_APP_SCHEMES.has(url.protocol)) {
    return { href: trimmed, external: false };
  }
  return null;
}
