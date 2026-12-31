import { useQueries, useQuery, type UseQueryResult } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { type ComponentProps, type ReactNode, useEffect, useMemo, useState } from "react";
import type { ApiFailure } from "@/api/client.ts";
import type { Agent, Priority, Task, TaskDetail, TaskStatus } from "@/api/schema.ts";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert.tsx";
import { Badge } from "@/components/ui/badge.tsx";
import { Button } from "@/components/ui/button.tsx";
import { cn } from "@/lib/utils.ts";
import { queries } from "@/live/query.ts";
import { useConnection, useNow } from "@/live/runtime.ts";
import { PlainText, safeHref } from "@/text/markdown.tsx";
import { Avatar, Icon, type IconName, PriorityMark, StatusPill, statusKey } from "./icons.tsx";

export function useTitle(title: string): void {
  useEffect(() => {
    document.title = title ? `${title} · agent-board` : "agent-board";
  }, [title]);
}

export function Loading({ label = "Loading" }: { label?: string }) {
  return (
    <div
      className="flex items-center justify-center gap-2.5 px-6 py-12 text-muted-foreground"
      role="status"
    >
      <span
        className="size-4 animate-spin rounded-full border-2 border-input border-t-primary motion-reduce:animate-[spin_2.4s_linear_infinite]"
        aria-hidden="true"
      />
      {label}…
    </div>
  );
}

export function ErrorNotice({
  error,
  retry,
  compact,
}: {
  error: ApiFailure;
  retry?: (() => void) | undefined;
  compact?: boolean;
}) {
  // While the connection banner shows, a failed page is most likely the same outage. The
  // banner alone raises the alarm; the card is a neutral placeholder that says when it loads.
  const { kind } = useConnection();
  const linkDown = kind === "offline" || kind === "reconnecting";
  return (
    <Alert
      variant={compact ? "error" : "default"}
      // The placeholder is news, not a second alarm: assistive tech hears the banner's alarm once.
      role={linkDown && !compact ? "status" : "alert"}
      className={cn(
        "mb-5 flex flex-wrap items-start gap-x-4 gap-y-3 has-[>svg]:grid-cols-none",
        compact ? "px-3.5 py-2.5" : "px-4.5 py-4",
        // A rail on the left edge, as ask cards have, so the failure reads before the details.
        !compact &&
          !linkDown &&
          "overflow-hidden border-error-border before:absolute before:inset-y-0 before:left-0 before:w-[3px] before:bg-error",
      )}
    >
      {/* The tinted tile tells a failure from an empty state, which has a grey one. */}
      {!compact && (
        <span
          className="grid size-9 flex-none place-items-center rounded-[9px] border border-error-border bg-error-soft text-error"
          data-slot="failure-icon"
        >
          <Icon name={linkDown ? "plug" : "alert"} className="size-4.5" />
        </span>
      )}
      <div className="grid flex-[1_1_280px] gap-1">
        <AlertTitle
          className={cn(
            "col-start-1 line-clamp-none font-semibold",
            !compact && "text-base text-foreground",
          )}
        >
          {error.message}
        </AlertTitle>
        <AlertDescription className="col-start-1 text-foreground!">
          {linkDown && !compact ? (
            <p>This page loads again once the connection is back.</p>
          ) : (
            error.next && <p className="first-letter:uppercase">{error.next}</p>
          )}
          <p className="text-xs text-muted-foreground">
            {error.status > 0 ? `HTTP ${error.status} · ` : ""}
            <code>{error.code}</code>
          </p>
        </AlertDescription>
      </div>
      {retry && (
        <Button type="button" onClick={retry}>
          Try again
        </Button>
      )}
    </Alert>
  );
}

export function Empty({
  title,
  children,
  icon = "boards",
}: {
  title: string;
  children?: ReactNode;
  icon?: IconName;
}) {
  return (
    <div className="grid justify-items-center gap-1 rounded-lg border px-6 py-9 text-center text-meta text-muted-foreground">
      <span className="mb-1.5 grid size-8 place-items-center rounded-md border bg-card text-subtle-foreground">
        <Icon name={icon} className="size-4" />
      </span>
      <p className="text-sm font-semibold text-foreground">{title}</p>
      {children && <p className="max-w-[48ch]">{children}</p>}
    </div>
  );
}

/**
 * The standard frame for a query: loading on first load, the error when there is no data,
 * and an inline error above stale data when a refresh failed.
 */
export function QueryFrame<T>({
  query,
  label,
  children,
}: {
  query: UseQueryResult<T, ApiFailure>;
  label?: string;
  children: (data: T) => ReactNode;
}) {
  const retry = () => void query.refetch();
  if (query.data === undefined) {
    if (query.error) return <ErrorNotice error={query.error} retry={retry} />;
    return <Loading {...(label ? { label } : {})} />;
  }
  return (
    <>
      {query.error && <ErrorNotice error={query.error} retry={retry} compact />}
      {children(query.data)}
    </>
  );
}

const UI_LOCALE = "en";

const timeOnly = new Intl.DateTimeFormat(UI_LOCALE, { timeStyle: "short" });
const dayAndTime = new Intl.DateTimeFormat(UI_LOCALE, {
  month: "short",
  day: "numeric",
  hour: "numeric",
  minute: "2-digit",
});

/** A clock time for a moment soon, with the date when it is not today. */
export function formatUntil(at: string, now: number): string {
  const when = new Date(at);
  return when.toDateString() === new Date(now).toDateString()
    ? timeOnly.format(when)
    : dayAndTime.format(when);
}

const relative = new Intl.RelativeTimeFormat(UI_LOCALE, { numeric: "auto", style: "narrow" });
const absolute = new Intl.DateTimeFormat(UI_LOCALE, { dateStyle: "medium", timeStyle: "short" });

export function formatRelative(at: string, now: number): string {
  const seconds = Math.round((Date.parse(at) - now) / 1000);
  const abs = Math.abs(seconds);
  if (abs < 45) return "just now";
  if (abs < 3600) return relative.format(Math.round(seconds / 60), "minute");
  if (abs < 86_400) return relative.format(Math.round(seconds / 3600), "hour");
  return relative.format(Math.round(seconds / 86_400), "day");
}

export function formatAbsolute(at: string): string {
  return absolute.format(new Date(at));
}

/** An absolute time, for a moment that matters by its date. */
export function AbsTime({ at }: { at: string }) {
  return <time dateTime={at}>{formatAbsolute(at)}</time>;
}

const dayThisYear = new Intl.DateTimeFormat(UI_LOCALE, { month: "short", day: "numeric" });
const dayOtherYear = new Intl.DateTimeFormat(UI_LOCALE, { dateStyle: "medium" });

/** A date alone: "Nov 22", with the year only when it is not this year's. */
export function formatDay(at: string, now: number): string {
  const when = new Date(at);
  return when.getFullYear() === new Date(now).getFullYear()
    ? dayThisYear.format(when)
    : dayOtherYear.format(when);
}

/** A date alone, for a moment that matters by its day; the full time is in `title`. */
export function DayTime({ at, now }: { at: string; now: number }) {
  return (
    <time dateTime={at} title={formatAbsolute(at)}>
      {formatDay(at, now)}
    </time>
  );
}

/** A relative time; the absolute time is in `title` and `datetime`. */
export function RelTime({ at }: { at: string }) {
  const now = useNow();
  return (
    <time dateTime={at} title={formatAbsolute(at)}>
      {formatRelative(at, now)}
    </time>
  );
}

/** What a task held only by closed blockers says, on its row and on its page. */
export const BLOCKERS_CLOSED = "every blocker is done or dropped";

export function StatusBadge({ status, ready }: { status: TaskStatus; ready?: boolean }) {
  return <StatusPill status={statusKey({ status, ready: ready ?? false })} />;
}

export function PriorityBadge({ priority, compact }: { priority: Priority; compact?: boolean }) {
  return <PriorityMark priority={priority} {...(compact ? { compact } : {})} />;
}

/** A state as a dot whose shape says it: filled running, bars paused, dotted ended. */
export function StateDot({ state }: { state: "running" | "paused" | "idle" | "ended" | "closed" }) {
  return (
    <span
      className={cn(
        "size-1.75 flex-none rounded-full border-[1.5px] border-current",
        state === "running" && "bg-current",
        state === "paused" && "w-1.5 rounded-[1px] border-x-2 border-y-0",
        (state === "ended" || state === "closed") && "border-dotted",
      )}
      aria-hidden="true"
    />
  );
}

/** A state dot and its word: agent and board states, drawn the same on every page. */
export function StatePill({
  state,
  children,
}: {
  state: "running" | "paused" | "idle" | "ended" | "closed";
  children: ReactNode;
}) {
  return (
    <span
      className={cn(
        "inline-flex min-h-5 items-center gap-1.5 text-xs font-[550] whitespace-nowrap",
        state === "running"
          ? "text-status-ready"
          : state === "paused"
            ? "text-amber"
            : "text-status-open",
      )}
    >
      <StateDot state={state} />
      {children}
    </span>
  );
}

export function AgentStateBadge({ agent }: { agent: Pick<Agent, "state" | "paused_until"> }) {
  const now = useNow();
  return (
    <StatePill state={agent.state}>
      {agent.state === "paused" && agent.paused_until ? (
        <>
          Paused until{" "}
          <time dateTime={agent.paused_until} title={formatRelative(agent.paused_until, now)}>
            {formatUntil(agent.paused_until, now)}
          </time>
        </>
      ) : (
        agent.state[0]?.toUpperCase() + agent.state.slice(1)
      )}
    </StatePill>
  );
}

/** An owner's handle, flagged when stale on work that is still open. */
export function Owner({
  task,
  agents,
  withTitle = false,
}: {
  task: Pick<Task, "owner" | "owner_stale" | "status">;
  agents: Map<string, Agent>;
  /** Show the owner's thread title under its handle. */
  withTitle?: boolean;
}) {
  if (!task.owner) {
    return (
      // A word, not a dash: nobody has claimed it, which is not the same as missing data.
      <span className="inline-flex min-h-5 min-w-0 items-center text-meta text-muted-foreground">
        Unowned
      </span>
    );
  }
  const closed = task.status === "done" || task.status === "dropped";
  return (
    <span className="inline-flex min-w-0 items-center gap-2">
      <Who id={task.owner} agents={agents} withTitle={withTitle} />
      {task.owner_stale && !closed && (
        <Badge
          variant="warn"
          shape="tag"
          title="Not seen for 24 hours; another agent may take this task"
        >
          stale
        </Badge>
      )}
    </span>
  );
}

export function useAgents() {
  return useQuery(queries.agents());
}

const EMPTY_TASKS: ReadonlyMap<string, Task> = new Map();

function combineTaskDetails(
  results: readonly UseQueryResult<TaskDetail, ApiFailure>[],
): ReadonlyMap<string, Task> {
  if (results.length === 0) return EMPTY_TASKS;
  const map = new Map<string, Task>();
  for (const result of results) {
    if (result.data) map.set(result.data.task.id, result.data.task);
  }
  return map.size === 0 ? EMPTY_TASKS : map;
}

/**
 * Fetch specific tasks by id (e.g. cross-board blockers or tasks outside a board's capped list).
 * Reuses each task's `queries.task(id)` cache entry so SSE invalidations and navigation share it.
 */
export function useTasksById(ids: readonly string[]): ReadonlyMap<string, Task> {
  const key = useMemo(() => [...new Set(ids)].sort().join("\0"), [ids]);
  const list = useMemo(
    () => (key === "" ? [] : key.split("\0").map((id) => queries.task(id))),
    [key],
  );
  return useQueries({ queries: list, combine: combineTaskDetails });
}

/** Agents by id, for showing handles in place of full ids. */
export function agentIndex(agents: Agent[] | undefined): Map<string, Agent> {
  return new Map((agents ?? []).map((agent) => [agent.id, agent]));
}

const HARNESS_NAMES: Record<string, string> = {
  t3: "T3 Code",
  orca: "Orca",
  herder: "Herder",
  pi: "Pi",
  opencode: "OpenCode",
  acp: "ACP",
  antigravity: "Antigravity",
  claude: "Claude Code",
  codex: "Codex",
};

export interface SessionLink {
  href: string;
  /** Display name of the interactive harness (e.g. "T3 Code", "Herder"), or null if generic. */
  harness: string | null;
  /** Action label (e.g. "Open in T3 Code", "Open in Herder", or "Open session"). */
  label: string;
}

/**
 * The https web link to an agent's interactive session or thread, along with its harness
 * label. Supports generic `session_link` and `thread_link` native ids alongside T3 Code's
 * `t3_link` (preserving T3 links and "Open in T3 Code" labels when present).
 */
export function sessionLink(agent: Agent | undefined): SessionLink | null {
  if (!agent) return null;
  const source = agent.id.split(":", 1)[0] ?? "";
  const candidates: Array<{
    key: "session_link" | "thread_link" | "t3_link";
    raw: string | undefined;
  }> = [
    { key: "session_link", raw: agent.native_ids.session_link },
    { key: "thread_link", raw: agent.native_ids.thread_link },
    { key: "t3_link", raw: agent.native_ids.t3_link },
  ];
  for (const { key, raw } of candidates) {
    if (raw && safeHref(raw)?.startsWith("https://")) {
      const harness = key === "t3_link" ? "T3 Code" : (HARNESS_NAMES[source] ?? null);
      return {
        href: raw,
        harness,
        label: harness ? `Open in ${harness}` : "Open session",
      };
    }
  }
  return null;
}

/** The https link to the agent's interactive session or thread; null without one. */
export function threadLink(agent: Agent | undefined): string | null {
  return sessionLink(agent)?.href ?? null;
}

/** The id of an agent's card on the Agents page, for links to it. */
export function agentAnchor(handle: string): string {
  return `agent-${handle.replace(/[^A-Za-z0-9_-]/g, "-")}`;
}

/**
 * An agent's handle, or the id when the agent is unknown; `user` as "you". A known agent
 * links to its T3 thread, or else to its card on the Agents page. `withTitle` adds the
 * thread's title under the handle, where there is room for it.
 */
export function Who({
  id,
  agents,
  withTitle = false,
}: {
  id: string;
  agents: Map<string, Agent>;
  withTitle?: boolean;
}) {
  const agent = agents.get(id);
  if (id === "user") return <span className="font-[550] text-foreground">you</span>;
  const handle = agent ? agent.handle : id;
  const title = agent?.title ?? null;
  const link = sessionLink(agent);
  const body = (
    <>
      <Avatar handle={handle} />
      <span className={cn("grid min-w-0", withTitle && title && "gap-0.5")}>
        <span className="truncate text-meta font-medium tabular-nums">{handle}</span>
        {withTitle && title && (
          <PlainText
            className="line-clamp-2 text-xs font-normal whitespace-normal text-muted-foreground"
            text={title}
          />
        )}
      </span>
    </>
  );
  // Above a task row's link cover, so the owner opens the agent, not the task.
  const className = cn(
    "relative z-1 inline-flex min-w-0 gap-1.5 text-subtle-foreground",
    withTitle && title ? "items-start" : "items-center",
  );
  if (link) {
    const target = title ? `“${title}”` : handle;
    const noun =
      link.harness === "T3 Code"
        ? "T3 Code thread"
        : link.harness
          ? `${link.harness} session`
          : "session";
    return (
      <a
        className={cn(className, "hover:text-foreground")}
        href={link.href}
        target="_blank"
        rel="noopener noreferrer"
        title={link.harness ? `Open ${target} in ${link.harness}` : `Open ${target}`}
      >
        {body}
        <span className="sr-only"> (opens its {noun})</span>
      </a>
    );
  }
  if (agent) {
    return (
      <Link
        className={cn(className, "hover:text-foreground")}
        to="/agents"
        // The default list hides ended agents; their cards are under All.
        search={agent.state === "ended" ? { state: "all" } : {}}
        hash={agentAnchor(handle)}
        title={title ? `${title} (${id})` : id}
      >
        {body}
      </Link>
    );
  }
  return (
    <span className={className} title={id}>
      {body}
    </span>
  );
}

/** A page's title block: the h1, an optional line under it, and actions on the right. */
export function PageHeader({
  title,
  sub,
  aside,
  children,
}: {
  title: ReactNode;
  sub?: ReactNode;
  aside?: ReactNode;
  /** Shown beside the title, such as the slug and tags. */
  children?: ReactNode;
}) {
  return (
    <header className="mb-5 flex flex-wrap items-start justify-between gap-x-4 gap-y-3">
      <div className="grid min-w-0 gap-1.5">
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5">
          <h1 className="text-display font-semibold tracking-[-0.015em] text-balance max-md:text-display-phone">
            {title}
          </h1>
          {children}
        </div>
        {sub && <p className="max-w-[72ch] text-sm text-muted-foreground">{sub}</p>}
      </div>
      {aside}
    </header>
  );
}

/** The breadcrumb trail above a page title; the last item is the current page. */
export function Crumbs({ children, current }: { children: ReactNode; current: ReactNode }) {
  return (
    <nav
      className="mb-3 flex flex-wrap items-center gap-1.5 text-meta text-muted-foreground [&_a]:inline-flex [&_a]:min-h-6 [&_a]:items-center [&_a]:text-muted-foreground [&_a:hover]:text-foreground"
      aria-label="Breadcrumb"
    >
      {children}
      <Icon name="chevron" className="size-3 opacity-70" />
      <span className="text-subtle-foreground" aria-current="page">
        {current}
      </span>
    </nav>
  );
}

/** A section heading (h2) with an optional count beside it. */
export function SectionTitle({
  id,
  count,
  icon,
  children,
}: {
  id: string;
  count?: number;
  icon?: ReactNode;
  children: ReactNode;
}) {
  return (
    <h2 id={id} className="mb-2.5 flex items-baseline gap-2 text-sm font-semibold">
      {icon}
      {children}
      {count !== undefined && (
        <span className="text-meta font-medium tracking-normal text-muted-foreground tabular-nums">
          {count}
        </span>
      )}
    </h2>
  );
}

const COUNT_TONE = {
  /** The total that waits on the user: the one filled count, so it is seen first. */
  solid: "bg-amber text-card",
  /** A share of that total, such as one board's asks: amber, but tinted. */
  soft: "bg-amber-soft text-amber ring-1 ring-amber/30 ring-inset",
  /** A count that only informs. */
  neutral: "bg-secondary text-subtle-foreground ring-1 ring-input ring-inset",
};

/**
 * A count in a pill, the one way the sidebar and the phone tab bar show a count. Only its
 * colour changes, with what the count asks of the user.
 */
export function Count({
  value,
  tone,
  className,
  ...props
}: { value: number; tone: keyof typeof COUNT_TONE } & Omit<ComponentProps<"span">, "children">) {
  return (
    <span
      className={cn(
        "inline-grid h-4.5 min-w-5 flex-none place-items-center rounded-full px-1.5 text-xs leading-none font-semibold tracking-normal tabular-nums",
        COUNT_TONE[tone],
        className,
      )}
      {...props}
    >
      {value}
    </span>
  );
}

/** A bordered list of rows on a card surface. */
export const listClass = "edge bg-card divide-y overflow-hidden border-y [&>li]:border-border";

/** An ask's kind as an icon and a word: actions in amber, decisions in violet. */
export function AskKind({ kind }: { kind: "action" | "decision" }) {
  return (
    <span
      className={cn(
        "inline-flex items-center gap-1.5 text-xs font-semibold whitespace-nowrap",
        kind === "action" ? "text-amber" : "text-status-review",
      )}
    >
      <Icon name={kind === "action" ? "hand" : "question"} className="size-3.5" />
      {kind === "action" ? "Action" : "Decision"}
    </span>
  );
}

/**
 * Agent text cut to two lines (or `lines`) with an ellipsis. It is a button: a click, tap,
 * Enter or Space shows the whole text, so it can be read without hovering.
 */
export function ExpandableLine({
  text,
  lines = 2,
  className,
}: {
  text: string;
  lines?: 1 | 2;
  className?: string | undefined;
}) {
  const [open, setOpen] = useState(false);
  return (
    <button
      type="button"
      className={cn(
        "block min-h-6 w-full min-w-0 cursor-pointer rounded-xs text-left text-inherit",
        open ? "whitespace-pre-wrap" : lines === 1 ? "line-clamp-1" : "line-clamp-2",
        className,
      )}
      aria-expanded={open}
      title={open ? undefined : text}
      onClick={() => setOpen(!open)}
    >
      <PlainText className="[white-space:inherit]" text={text} />
    </button>
  );
}
