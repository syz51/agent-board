import { useForm } from "@tanstack/react-form";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { getRouteApi, Link } from "@tanstack/react-router";
import { useId, useMemo } from "react";
import { api } from "@/api/client.ts";
import type { Agent, Ask, BoardChange } from "@/api/schema.ts";
import { Badge } from "@/components/ui/badge.tsx";
import { Button } from "@/components/ui/button.tsx";
import { Label } from "@/components/ui/label.tsx";
import { Textarea } from "@/components/ui/textarea.tsx";
import { cn } from "@/lib/utils.ts";
import { fetching, invalidateTags, queries } from "@/live/query.ts";
import { tags } from "@/live/refresh.ts";
import { Markdown, PlainText } from "@/text/markdown.tsx";
import {
  AbsTime,
  agentIndex,
  AskKind,
  Crumbs,
  Empty,
  listClass,
  ErrorNotice,
  Owner,
  PageHeader,
  QueryFrame,
  RelTime,
  StatusBadge,
  useAgents,
  useTitle,
  Who,
} from "@/ui/common.tsx";
import { Icon } from "@/ui/icons.tsx";
import { isHeadlessTaskAsk, SurfaceCockpitControl } from "@/ui/surface-cockpit.tsx";
import { HandoffView } from "./agents.tsx";

const asksRoute = getRouteApi("/asks");
const askRoute = getRouteApi("/asks/$id");

/** Whether the send shortcut is named ⌘ Enter, as on Apple keyboards, or Ctrl Enter. */
const MAC = typeof navigator !== "undefined" && /Mac|iP(hone|ad)/.test(navigator.platform);

const VIA: Record<string, string> = { web: "the web view", telegram: "Telegram", cli: "the CLI" };

/** The open asks, shared by the queue and the navigation badge. */
export function useOpenAsks() {
  return useQuery(queries.openAsks());
}

export function newestFirst(asks: Ask[]): Ask[] {
  return [...asks].sort(
    (a, b) => Date.parse(b.created_at) - Date.parse(a.created_at) || b.id - a.id,
  );
}

/** The first line of agent markdown without its markup, for a one-line preview. */
export function plainLine(text: string): string {
  const line = text.trim().split("\n")[0] ?? "";
  return line
    .replace(/!?\[([^\]]*)\]\([^)]*\)/g, "$1")
    .replace(/(\*\*|__|`|~~)/g, "")
    .replace(/^#+\s*/, "");
}

/**
 * Open asks one line each, newest first, each opening its ask page: on Home across boards
 * (`showBoard`), on a board page for that board. `limit` cuts the list; Needs you has them all.
 * `inFrame` drops the list's own frame, for a list inside a framed card.
 */
export function AskRows({
  asks,
  limit,
  empty,
  showBoard = false,
  inFrame = false,
}: {
  asks: Ask[];
  limit?: number;
  empty: string;
  showBoard?: boolean;
  inFrame?: boolean;
}) {
  if (asks.length === 0) {
    return <p className="text-meta text-muted-foreground">{empty}</p>;
  }
  return (
    <ul className={inFrame ? "divide-y" : listClass}>
      {newestFirst(asks)
        .slice(0, limit)
        .map((ask) => (
          <li key={ask.id}>
            {/* The left edge takes the kind's colour, as on the Needs you cards: these rows
                wait on the user, unlike the rows around them. */}
            <Link
              className={cn(
                "group/ask relative grid min-h-9 grid-cols-[96px_minmax(0,1fr)_auto] items-center gap-3.5 px-(--gutter) py-1.5 text-foreground hover:bg-muted hover:no-underline max-md:grid-cols-[auto_minmax(0,1fr)] max-md:gap-x-2.5 max-md:gap-y-0.5",
                "before:absolute before:inset-y-0 before:left-0 before:w-[3px]",
                ask.kind === "action" ? "before:bg-amber" : "before:bg-status-review",
              )}
              to="/asks/$id"
              params={{ id: String(ask.id) }}
            >
              <AskKind kind={ask.kind} />
              <span
                className="truncate font-medium max-md:col-span-2 max-md:row-start-2 max-md:line-clamp-3 max-md:whitespace-normal"
                title={plainLine(ask.question)}
              >
                {/* Tags show as code here too, as in the ask itself. */}
                <PlainText className="[white-space:inherit]" text={plainLine(ask.question)} />
              </span>
              {/* Where and when; on hover or focus, what a click does. */}
              <span className="grid text-meta whitespace-nowrap text-muted-foreground max-md:col-start-2 max-md:row-start-1">
                <span className="col-start-1 row-start-1 [@media(hover:hover)]:group-hover/ask:invisible [@media(hover:hover)]:group-focus-visible/ask:invisible">
                  {showBoard ? `${ask.board} · ` : ask.task ? `${ask.task} · ` : ""}
                  <RelTime at={ask.created_at} />
                </span>
                <span
                  className="invisible col-start-1 row-start-1 inline-flex items-center justify-end gap-1 font-medium text-link [@media(hover:hover)]:group-hover/ask:visible [@media(hover:hover)]:group-focus-visible/ask:visible"
                  aria-hidden="true"
                >
                  Answer <Icon name="arrow" className="size-3.5" />
                </span>
              </span>
            </Link>
          </li>
        ))}
    </ul>
  );
}

export function AsksScreen() {
  useTitle("Needs you");
  const board = asksRoute.useSearch().board ?? "";
  const asks = useOpenAsks();
  const agentList = useAgents().data;
  const agents = useMemo(() => agentIndex(agentList), [agentList]);

  return (
    <>
      <PageHeader
        title="Needs you"
        sub="Questions and requests from agents that wait on your answer, newest first."
        aside={
          board && (
            <Badge variant="outline" shape="tag" className="h-7 text-meta" asChild>
              <Link to="/asks" aria-label={`Remove board filter ${board}`}>
                board: {board} <span aria-hidden="true">×</span>
              </Link>
            </Badge>
          )
        }
      />
      <QueryFrame query={asks} label="Loading asks">
        {(list) => {
          const shown = newestFirst(list.filter((ask) => !board || ask.board === board));
          if (shown.length === 0) {
            return (
              <Empty title="Nothing needs you" icon="inbox">
                {board
                  ? `No open asks on ${board}.`
                  : "When an agent needs your decision or action, its ask appears here, and on Telegram if it is set up."}
              </Empty>
            );
          }
          return (
            <div className="grid gap-3">
              {shown.map((ask) => (
                <AskCard key={ask.id} ask={ask} agents={agents} />
              ))}
            </div>
          );
        }}
      </QueryFrame>
    </>
  );
}

/** `/asks/<id>`: the deep link sent with Telegram notifications. */
export function AskScreen() {
  const { id } = askRoute.useParams();
  const askId = Number(id);
  const valid = Number.isSafeInteger(askId) && askId > 0;
  // The number as read, so `/asks/012` is titled "Ask #12".
  const label = valid ? `Ask #${askId}` : `Ask #${id}`;
  const ask = useQuery({ ...queries.ask(askId), enabled: valid });
  // Once loaded, the title says what kind of ask it is, as a card in a list does.
  const kind = ask.data && (ask.data.kind === "action" ? "Action" : "Decision");
  const title = kind ? `${kind} · ${label}` : label;
  useTitle(title);
  const agentList = useAgents().data;
  const agents = useMemo(() => agentIndex(agentList), [agentList]);

  return (
    <>
      <Crumbs current={label}>
        <Link to="/asks">Needs you</Link>
      </Crumbs>
      <PageHeader title={title} />
      {valid ? (
        <QueryFrame query={ask} label="Loading ask">
          {(data) => (
            // The ask fills the content width, its prose kept to a reading measure; what it is
            // about sits in a column beside it on wide screens and below it on narrow ones.
            <div className="grid items-start gap-x-7 gap-y-6 xl:grid-cols-[minmax(0,1fr)_280px]">
              <AskCard ask={data} agents={agents} standalone />
              <AskContext ask={data} agents={agents} />
            </div>
          )}
        </QueryFrame>
      ) : (
        <Empty title={`“${id}” is not an ask number`}>Ask links look like /asks/12.</Empty>
      )}
    </>
  );
}

/** Beside a single ask: the task it is about and the asking agent's handoff. */
function AskContext({ ask, agents }: { ask: Ask; agents: Map<string, Agent> }) {
  const heading = "text-xs font-semibold text-subtle-foreground";
  const part = "grid content-start gap-2 px-3.5 py-3";
  // One card, its sections split by a rule: stacked beside the ask on wide screens, side by
  // side below it on medium ones.
  return (
    <aside
      className="grid content-start divide-y overflow-hidden rounded-lg border bg-card sm:grid-cols-2 sm:divide-x sm:divide-y-0 xl:grid-cols-1 xl:divide-x-0 xl:divide-y"
      aria-label="About this ask"
    >
      {ask.task && (
        <section className={part}>
          <h2 className={heading}>Task</h2>
          <AskTask id={ask.task} agents={agents} />
        </section>
      )}
      <section className={part}>
        <h2 className={heading}>Asked by</h2>
        <Who id={ask.agent} agents={agents} withTitle />
        {/* As on the agents page, an ended agent's handoff is history, not context. */}
        {agents.get(ask.agent)?.state !== "ended" && <HandoffView agentId={ask.agent} stacked />}
      </section>
    </aside>
  );
}

function AskTask({ id, agents }: { id: string; agents: Map<string, Agent> }) {
  const detail = useQuery(queries.task(id));
  if (detail.error && detail.data === undefined) {
    return <ErrorNotice error={detail.error} retry={() => void detail.refetch()} compact />;
  }
  if (detail.data === undefined) {
    return <p className="text-meta text-muted-foreground">Loading task…</p>;
  }
  const { task } = detail.data;
  return (
    <div className="grid gap-2">
      <Link
        className="line-clamp-2 text-sm font-medium [overflow-wrap:anywhere] text-foreground"
        to="/tasks/$id"
        params={{ id }}
        title={task.title}
      >
        <PlainText className="whitespace-normal" text={task.title} />
      </Link>
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5 text-meta">
        <StatusBadge status={task.status} ready={task.ready} />
        <span className="ident text-muted-foreground">{id}</span>
        <Owner task={task} agents={agents} />
      </div>
    </div>
  );
}

function boardChangeParts(change: BoardChange): string[] {
  const parts: string[] = [];
  if (change.parallel_tasks !== null) parts.push(`parallel_tasks=${change.parallel_tasks}`);
  if (change.usage_stop_at !== null) parts.push(`usage_stop_at=${change.usage_stop_at}`);
  if (change.temporary !== null) parts.push(`temporary=${String(change.temporary)}`);
  if (change.reserve_exempt !== null) {
    parts.push(`reserve_exempt=${String(change.reserve_exempt)}`);
  }
  return parts;
}

function AskChangeSummary({ ask }: { ask: Ask }) {
  const { change, task_change: taskChange } = ask;
  if (!change && !taskChange) return null;

  const isOpen = ask.status === "open";
  const settings = change ? boardChangeParts(change) : [];
  const reason = taskChange?.reason?.trim() ? taskChange.reason : null;

  return (
    <section
      aria-label="Attached server action"
      className={cn(
        "grid gap-1 rounded-md border px-3 py-2 text-meta",
        isOpen ? "border-warn-border bg-warn-soft" : "border-border bg-muted",
      )}
    >
      <p
        className={cn(
          "inline-flex items-center gap-1.5 font-semibold",
          isOpen ? "text-warn" : "text-subtle-foreground",
        )}
      >
        <Icon name="bolt" className="size-3.5" />
        {isOpen ? "Option 1 applies on the server" : "Attached server action"}
      </p>
      {change && (
        <p className="[overflow-wrap:anywhere] text-foreground">
          Board <span className="ident">{ask.board}</span>:{" "}
          {settings.length > 0 ? (
            <code className="font-mono text-xs">{settings.join(", ")}</code>
          ) : (
            <span>board settings update</span>
          )}
          {change.until && (
            <>
              {" "}
              until <AbsTime at={change.until} />
            </>
          )}
        </p>
      )}
      {taskChange && (
        <div className="grid gap-1 text-foreground">
          <p className="[overflow-wrap:anywhere]">
            {taskChange.drop ? "Drop task" : "Update task"}{" "}
            {ask.task ? (
              <span className="ident">{ask.task}</span>
            ) : (
              <span className="text-muted-foreground">(unspecified)</span>
            )}
          </p>
          {reason && (
            <p className="[overflow-wrap:anywhere] text-subtle-foreground">
              <span className="font-medium text-muted-foreground">Reason: </span>
              <PlainText text={reason} />
            </p>
          )}
        </div>
      )}
    </section>
  );
}

export function AskCard({
  ask,
  agents,
  standalone,
}: {
  ask: Ask;
  agents: Map<string, Agent>;
  standalone?: boolean;
}) {
  return (
    <article
      className={cn(
        "relative grid gap-2.5 overflow-hidden rounded-lg border bg-card px-4 pt-3 pb-3.5",
        "before:absolute before:inset-y-0 before:left-0 before:w-[3px]",
        ask.status !== "open"
          ? "before:bg-input"
          : ask.kind === "action"
            ? "before:bg-amber"
            : "before:bg-status-review",
      )}
      data-status={ask.status}
    >
      <header className="flex flex-wrap items-center gap-x-3.5 gap-y-1.5 text-meta">
        {/* On its own page the ask's kind and number are the page title. */}
        {!standalone && <AskKind kind={ask.kind} />}
        {!standalone && (
          <h2 className="text-meta font-semibold">
            <Link className="text-foreground" to="/asks/$id" params={{ id: String(ask.id) }}>
              Ask #{ask.id}
            </Link>
          </h2>
        )}
        <span className="inline-flex items-center gap-2">
          <Who id={ask.agent} agents={agents} />
          <span className="text-muted-foreground">
            <RelTime at={ask.created_at} />
          </span>
        </span>
        <span className="inline-flex items-center gap-1 sm:ml-auto">
          <Link to="/boards/$slug" params={{ slug: ask.board }}>
            {ask.board}
          </Link>
          {ask.task && (
            <>
              <Icon name="chevron" className="size-3 text-muted-foreground" />
              <Link to="/tasks/$id" params={{ id: ask.task }}>
                <span className="ident">{ask.task}</span>
              </Link>
            </>
          )}
        </span>
      </header>
      {/* The question runs the card's width, as the answer controls below it do. */}
      <div className="text-sm leading-normal text-foreground">
        <Markdown text={ask.question} />
      </div>
      <AskChangeSummary ask={ask} />
      {ask.task && isHeadlessTaskAsk(ask, agents) && (
        <div className="border-t pt-2.5">
          <SurfaceCockpitControl taskId={ask.task} board={ask.board} askId={ask.id} />
        </div>
      )}
      {ask.status === "open" && <AnswerForm ask={ask} />}
      {ask.status === "answered" && (
        <div className="grid gap-1 rounded-sm bg-status-ready-soft px-3.5 py-3">
          <p className="text-meta font-semibold text-status-ready">
            Answered{ask.answered_via ? ` via ${VIA[ask.answered_via] ?? ask.answered_via}` : ""}
            {ask.answered_at && (
              <>
                {" "}
                · <RelTime at={ask.answered_at} />
              </>
            )}
          </p>
          <p className="whitespace-pre-wrap">{ask.answer}</p>
        </div>
      )}
      {ask.status === "withdrawn" && (
        <p className="text-muted-foreground">The agent withdrew this ask.</p>
      )}
    </article>
  );
}

/** The answer an ask's form sends: written text wins over a chosen option. */
export function answerOf(value: { choice: string; text: string }): string {
  return value.text.trim() || value.choice;
}

export function AnswerForm({ ask }: { ask: Ask }) {
  const id = useId();
  const client = useQueryClient();
  const mutation = useMutation({
    mutationFn: fetching((answer: string) => api.answerAsk(ask.id, answer)),
    onSuccess: () =>
      invalidateTags(client, [
        tags.asks,
        tags.boards,
        tags.tasks,
        tags.board(ask.board),
        ...(ask.task ? [tags.task(ask.task)] : []),
      ]),
  });
  const missingText =
    ask.options.length > 0 ? "Choose an answer or write your own first." : "Write an answer first.";
  const form = useForm({
    defaultValues: { choice: "", text: "" },
    validators: {
      // Set when Send is pressed with nothing chosen or written; any change clears it.
      onSubmit: ({ value }) => (answerOf(value) ? undefined : missingText),
    },
    listeners: {
      onChange: ({ formApi }) => {
        if (formApi.state.errorMap.onSubmit) formApi.setErrorMap({ onSubmit: undefined });
      },
    },
    onSubmit: ({ value }) => mutation.mutateAsync(answerOf(value)).catch(() => undefined),
    onSubmitInvalid: () => document.getElementById(`${id}-text`)?.focus(),
  });

  return (
    <form
      className="grid gap-2.5 border-t pt-3"
      noValidate
      onSubmit={(event) => {
        event.preventDefault();
        // The form's state, not this render's: a second Enter can come before the re-render.
        if (!form.state.isSubmitting) void form.handleSubmit();
      }}
    >
      <form.Subscribe
        selector={(state) => ({
          values: state.values,
          missing: state.errorMap.onSubmit,
        })}
      >
        {({ values, missing }) => {
          const answer = answerOf(values);
          return (
            <>
              {ask.options.length > 0 && (
                <fieldset className="m-0 grid gap-1.5 border-0 p-0">
                  <legend className="mb-1.5 p-0 text-meta font-medium text-subtle-foreground">
                    Choose an answer
                  </legend>
                  <div className="grid gap-1.5">
                    {ask.options.map((option, index) => (
                      <Label
                        key={index}
                        className="flex min-h-7.5 cursor-pointer items-center gap-2.5 rounded-md border border-input bg-card px-3 py-1 text-sm leading-normal font-normal hover:bg-muted has-checked:border-signal has-checked:bg-primary-soft has-focus-visible:outline-2 has-focus-visible:outline-offset-2 has-focus-visible:outline-ring [&_input]:outline-none"
                      >
                        <input
                          type="radio"
                          name={`${id}-choice`}
                          className="m-0 size-4 flex-none cursor-pointer accent-primary"
                          value={option}
                          // Written text replaces the choice, so no option shows chosen then.
                          checked={!values.text.trim() && values.choice === option}
                          onChange={() => {
                            form.setFieldValue("choice", option);
                            form.setFieldValue("text", "");
                          }}
                        />
                        <PlainText text={option} />
                        {index === 0 && (
                          // Neutral, so it reads apart from the violet of a decision.
                          <Badge variant="outline" shape="tag" className="gap-1">
                            <Icon name="check" className="size-3" />
                            Recommended
                          </Badge>
                        )}
                      </Label>
                    ))}
                  </div>
                </fieldset>
              )}
              <form.Field name="text">
                {(field) => (
                  <div className="grid gap-1.5">
                    <Label
                      htmlFor={`${id}-text`}
                      className="text-meta font-medium text-subtle-foreground"
                    >
                      {ask.options.length > 0 ? "Or write your own answer" : "Your answer"}
                    </Label>
                    <Textarea
                      id={`${id}-text`}
                      rows={2}
                      // Two lines, so it reads as room to write; it grows with the text.
                      className="field-sizing-content max-h-60 min-h-15 resize-none bg-card py-1.75 text-sm dark:bg-card"
                      value={field.state.value}
                      aria-invalid={missing ? true : undefined}
                      aria-describedby={missing ? `${id}-missing` : undefined}
                      aria-keyshortcuts="Meta+Enter Control+Enter"
                      onChange={(event) => field.handleChange(event.currentTarget.value)}
                      onPaste={(event) => {
                        // Insert the text the paste event carries. Left to itself, Chrome
                        // reads the clipboard again after the event; dictation apps such as
                        // Wispr Flow paste with a synthetic ⌘V and then restore the clipboard,
                        // so that second read can drop the dictated text or insert old text.
                        const text = event.clipboardData.getData("text/plain");
                        if (!text) return;
                        event.preventDefault();
                        // insertText keeps native undo and fires the input event onChange reads.
                        if (document.execCommand("insertText", false, text)) return;
                        const area = event.currentTarget;
                        area.setRangeText(text, area.selectionStart, area.selectionEnd, "end");
                        field.handleChange(area.value);
                      }}
                      onKeyDown={(event) => {
                        // Enter adds a line; with Cmd or Ctrl it sends, as in chat and mail.
                        if (event.key !== "Enter" || !(event.metaKey || event.ctrlKey)) return;
                        event.preventDefault();
                        event.currentTarget.form?.requestSubmit();
                      }}
                    />
                  </div>
                )}
              </form.Field>
              {missing && (
                <p id={`${id}-missing`} className="text-meta font-medium text-error" role="alert">
                  {missing}
                </p>
              )}
              {mutation.error && <ErrorNotice error={mutation.error} compact />}
              {/* Send closes the whole answer group, so it plainly sends a choice or the text.
                  It sits at the left, under the field, where the eye ends after typing. */}
              <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
                {/* The page's main action; a press with nothing chosen says what is missing. */}
                <Button type="submit" disabled={mutation.isPending}>
                  {mutation.isPending ? "Sending…" : "Send answer"}
                </Button>
                {answer && !mutation.isPending ? (
                  <span className="line-clamp-2 min-w-0 flex-1 text-meta [overflow-wrap:anywhere] text-muted-foreground">
                    Sends “<PlainText className="whitespace-normal" text={answer} />”
                  </span>
                ) : (
                  <span
                    className="text-meta text-muted-foreground max-md:hidden"
                    aria-hidden="true"
                  >
                    or <kbd className="font-sans">{MAC ? "⌘" : "Ctrl"}&nbsp;Enter</kbd> in the field
                  </span>
                )}
              </div>
            </>
          );
        }}
      </form.Subscribe>
    </form>
  );
}
