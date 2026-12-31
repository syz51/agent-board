import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { getRouteApi, Link } from "@tanstack/react-router";
import { type ReactNode, useMemo, useState } from "react";
import { type ApiFailure, api, type UpdateTaskPatch } from "@/api/client.ts";
import type {
  Agent,
  BoardEvent,
  ChildTask,
  Evidence,
  Feedback,
  Priority,
  Task,
  TaskDetail,
} from "@/api/schema.ts";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert.tsx";
import { Badge } from "@/components/ui/badge.tsx";
import { Button } from "@/components/ui/button.tsx";
import { NativeSelect, NativeSelectOption } from "@/components/ui/native-select.tsx";
import { boardOfTask } from "@/lib/ids.ts";
import { cn } from "@/lib/utils.ts";
import { fetching, invalidateTags, queries } from "@/live/query.ts";
import { tags } from "@/live/refresh.ts";
import { Markdown, PlainText, SafeLink, safeHref } from "@/text/markdown.tsx";
import {
  AbsTime,
  agentIndex,
  BLOCKERS_CLOSED,
  Crumbs,
  Empty,
  ErrorNotice,
  Owner,
  PriorityBadge,
  QueryFrame,
  RelTime,
  SectionTitle,
  StatusBadge,
  useAgents,
  useTasksById,
  useTitle,
  Who,
} from "@/ui/common.tsx";
import { Icon, StatusIcon, statusKey } from "@/ui/icons.tsx";
import { SurfaceCockpitControl } from "@/ui/surface-cockpit.tsx";
import { StatusTally, taskTally } from "@/ui/tally.tsx";
import {
  buildPinTopOrder,
  EffectivePriorityBadge,
  ExpeditedBadge,
  formatShortRepo,
  InlineDropForm,
  PriorityQuickPicker,
  RankPill,
  RepoBadge,
  reportCountOf,
  TaskSignalBadges,
} from "@/ui/task-signals.tsx";
import { AskCard, newestFirst } from "./asks.tsx";
import { EventLine, Timeline } from "./events.tsx";

const route = getRouteApi("/tasks/$id");

export function TaskScreen() {
  const { id } = route.useParams();
  const board = boardOfTask(id);
  const detail = useQuery(queries.task(id));
  const agentList = useAgents().data;
  const agents = useMemo(() => agentIndex(agentList), [agentList]);
  // The crumb names the board as its page does, from the list the sidebar already holds.
  const slug = detail.data?.task.board ?? board;
  // Titles and statuses of blockers, subtasks and the parent (shared with the board screen).
  const boardTasks = useQuery(queries.boardTasks(slug));
  const boardTasksById = useMemo(
    () => new Map((boardTasks.data ?? []).map((task) => [task.id, task])),
    [boardTasks.data],
  );
  // Fetch related tasks not present on this board (cross-board blockers/blocks/parent/feedback,
  // or same-board tasks omitted from the capped/non-icebox board list).
  const missingRelatedIds = useMemo(() => {
    if (!detail.data) return [];
    const { task, blocks } = detail.data;
    const candidates = new Set<string>();
    if (task.parent) candidates.add(task.parent);
    for (const blockerId of task.blockers) candidates.add(blockerId);
    for (const blockedId of blocks) candidates.add(blockedId);
    if (task.feedback?.resolution?.task) candidates.add(task.feedback.resolution.task);
    if (task.feedback?.recurs) candidates.add(task.feedback.recurs);
    candidates.delete(task.id);
    const missing: string[] = [];
    for (const refId of candidates) {
      if (boardTasksById.has(refId)) continue;
      if (boardOfTask(refId) !== slug || boardTasks.data !== undefined) {
        missing.push(refId);
      }
    }
    return missing;
  }, [detail.data, boardTasksById, boardTasks.data, slug]);
  const externalRelated = useTasksById(missingRelatedIds);
  const related = useMemo(() => {
    if (externalRelated.size === 0) return boardTasksById;
    const map = new Map(boardTasksById);
    for (const [taskId, task] of externalRelated) map.set(taskId, task);
    return map;
  }, [boardTasksById, externalRelated]);
  useTitle(detail.data ? `${detail.data.task.id} ${detail.data.task.title}` : id);
  const boardInfo = useQuery(queries.boards()).data?.find((item) => item.slug === slug);
  const boardTitle = boardInfo?.title;
  const boardRepos = boardInfo?.repos ?? [];

  return (
    <>
      <Crumbs current={id}>
        <Link to="/">Home</Link>
        <Icon name="chevron" className="size-3 opacity-70" />
        <Link to="/boards/$slug" params={{ slug }}>
          <PlainText className="whitespace-normal" text={boardTitle ?? slug} />
        </Link>
      </Crumbs>
      <QueryFrame query={detail} label="Loading task">
        {(data) => (
          <TaskView
            detail={data}
            agents={agents}
            related={related}
            boardTasks={boardTasks.data}
            boardRepos={boardRepos}
          />
        )}
      </QueryFrame>
    </>
  );
}

/** A task section: heading, optional count, then its content. */
function Section({
  id,
  title,
  count,
  icon,
  first,
  children,
}: {
  id: string;
  title: string;
  count?: number;
  icon?: ReactNode;
  first?: boolean;
  children: ReactNode;
}) {
  return (
    <section className={first ? undefined : "mt-7"} aria-labelledby={id}>
      <SectionTitle
        id={id}
        {...(count === undefined ? {} : { count })}
        {...(icon === undefined ? {} : { icon })}
      >
        {title}
      </SectionTitle>
      {children}
    </section>
  );
}

function Muted({ children }: { children: ReactNode }) {
  return <p className="text-muted-foreground">{children}</p>;
}

/** Facts as a two-column list: label, then value. */
function Facts({ className, children }: { className?: string; children: ReactNode }) {
  return (
    <dl
      className={cn(
        "m-0 grid [&_dd]:m-0 [&_dd]:flex [&_dd]:min-w-0 [&_dd]:flex-wrap [&_dd]:items-center [&_dd]:gap-x-2 [&_dd]:gap-y-1 [&_dt]:text-meta [&_dt]:text-muted-foreground [&>div]:grid [&>div]:items-baseline [&>div]:gap-2.5",
        className,
      )}
    >
      {children}
    </dl>
  );
}

function TaskView({
  detail,
  agents,
  related,
  boardTasks,
  boardRepos,
}: {
  detail: TaskDetail;
  agents: Map<string, Agent>;
  related: Map<string, Task>;
  boardTasks: Task[] | undefined;
  boardRepos: readonly string[];
}) {
  const { task } = detail;
  const queryClient = useQueryClient();
  const [dropping, setDropping] = useState(false);
  const [actionError, setActionError] = useState<ApiFailure | null>(null);

  const updateMutation = useMutation<Task, ApiFailure, Omit<UpdateTaskPatch, "version">>({
    mutationFn: fetching((patch: Omit<UpdateTaskPatch, "version">) =>
      api.updateTask(task.id, { version: task.version, ...patch }),
    ),
    onMutate() {
      setActionError(null);
    },
    onSuccess(updated) {
      setDropping(false);
      queryClient.setQueryData<TaskDetail>(queries.task(task.id).queryKey, (prev) =>
        prev ? { ...prev, task: updated } : prev,
      );
    },
    onError(error) {
      setActionError(error);
    },
    onSettled() {
      void invalidateTags(queryClient, [
        tags.task(task.id),
        tags.board(task.board),
        tags.boards,
        tags.tasks,
      ]);
    },
  });

  const pinMutation = useMutation<{ tasks: Task[] } | Task, ApiFailure, void>({
    mutationFn: fetching(async () => {
      const list =
        boardTasks && boardTasks.length > 0
          ? boardTasks
          : await queryClient
              .ensureQueryData(queries.boardTasks(task.board))
              .catch(() => undefined);
      if (list && list.length > 0) {
        return api.rankBoardTasks(task.board, buildPinTopOrder(task, list), false);
      }
      return api.updateTask(task.id, { version: task.version, rank: 1 });
    }),
    onMutate() {
      setActionError(null);
    },
    onError(error) {
      setActionError(error);
    },
    onSettled() {
      void invalidateTags(queryClient, [tags.task(task.id), tags.board(task.board), tags.boards]);
    },
  });

  const busy = updateMutation.isPending || pinMutation.isPending;
  const isOpen = task.status === "open";
  const isClosed = task.status === "done" || task.status === "dropped";
  const isCooled = task.cooled_at !== null;
  const reports = reportCountOf(task);
  const inheritedPriority =
    task.effective_priority !== null && task.effective_priority !== task.priority;
  const knownSize = task.size !== null && task.size !== "unknown" ? task.size : null;
  const isMultiRepo = boardRepos.length > 1;
  const showRepo = task.repo !== null || isMultiRepo;
  const canEditRepo = !isClosed && isMultiRepo;
  const repoOptions = useMemo(() => {
    if (!task.repo || boardRepos.includes(task.repo)) return boardRepos;
    return [task.repo, ...boardRepos];
  }, [boardRepos, task.repo]);

  const acceptance = task.acceptance
    .split("\n")
    .map((line) => line.trim())
    .filter(Boolean);
  const summary = task.status === "done" ? task.summary : undefined;
  const openAsks = useMemo(
    () => newestFirst(detail.asks.filter((ask) => ask.status === "open")),
    [detail.asks],
  );
  const closedAsks = useMemo(
    () => newestFirst(detail.asks.filter((ask) => ask.status !== "open")),
    [detail.asks],
  );
  const hasOpenAsks = openAsks.length > 0;

  return (
    <article>
      <header className="mb-6">
        {task.parent && <ParentLine id={task.parent} related={related} />}
        <h1 className="max-w-[40ch] text-headline font-semibold tracking-[-0.015em] text-balance max-md:text-display-phone">
          <PlainText text={task.title} />
        </h1>
        {/* On narrow screens the properties follow the description; this line keeps the essentials on top. */}
        <p className="mt-3 flex flex-wrap items-center gap-x-3 gap-y-2 text-meta lg:hidden">
          <StatusBadge status={task.status} ready={task.ready} />
          <PriorityBadge priority={task.priority} />
          <TaskSignalBadges task={task} />
          {task.repo && <RepoBadge repo={task.repo} />}
          <Owner task={task} agents={agents} />
        </p>
        {task.blockers_closed && (
          <p className="mt-1.5 text-meta text-amber lg:hidden">{BLOCKERS_CLOSED}</p>
        )}
        {/* The links to other tasks are far down there too; this says they exist. */}
        {(task.blockers.length > 0 || detail.child_tasks.length > 0) && (
          <p className="mt-1.5 flex flex-wrap items-center gap-x-3 text-meta text-muted-foreground lg:hidden">
            {task.blockers.length > 0 && (
              <a
                className="inline-flex min-h-6 items-center gap-1 text-muted-foreground"
                href={`#${linksId("Blocked by")}`}
              >
                <Icon name="link" className="size-3.5" />
                Blocked by <span className="ident">{task.blockers.join(", ")}</span>
              </a>
            )}
            {detail.child_tasks.length > 0 && (
              <a
                className="inline-flex min-h-6 items-center text-muted-foreground"
                href="#task-subtasks"
              >
                {detail.child_tasks.length}{" "}
                {detail.child_tasks.length === 1 ? "subtask" : "subtasks"}
              </a>
            )}
          </p>
        )}
      </header>

      <div className="grid gap-7 lg:grid-cols-[minmax(0,1fr)_280px] lg:items-start lg:gap-8">
        <aside
          className="order-2 grid gap-5 max-lg:border-t max-lg:pt-5 lg:sticky lg:top-6 lg:border-l lg:pl-6"
          aria-label="Properties"
        >
          <Facts className="gap-3 text-meta [&>div]:grid-cols-[76px_minmax(0,1fr)] max-[520px]:[&>div]:grid-cols-[96px_minmax(0,1fr)]">
            <div>
              <dt>Status</dt>
              <dd>
                <StatusBadge status={task.status} ready={task.ready} />
                {task.blockers_closed ? (
                  <span className="text-amber">
                    {BLOCKERS_CLOSED}: clear the blockers or drop the task
                  </span>
                ) : (
                  task.status === "open" &&
                  !task.ready &&
                  task.blockers.length > 0 && (
                    <span className="text-muted-foreground">waiting on blockers</span>
                  )
                )}
              </dd>
            </div>
            <div>
              <dt>Priority</dt>
              <dd>
                {isClosed ? (
                  <PriorityBadge priority={task.priority} />
                ) : (
                  <PriorityQuickPicker
                    taskId={task.id}
                    value={task.priority}
                    disabled={busy}
                    onSelect={(priority: Priority) => updateMutation.mutate({ priority })}
                  />
                )}
                {inheritedPriority && task.effective_priority && (
                  <EffectivePriorityBadge effective={task.effective_priority} own={task.priority} />
                )}
              </dd>
            </div>
            {(task.rank !== null || (isOpen && !isCooled)) && (
              <div>
                <dt>Rank</dt>
                <dd>
                  {task.rank !== null ? (
                    <RankPill rank={task.rank} priority={task.priority} />
                  ) : (
                    <span className="text-muted-foreground">Unranked</span>
                  )}
                  {isOpen && !isCooled && task.rank !== 1 && (
                    <Button
                      type="button"
                      variant="outline"
                      size="xs"
                      disabled={busy}
                      aria-label={`Pin ${task.id} to #1`}
                      onClick={() => pinMutation.mutate()}
                    >
                      <Icon name="pinTop" className="size-3" />
                      Pin #1
                    </Button>
                  )}
                </dd>
              </div>
            )}
            {showRepo && (
              <div>
                <dt>Repo</dt>
                <dd>
                  {canEditRepo ? (
                    <NativeSelect
                      size="sm"
                      aria-label={`Target repo for ${task.id}`}
                      title={task.repo ?? "Auto (inferred)"}
                      wrapperClassName="w-full min-w-0"
                      className="h-7 px-2.5 pr-8 font-mono text-xs"
                      disabled={busy}
                      value={task.repo ?? ""}
                      onChange={(event) => {
                        const next = event.currentTarget.value || null;
                        if (next !== task.repo) updateMutation.mutate({ repo: next });
                      }}
                    >
                      <NativeSelectOption value="">Auto (inferred)</NativeSelectOption>
                      {repoOptions.map((repo) => (
                        <NativeSelectOption key={repo} value={repo}>
                          {formatShortRepo(repo)}
                        </NativeSelectOption>
                      ))}
                    </NativeSelect>
                  ) : task.repo ? (
                    <span className="ident min-w-0 truncate" title={task.repo} data-field="repo">
                      {formatShortRepo(task.repo)}
                    </span>
                  ) : (
                    <span className="text-muted-foreground" data-field="repo">
                      Auto (inferred)
                    </span>
                  )}
                </dd>
              </div>
            )}
            {task.requires.length > 0 && (
              <div>
                <dt>Requires</dt>
                <dd data-field="requires">
                  {task.requires.map((capability, index) => (
                    <Badge
                      key={`${index}-${capability}`}
                      variant="secondary"
                      shape="tag"
                      className="max-w-full font-mono"
                      data-badge="requires"
                      title={`Runner capability required: ${capability}`}
                    >
                      <span className="truncate">{capability}</span>
                    </Badge>
                  ))}
                </dd>
              </div>
            )}
            {task.origin && (
              <div>
                <dt>Origin</dt>
                <dd>
                  {task.origin === "user" ? (
                    <Badge variant="accent" shape="tag" data-badge="origin">
                      User
                    </Badge>
                  ) : (
                    <span className="capitalize">{task.origin}</span>
                  )}
                </dd>
              </div>
            )}
            {knownSize && (
              <div>
                <dt>Size</dt>
                <dd>
                  <Badge variant="outline" shape="tag" className="font-mono uppercase">
                    {knownSize.toUpperCase()}
                  </Badge>
                </dd>
              </div>
            )}
            {reports > 0 && (
              <div>
                <dt>Reports</dt>
                <dd>
                  <Badge
                    variant={reports >= 3 ? "warn" : "outline"}
                    shape="tag"
                    className="tabular-nums"
                  >
                    {reports} {reports === 1 ? "report" : "reports"}
                  </Badge>
                </dd>
              </div>
            )}
            {task.expedited && (
              <div>
                <dt>Pace</dt>
                <dd>
                  <ExpeditedBadge />
                </dd>
              </div>
            )}
            {task.cooled_at && (
              <div>
                <dt>Icebox</dt>
                <dd>
                  <Badge variant="outline" shape="tag" className="text-muted-foreground">
                    <Icon name="icebox" className="size-3" />
                    Cooled <RelTime at={task.cooled_at} />
                  </Badge>
                </dd>
              </div>
            )}
            <div>
              <dt>Owner</dt>
              <dd>
                <Owner task={task} agents={agents} withTitle />
              </dd>
            </div>
            <div>
              <dt>Autopilot</dt>
              <dd>
                {task.auto
                  ? "May start without you"
                  : task.proposal
                    ? "Proposal: waits for an agent's review"
                    : "Needs you to start"}
              </dd>
            </div>
            {task.ready_at && (
              <div>
                <dt>Ready</dt>
                <dd>
                  <RelTime at={task.ready_at} />
                </dd>
              </div>
            )}
            {task.not_before && (
              <div>
                <dt>Not before</dt>
                <dd>
                  <AbsTime at={task.not_before} />
                </dd>
              </div>
            )}
            {task.wait_for_device && (
              <div>
                <dt>Waits for device</dt>
                <dd data-field="wait_for_device">
                  <span className="ident min-w-0 truncate" title={task.wait_for_device}>
                    <PlainText text={task.wait_for_device} />
                  </span>
                </dd>
              </div>
            )}
            <div>
              <dt>Created</dt>
              <dd>
                <RelTime at={task.created_at} /> by <Who id={task.created_by} agents={agents} />
              </dd>
            </div>
            <div>
              <dt>Updated</dt>
              <dd>
                <RelTime at={task.updated_at} />
              </dd>
            </div>
          </Facts>

          {!isClosed && (
            <div className="grid gap-2.5 border-t pt-4" data-slot="task-actions">
              {actionError && <ErrorNotice error={actionError} compact />}
              <SurfaceCockpitControl taskId={task.id} board={task.board} compact />
              {isOpen && task.proposal && (
                <div className="flex flex-wrap items-center gap-2">
                  <Button
                    type="button"
                    variant="default"
                    size="xs"
                    disabled={busy}
                    title="Accept proposal for autopilot"
                    onClick={() => updateMutation.mutate({ auto: true })}
                  >
                    <Icon name="check" className="size-3.5" />
                    Accept
                  </Button>
                  <Button
                    type="button"
                    variant="outline"
                    size="xs"
                    disabled={busy}
                    title="Accept proposal as manual work (stays off autopilot)"
                    onClick={() => updateMutation.mutate({ proposal: false })}
                  >
                    Accept (manual)
                  </Button>
                </div>
              )}
              <div className="flex flex-wrap items-center gap-2">
                <Button
                  type="button"
                  variant={task.expedited ? "secondary" : "outline"}
                  size="xs"
                  disabled={busy}
                  aria-pressed={task.expedited}
                  onClick={() => updateMutation.mutate({ expedited: !task.expedited })}
                >
                  <Icon name="bolt" className="size-3.5" />
                  {task.expedited ? "Clear expedite" : "Expedite"}
                </Button>
                {task.wait_for_device && (
                  <Button
                    type="button"
                    variant="secondary"
                    size="xs"
                    disabled={busy}
                    title={`Stop waiting for ${task.wait_for_device} to come online`}
                    onClick={() => updateMutation.mutate({ wait_for_device: null })}
                  >
                    <Icon name="fleet" className="size-3.5" />
                    Clear device wait
                  </Button>
                )}
                {isOpen && (
                  <Button
                    type="button"
                    variant={isCooled ? "secondary" : "outline"}
                    size="xs"
                    disabled={busy}
                    onClick={() => updateMutation.mutate({ cooled: !isCooled })}
                  >
                    <Icon name={isCooled ? "revive" : "icebox"} className="size-3.5" />
                    {isCooled ? "Revive from Icebox" : "Move to Icebox"}
                  </Button>
                )}
                {!dropping && (
                  <Button
                    type="button"
                    variant="ghost"
                    size="xs"
                    disabled={busy}
                    className="text-muted-foreground hover:text-destructive"
                    onClick={() => setDropping(true)}
                  >
                    Drop task
                  </Button>
                )}
              </div>
              {dropping && (
                <InlineDropForm
                  taskId={task.id}
                  pending={busy}
                  onConfirm={(reason) => updateMutation.mutate({ status: "dropped", reason })}
                  onCancel={() => setDropping(false)}
                />
              )}
            </div>
          )}

          <TaskLinks title="Blocked by" ids={task.blockers} related={related} />
          <TaskLinks title="Blocks" ids={detail.blocks} related={related} />
        </aside>

        <div className="min-w-0">
          {task.blocked_reason && (
            <Alert variant="warn" className="mb-5 px-4.5 py-4">
              <AlertTitle className="text-sm font-semibold">Blocked</AlertTitle>
              <AlertDescription className="text-warn">
                <p>
                  <PlainText text={task.blocked_reason} />
                </p>
              </AlertDescription>
            </Alert>
          )}

          {hasOpenAsks && (
            <Section
              id="task-open-asks"
              title="Waiting on you"
              count={openAsks.length}
              icon={<Icon name="inbox" className="size-3.5 self-center text-amber" />}
              first
            >
              <div className="grid gap-3">
                {openAsks.map((ask) => (
                  <AskCard key={ask.id} ask={ask} agents={agents} />
                ))}
              </div>
            </Section>
          )}

          {task.feedback && (
            <FeedbackFacts
              feedback={task.feedback}
              agents={agents}
              related={related}
              first={!hasOpenAsks}
            />
          )}

          {summary && (
            <Section id="task-summary" title="Summary" first={!hasOpenAsks && !task.feedback}>
              <div className="max-w-[100ch] leading-relaxed">
                <Markdown text={summary} />
              </div>
            </Section>
          )}

          <Section
            id="task-description"
            title="Description"
            first={!hasOpenAsks && !summary && !task.feedback}
          >
            {task.body.trim() ? (
              <div className="max-w-[100ch] leading-relaxed">
                <Markdown text={task.body} />
              </div>
            ) : (
              <Muted>No description.</Muted>
            )}
          </Section>

          {detail.child_tasks.length > 0 && <Subtasks detail={detail} agents={agents} />}

          <Section id="task-acceptance" title="Acceptance" count={acceptance.length}>
            {acceptance.length > 0 ? (
              <ol className="divide-y overflow-hidden rounded-lg border">
                {acceptance.map((line, index) => (
                  <li key={index} className="flex gap-3 px-3.5 py-2.5">
                    <span
                      className="mt-px grid size-5 flex-none place-items-center rounded-full bg-secondary text-2xs font-semibold text-subtle-foreground tabular-nums"
                      aria-hidden="true"
                    >
                      {index + 1}
                    </span>
                    <PlainText text={line} />
                  </li>
                ))}
              </ol>
            ) : (
              <Muted>No acceptance checks written.</Muted>
            )}
          </Section>

          <Section id="task-evidence" title="Evidence" count={detail.evidence.length}>
            {detail.evidence.length > 0 ? (
              <ul className="divide-y overflow-hidden rounded-lg border bg-card shadow-raise">
                {detail.evidence.map((item, index) => (
                  <EvidenceItem key={index} item={item} agents={agents} />
                ))}
              </ul>
            ) : (
              <Muted>None yet. Done requires a check, commit, PR or artifact.</Muted>
            )}
          </Section>

          <Section id="task-notes" title="Notes" count={detail.notes.length}>
            {detail.notes.length > 0 ? (
              <ul className="grid gap-2.5">
                {detail.notes.map((note) => (
                  <li key={note.id} className="grid gap-1.5 rounded-lg border bg-card px-3.5 py-3">
                    <div className="flex flex-wrap items-center gap-2 text-meta">
                      <Who id={note.agent} agents={agents} />
                      <Badge
                        variant={
                          note.kind === "decision"
                            ? "review"
                            : note.kind === "finding"
                              ? "doing"
                              : "outline"
                        }
                        shape="tag"
                      >
                        {note.kind}
                      </Badge>
                      <span className="text-muted-foreground">
                        <RelTime at={note.at} />
                      </span>
                    </div>
                    <div className="max-w-[100ch]">
                      <Markdown text={note.text} />
                    </div>
                  </li>
                ))}
              </ul>
            ) : (
              <Muted>No notes.</Muted>
            )}
          </Section>

          {closedAsks.length > 0 && (
            <Section
              id="task-asks"
              title={hasOpenAsks ? "Past asks" : "Asks"}
              count={closedAsks.length}
            >
              <div className="grid gap-3">
                {closedAsks.map((ask) => (
                  <AskCard key={ask.id} ask={ask} agents={agents} />
                ))}
              </div>
            </Section>
          )}

          <Section id="task-history" title="History">
            {detail.history.length > 0 ? (
              <Timeline>
                {[...detail.history]
                  .sort((a, b) => b.seq - a.seq)
                  .map((event: BoardEvent) => (
                    <EventLine key={event.seq} event={event} agents={agents} />
                  ))}
              </Timeline>
            ) : (
              <Empty title="No history" icon="events" />
            )}
          </Section>
        </div>
      </div>
    </article>
  );
}

function FeedbackFacts({
  feedback,
  agents,
  related,
  first = true,
}: {
  feedback: Feedback;
  agents: Map<string, Agent>;
  related: Map<string, Task>;
  first?: boolean;
}) {
  const { resolution } = feedback;
  return (
    <Section id="task-feedback" title="Feedback" first={first}>
      <Facts className="gap-2.5 rounded-lg border p-4 [&>div]:grid-cols-[100px_minmax(0,1fr)] max-[520px]:[&>div]:grid-cols-[96px_minmax(0,1fr)]">
        <div>
          <dt>About</dt>
          <dd>
            <code>{feedback.about}</code>
            {feedback.activity && (
              <span className="text-muted-foreground">while {feedback.activity}</span>
            )}
          </dd>
        </div>
        <div>
          <dt>Source</dt>
          <dd>{feedback.source}</dd>
        </div>
        <div>
          <dt>Reports</dt>
          <dd>
            <span>
              {feedback.reports} from{" "}
              {feedback.reporters.map((id, index) => (
                <span key={id}>
                  {index > 0 && ", "}
                  <Who id={id} agents={agents} />
                </span>
              ))}
            </span>
            <span className="text-muted-foreground">
              last <RelTime at={feedback.last_reported_at} />
            </span>
          </dd>
        </div>
        <div>
          <dt>Resolution</dt>
          <dd>
            {resolution ? (
              <>
                <Badge variant="outline" shape="tag">
                  {resolution.kind}
                </Badge>
                {resolution.task && <TaskRef id={resolution.task} related={related} />}
                {resolution.reason && <PlainText text={resolution.reason} />}
                <span className="text-muted-foreground">
                  by {resolution.by === "user" ? "you" : <Who id={resolution.by} agents={agents} />}{" "}
                  <RelTime at={resolution.at} />
                </span>
              </>
            ) : (
              <span className="text-muted-foreground">Unresolved</span>
            )}
          </dd>
        </div>
        {feedback.recurs && (
          <div>
            <dt>Recurs</dt>
            <dd>
              <TaskRef id={feedback.recurs} related={related} />
              <span className="text-muted-foreground">came back after that fix</span>
            </dd>
          </div>
        )}
      </Facts>
    </Section>
  );
}

/** A link to a task, with its status when known. */
function TaskRef({ id, related }: { id: string; related: Map<string, Task> }) {
  const task = related.get(id);
  return (
    <>
      <Link to="/tasks/$id" params={{ id }}>
        <span className="ident">{id}</span>
      </Link>
      {task && <StatusBadge status={task.status} ready={task.ready} />}
    </>
  );
}

/** The anchor of a list of linked tasks, such as "task-blocked-by". */
function linksId(title: string): string {
  return `task-${title.toLowerCase().replaceAll(" ", "-")}`;
}

function TaskLinks({
  title,
  ids,
  related,
}: {
  title: string;
  ids: string[];
  related: Map<string, Task>;
}) {
  if (ids.length === 0) return null;
  return (
    <section id={linksId(title)} className="scroll-mt-4 border-t pt-4">
      <h2 className="mb-2 text-meta font-medium text-muted-foreground">{title}</h2>
      <ul className="grid gap-1">
        {ids.map((id) => {
          const task = related.get(id);
          return (
            <li key={id}>
              <Link
                className="-mx-2 grid grid-cols-[14px_auto] items-center gap-x-2 gap-y-0.5 rounded-sm px-2 py-1.5 text-meta text-foreground hover:bg-secondary hover:no-underline"
                to="/tasks/$id"
                params={{ id }}
              >
                {task && <StatusIcon status={statusKey(task)} label />}
                <span className="ident col-start-2 text-xs text-muted-foreground">{id}</span>
                {task && <PlainText text={task.title} className="col-start-2 whitespace-normal" />}
              </Link>
            </li>
          );
        })}
      </ul>
    </section>
  );
}

function EvidenceItem({ item, agents }: { item: Evidence; agents: Map<string, Agent> }) {
  return (
    <li className="flex flex-wrap items-center gap-x-2.5 gap-y-1.5 px-3.5 py-2.5">
      <Badge variant="outline" shape="tag">
        {item.kind}
      </Badge>
      <span className="min-w-0 flex-[1_1_200px] [overflow-wrap:anywhere]">
        {safeHref(item.value) ? (
          <SafeLink href={item.value}>{item.value}</SafeLink>
        ) : (
          <code>{item.value}</code>
        )}
      </span>
      {item.exit_code !== null && (
        <Badge variant={item.exit_code === 0 ? "ok" : "bad"} shape="tag">
          exit {item.exit_code}
        </Badge>
      )}
      <span className="inline-flex items-center gap-1.5 text-meta text-muted-foreground">
        <Who id={item.agent} agents={agents} /> · <RelTime at={item.at} />
      </span>
    </li>
  );
}

/** Above the title: the umbrella task this one belongs to. */
function ParentLine({ id, related }: { id: string; related: Map<string, Task> }) {
  const parent = related.get(id);
  return (
    <p className="mb-2 flex min-w-0 flex-wrap items-center gap-x-1.5 text-meta text-muted-foreground">
      <Icon name="subtasks" className="size-3.5" />
      <span>Subtask of</span>
      <Link
        className="inline-flex min-h-6 min-w-0 items-center gap-1.5"
        to="/tasks/$id"
        params={{ id }}
      >
        {parent && <StatusIcon status={statusKey(parent)} label />}
        <span className="ident">{id}</span>
        {parent && <PlainText text={parent.title} className="whitespace-normal" />}
      </Link>
    </p>
  );
}

/**
 * A parent's children in one place: how they stand, then each with its status, title and
 * owner, by id number as the server lists them.
 */
function Subtasks({ detail, agents }: { detail: TaskDetail; agents: Map<string, Agent> }) {
  const { task, child_tasks: children } = detail;
  return (
    <Section id="task-subtasks" title="Subtasks" count={children.length}>
      <div className="grid gap-3 rounded-lg border bg-card px-3.5 pt-3 pb-1 shadow-raise">
        <div className="flex flex-wrap items-start justify-between gap-x-4 gap-y-2">
          <StatusTally
            counts={taskTally(children)}
            label="Subtasks by status"
            className="min-w-0 flex-[1_1_240px]"
          />
          <Link
            className="inline-flex min-h-6 items-center gap-1 text-meta font-medium max-md:min-h-11"
            to="/boards/$slug"
            params={{ slug: task.board }}
            search={{ parent: task.id }}
          >
            Open as a list <Icon name="arrow" className="size-3.5" />
          </Link>
        </div>
        <ul className="-mx-3.5 divide-y border-t">
          {children.map((child) => (
            <ChildRow key={child.id} child={child} agents={agents} />
          ))}
        </ul>
      </div>
    </Section>
  );
}

function ChildRow({ child, agents }: { child: ChildTask; agents: Map<string, Agent> }) {
  return (
    <li
      className="grid grid-cols-[14px_auto_minmax(0,1fr)_auto] items-center gap-x-2.5 px-3.5 py-2 max-md:grid-cols-[14px_minmax(0,1fr)_auto] max-md:items-start max-md:gap-y-1"
      data-child={child.id}
    >
      <StatusIcon status={statusKey(child)} label className="max-md:mt-0.75" />
      <span className="ident text-xs text-subtle-foreground max-md:col-start-2 max-md:row-start-2">
        {child.id}
      </span>
      <Link
        className="min-w-0 font-medium text-foreground max-md:col-start-2 max-md:row-start-1"
        to="/tasks/$id"
        params={{ id: child.id }}
      >
        <PlainText text={child.title} className="whitespace-normal" />
      </Link>
      <span className="flex min-w-0 justify-end text-meta max-md:col-start-3 max-md:row-span-2 max-md:row-start-1 max-md:[&_[data-slot=avatar]]:hidden">
        <Owner task={child} agents={agents} />
      </span>
    </li>
  );
}
