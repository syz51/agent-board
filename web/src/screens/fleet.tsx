import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { getRouteApi, Link, useNavigate } from "@tanstack/react-router";
import { useState } from "react";
import { type ApiFailure, api } from "@/api/client.ts";
import type {
  AutotuneDecision,
  AutotuneMode,
  DeleteUsageBucketResponse,
  DeviceEntry,
  DeviceRole,
  DeviceStatus,
  DeviceStatusSource,
  SchedulerEvaluation,
  SchedulerEvaluationsResponse,
  SchedulerPolicyResponse,
  SchedulerStats,
  Taint,
  UsageBucket,
} from "@/api/schema.ts";
import { Badge } from "@/components/ui/badge.tsx";
import { Button } from "@/components/ui/button.tsx";
import { Input } from "@/components/ui/input.tsx";
import { NativeSelectOption } from "@/components/ui/native-select.tsx";
import { cn } from "@/lib/utils.ts";
import { fetching, invalidateTags, queries } from "@/live/query.ts";
import { tags } from "@/live/refresh.ts";
import { useNow } from "@/live/runtime.ts";
import { PlainText } from "@/text/markdown.tsx";
import {
  Empty,
  ErrorNotice,
  formatAbsolute,
  formatRelative,
  formatUntil,
  PageHeader,
  QueryFrame,
  RelTime,
  SectionTitle,
  useTitle,
} from "@/ui/common.tsx";
import { ConfirmDialog } from "@/ui/confirm.tsx";
import { FilterSelect } from "@/ui/filters.tsx";

const fleetRoute = getRouteApi("/fleet");

const WINDOW_DAYS = [1, 7, 14, 30] as const;

function parseDays(raw: string | undefined): number {
  const n = Number(raw);
  return Number.isInteger(n) && n >= 1 && n <= 365 ? n : 7;
}

/**
 * CSP-safe SVG horizontal bar (zero inline `style` attributes). Supports an optional vertical
 * marker line (such as the weekly pace day line or reserve ceiling).
 */
export function MeterBar({
  percent,
  tone,
  markerPercent,
  reservePercent,
  label,
}: {
  percent: number;
  tone: "doing" | "ready" | "warn" | "blocked";
  markerPercent?: number | undefined;
  reservePercent?: number | undefined;
  label: string;
}) {
  const clamped = Math.max(0, Math.min(100, Number.isFinite(percent) ? percent : 0));
  const fillClass =
    tone === "blocked"
      ? "fill-status-blocked"
      : tone === "warn"
        ? "fill-amber"
        : tone === "ready"
          ? "fill-status-ready"
          : "fill-status-doing";
  const markerX =
    markerPercent !== undefined && Number.isFinite(markerPercent)
      ? Math.max(1, Math.min(99, markerPercent))
      : undefined;
  const reserveStart =
    reservePercent !== undefined && Number.isFinite(reservePercent) && reservePercent > 0
      ? Math.max(0, Math.min(100, 100 - reservePercent))
      : undefined;

  return (
    <svg
      viewBox="0 0 100 6"
      preserveAspectRatio="none"
      className="h-2 w-full overflow-hidden rounded-full bg-secondary"
      role="img"
      aria-label={label}
    >
      {reserveStart !== undefined && (
        <rect
          x={reserveStart}
          y={0}
          width={100 - reserveStart}
          height={6}
          className="fill-amber-soft"
        />
      )}
      {clamped > 0 && <rect x={0} y={0} width={clamped} height={6} rx={2} className={fillClass} />}
      {markerX !== undefined && (
        <line x1={markerX} x2={markerX} y1={0} y2={6} className="stroke-foreground stroke-[1.25]" />
      )}
    </svg>
  );
}

function deviceStatusTone(status: DeviceStatus): { label: string; pill: string; dot: string } {
  switch (status) {
    case "online":
      return {
        label: "Online",
        pill: "bg-status-ready-soft text-status-ready",
        dot: "bg-status-ready",
      };
    case "stale":
      return {
        label: "Stale",
        pill: "bg-amber-soft text-amber",
        dot: "bg-amber",
      };
    case "offline":
      return {
        label: "Offline",
        pill: "bg-status-done-soft text-status-done",
        dot: "bg-status-done",
      };
    default:
      return {
        label: "Unknown",
        pill: "bg-status-open-soft text-status-open",
        dot: "bg-status-open",
      };
  }
}

export function isTokenOnlyDevice(device: DeviceEntry): boolean {
  return (
    device.status_source === "token_only" ||
    (device.status_source === "heartbeat" &&
      device.role === "control" &&
      device.heartbeat_at === null &&
      device.telemetry_at === null &&
      device.status === "offline")
  );
}

export function DeviceStatusPill({
  status,
  asleep = false,
  statusSource = "heartbeat",
}: {
  status: DeviceStatus;
  asleep?: boolean;
  statusSource?: DeviceStatusSource;
}) {
  const tone = (() => {
    if (statusSource === "token_only") {
      return {
        label: "Token-only",
        pill: "bg-secondary text-secondary-foreground",
        dot: "bg-muted-foreground",
      };
    }
    if (asleep) {
      return {
        label: "Asleep",
        pill: "bg-status-open-soft text-status-open",
        dot: "bg-status-open",
      };
    }
    const base = deviceStatusTone(status);
    if (statusSource === "telemetry") {
      return {
        ...base,
        label: `${base.label} (telemetry)`,
      };
    }
    return base;
  })();
  return (
    <span
      className={cn(
        "inline-flex h-5.5 items-center gap-1.5 rounded-full px-2 text-xs font-[550] whitespace-nowrap",
        tone.pill,
      )}
    >
      <span className={cn("size-1.75 flex-none rounded-full", tone.dot)} aria-hidden="true" />
      {tone.label}
    </span>
  );
}

export function TokenIdentitiesPanel({ identities }: { identities: DeviceEntry[] }) {
  if (identities.length === 0) return null;
  return (
    <div className="grid gap-2.5 rounded-lg border bg-card p-3.5">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 className="text-xs font-semibold text-subtle-foreground">Token-only API identities</h3>
        <span className="text-xs text-muted-foreground tabular-nums">
          {identities.length} {identities.length === 1 ? "identity" : "identities"} · no daemon
          heartbeat
        </span>
      </div>
      <ul className="grid gap-2 sm:grid-cols-2">
        {identities.map((device) => (
          <li
            key={device.name}
            className="flex flex-wrap items-center justify-between gap-2 rounded-md border bg-muted/40 px-3 py-2"
          >
            <div className="flex flex-wrap items-center gap-2">
              <span className="ident text-xs font-semibold text-foreground">{device.name}</span>
              <DeviceStatusPill status={device.status} statusSource="token_only" />
              <Badge variant={roleBadgeVariant(device.role)} shape="tag">
                {device.role}
              </Badge>
            </div>
            {device.taints.length > 0 && (
              <div className="flex flex-wrap items-center gap-1">
                {device.taints.map((t) => (
                  <Badge
                    key={formatTaint(t)}
                    variant={t.effect === "no_schedule" ? "bad" : "warn"}
                    shape="tag"
                    className="font-mono"
                  >
                    {formatTaint(t)}
                  </Badge>
                ))}
              </div>
            )}
          </li>
        ))}
      </ul>
    </div>
  );
}

function roleBadgeVariant(role: DeviceRole): "accent" | "ok" | "review" | "outline" {
  switch (role) {
    case "control":
      return "review";
    case "runner":
      return "ok";
    case "service_host":
      return "accent";
    default:
      return "outline";
  }
}

function formatTaint(t: Taint): string {
  const kv = t.value ? `${t.key}=${t.value}` : t.key;
  return `${kv}:${t.effect}`;
}

export function formatSecs(value: number | null): string {
  if (value === null || !Number.isFinite(value)) return "—";
  if (value < 60) return `${value.toFixed(1)}s`;
  return `${(value / 60).toFixed(1)}m`;
}

export function formatPct(rate: number | null): string {
  if (rate === null || !Number.isFinite(rate)) return "—";
  return `${(rate * 100).toFixed(1)}%`;
}

/**
 * Fleet Health screen (`/fleet`): fleet nodes (roles, live status, taints, weighted capacity),
 * per-provider quota buckets with weekly pace/reserve, and scheduler telemetry + active policy.
 */
export function FleetScreen() {
  useTitle("Fleet");
  const search = fleetRoute.useSearch();
  const navigate = useNavigate({ from: "/fleet" });
  const days = parseDays(search.days);

  const queryClient = useQueryClient();
  const devicesQuery = useQuery(queries.devices());
  const bucketsQuery = useQuery(queries.usageBuckets());
  const statsQuery = useQuery(queries.schedulerStats(days));
  const policyQuery = useQuery(queries.schedulerPolicy());
  const evaluationsQuery = useQuery(queries.schedulerEvaluations(20));
  const runEvaluation = useMutation({
    mutationFn: fetching(() => api.runSchedulerEvaluation()),
    onSuccess: () => {
      void invalidateTags(queryClient, [tags.scheduler]);
    },
  });
  const now = useNow(30_000);

  const headerSub = (() => {
    const devs = devicesQuery.data;
    if (!devs) return "Fleet nodes, quota buckets, and scheduler telemetry.";
    const hostNodes = devs.filter((d) => !isTokenOnlyDevice(d));
    const tokenCount = devs.length - hostNodes.length;
    const online = hostNodes.filter((d) => d.status === "online").length;
    const stale = hostNodes.filter((d) => d.status === "stale").length;
    const totalCap = hostNodes.reduce((sum, d) => sum + (d.capacity?.weight_units ?? 0), 0);
    const totalFree = hostNodes.reduce(
      (sum, d) => sum + (d.status === "online" ? (d.free_units ?? 0) : 0),
      0,
    );
    const tokenPart = tokenCount > 0 ? ` · ${tokenCount} token-only` : "";
    const policy = policyQuery.data?.version ? ` · policy ${policyQuery.data.version}` : "";
    return `${online} online · ${stale} stale${tokenPart} · ${totalFree}/${totalCap} free units${policy}`;
  })();

  const windowOptions = WINDOW_DAYS.includes(days as (typeof WINDOW_DAYS)[number])
    ? [...WINDOW_DAYS]
    : [...WINDOW_DAYS, days].sort((a, b) => a - b);

  return (
    <div className="grid gap-7">
      <PageHeader
        title="Fleet"
        sub={headerSub}
        aside={
          <FilterSelect
            label="Telemetry window"
            value={String(days)}
            onChange={(value) =>
              void navigate({
                search: value === "7" ? {} : { days: value },
                replace: true,
              })
            }
          >
            {windowOptions.map((d) => (
              <NativeSelectOption key={d} value={String(d)}>
                Last {d} {d === 1 ? "day" : "days"}
              </NativeSelectOption>
            ))}
          </FilterSelect>
        }
      />

      {/* Section 1: Fleet Nodes */}
      <section aria-labelledby="fleet-nodes-heading" className="grid gap-3.5">
        <SectionTitle
          id="fleet-nodes-heading"
          {...(devicesQuery.data
            ? { count: devicesQuery.data.filter((d) => !isTokenOnlyDevice(d)).length }
            : {})}
        >
          Nodes
        </SectionTitle>
        <QueryFrame query={devicesQuery} label="Loading fleet devices">
          {(devices) => {
            const hostNodes = devices.filter((d) => !isTokenOnlyDevice(d));
            const tokenIdentities = devices.filter(isTokenOnlyDevice);
            if (hostNodes.length === 0 && tokenIdentities.length === 0) {
              return (
                <Empty icon="fleet" title="No fleet devices registered">
                  Devices appear here once enrolled and heartbeating via board watch.
                </Empty>
              );
            }
            return (
              <div className="grid gap-3.5">
                {hostNodes.length > 0 && (
                  <div className="grid grid-cols-1 gap-3.5 md:grid-cols-2">
                    {hostNodes.map((device) => (
                      <DeviceCard key={device.name} device={device} />
                    ))}
                  </div>
                )}
                <TokenIdentitiesPanel identities={tokenIdentities} />
              </div>
            );
          }}
        </QueryFrame>
      </section>

      {/* Section 2: Quota Buckets */}
      <section aria-labelledby="fleet-quota-heading">
        <SectionTitle
          id="fleet-quota-heading"
          {...(bucketsQuery.data ? { count: bucketsQuery.data.length } : {})}
        >
          Quota buckets
        </SectionTitle>
        <QueryFrame query={bucketsQuery} label="Loading usage buckets">
          {(buckets) =>
            buckets.length === 0 ? (
              <Empty icon="clock" title="No usage buckets reported yet">
                Daemons report per-provider 5-hour and weekly quota readings automatically.
              </Empty>
            ) : (
              <div className="grid grid-cols-1 gap-3.5 md:grid-cols-2">
                {buckets.map((bucket) => (
                  <QuotaBucketCard
                    key={`${bucket.provider}:${bucket.account}`}
                    bucket={bucket}
                    now={now}
                  />
                ))}
              </div>
            )
          }
        </QueryFrame>
      </section>

      {/* Section 3: Scheduler Policy & Telemetry */}
      <section aria-labelledby="fleet-scheduler-heading" className="grid gap-4">
        <SectionTitle id="fleet-scheduler-heading">Scheduler policy &amp; telemetry</SectionTitle>

        {policyQuery.error && (
          <ErrorNotice error={policyQuery.error} retry={() => void policyQuery.refetch()} compact />
        )}
        {policyQuery.data && <PolicyCard policy={policyQuery.data} />}

        <QueryFrame query={statsQuery} label="Loading scheduler telemetry">
          {(stats) => <SchedulerTelemetryView stats={stats} />}
        </QueryFrame>
      </section>

      {/* Section 4: Automated Evaluation & Self-Tuning */}
      <section aria-labelledby="fleet-autotune-heading" className="grid gap-4">
        <SectionTitle
          id="fleet-autotune-heading"
          {...(evaluationsQuery.data ? { count: evaluationsQuery.data.evaluations.length } : {})}
        >
          Automated evaluation &amp; self-tuning
        </SectionTitle>
        <QueryFrame query={evaluationsQuery} label="Loading scheduler evaluations">
          {(data) => (
            <SchedulerAutotuneView
              data={data}
              running={runEvaluation.isPending}
              runError={runEvaluation.error}
              onRun={() => runEvaluation.mutate()}
            />
          )}
        </QueryFrame>
      </section>
    </div>
  );
}

function syncUpdatedDevice(queryClient: ReturnType<typeof useQueryClient>, updated: DeviceEntry) {
  queryClient.setQueryData<DeviceEntry[]>(queries.devices().queryKey, (prev) =>
    prev ? prev.map((d) => (d.name === updated.name ? updated : d)) : prev,
  );
  void invalidateTags(queryClient, [tags.devices, tags.scheduler, tags.health]);
}

export function useDeviceUpdate() {
  const queryClient = useQueryClient();
  return useMutation<
    DeviceEntry,
    ApiFailure,
    { name: string; patch: { drain?: boolean; preference?: number } }
  >({
    mutationFn: fetching(
      ({ name, patch }: { name: string; patch: { drain?: boolean; preference?: number } }) =>
        api.updateDevice(name, patch),
    ),
    onSuccess(updated) {
      syncUpdatedDevice(queryClient, updated);
    },
  });
}

export function useDeviceDrain() {
  const queryClient = useQueryClient();
  return useMutation<DeviceEntry, ApiFailure, { name: string; drain: boolean }>({
    mutationFn: fetching(({ name, drain }: { name: string; drain: boolean }) =>
      api.setDeviceDrain(name, drain),
    ),
    onSuccess(updated) {
      syncUpdatedDevice(queryClient, updated);
    },
  });
}

const PREFERENCE_MIN = -1000;
const PREFERENCE_MAX = 1000;

export function DevicePreferenceControl({
  device,
  pending,
  onSave,
  onCancel,
}: {
  device: DeviceEntry;
  pending: boolean;
  onSave: (preference: number, onDone: () => void) => void;
  onCancel?: () => void;
}) {
  const [editing, setEditing] = useState(false);
  const [draft, setDraft] = useState(String(device.preference));

  const cancel = () => {
    setEditing(false);
    onCancel?.();
  };

  if (!editing) {
    return (
      <Button
        type="button"
        variant="outline"
        size="xs"
        disabled={pending}
        aria-label={`Edit preference for ${device.name}`}
        title={`Scheduling preference for ${device.name} (${PREFERENCE_MIN} to ${PREFERENCE_MAX}; higher is preferred)`}
        onClick={() => {
          setDraft(String(device.preference));
          setEditing(true);
        }}
      >
        Pref {device.preference}
      </Button>
    );
  }

  const trimmed = draft.trim();
  const parsed = trimmed === "" ? Number.NaN : Number(trimmed);
  const valid = Number.isInteger(parsed) && parsed >= PREFERENCE_MIN && parsed <= PREFERENCE_MAX;

  return (
    <form
      className="flex items-center gap-1"
      onSubmit={(event) => {
        event.preventDefault();
        if (!valid || pending) return;
        onSave(parsed, () => setEditing(false));
      }}
    >
      <Input
        type="number"
        min={PREFERENCE_MIN}
        max={PREFERENCE_MAX}
        step={1}
        value={draft}
        disabled={pending}
        aria-label={`Preference for ${device.name}`}
        className="h-6 w-20 px-1.5 text-xs tabular-nums"
        onChange={(event) => setDraft(event.target.value)}
        onKeyDown={(event) => {
          if (event.key === "Escape") {
            cancel();
          }
        }}
      />
      <Button type="submit" size="xs" disabled={pending || !valid} aria-busy={pending}>
        {pending ? "Saving…" : "Save"}
      </Button>
      <Button type="button" variant="ghost" size="xs" disabled={pending} onClick={cancel}>
        Cancel
      </Button>
    </form>
  );
}

export function DeviceDrainButton({
  device,
  pending,
  onToggle,
}: {
  device: DeviceEntry;
  pending: boolean;
  onToggle: () => void;
}) {
  const nextDrain = !device.drain;
  return (
    <Button
      type="button"
      variant={device.drain ? "secondary" : "outline"}
      size="xs"
      disabled={pending}
      aria-busy={pending}
      aria-pressed={device.drain}
      aria-label={device.drain ? `Undrain ${device.name}` : `Drain ${device.name}`}
      title={
        device.drain
          ? `Resume scheduling tasks onto ${device.name}`
          : `Stop scheduling new tasks onto ${device.name}`
      }
      onClick={onToggle}
    >
      {pending ? (nextDrain ? "Draining…" : "Undraining…") : device.drain ? "Undrain" : "Drain"}
    </Button>
  );
}

export function DeviceCard({ device }: { device: DeviceEntry }) {
  const tokenOnly = isTokenOnlyDevice(device);
  const drainMutation = useDeviceDrain();
  const updateMutation = useDeviceUpdate();
  const effectiveSource: DeviceStatusSource = tokenOnly ? "token_only" : device.status_source;
  const totalUnits = device.capacity?.weight_units ?? null;
  const freeUnits = device.free_units;
  const activeUnits =
    totalUnits !== null && freeUnits !== null ? Math.max(0, totalUnits - freeUnits) : null;
  const loadPct =
    totalUnits !== null && totalUnits > 0 && activeUnits !== null
      ? Math.min(100, (activeUnits / totalUnits) * 100)
      : 0;
  const barTone = loadPct >= 90 ? "blocked" : loadPct >= 70 ? "warn" : "doing";

  const hwParts = [
    device.os && device.arch ? `${device.os}/${device.arch}` : (device.os ?? device.arch),
    device.capacity?.cpu_cores ? `${device.capacity.cpu_cores}c` : null,
    device.capacity?.mem_gib ? `${device.capacity.mem_gib} GiB` : null,
  ].filter(Boolean);

  const subtitle =
    hwParts.length > 0
      ? hwParts.join(" · ")
      : tokenOnly
        ? "Token-only API identity"
        : effectiveSource === "telemetry"
          ? "Host telemetry reporter"
          : "Hardware unreported";

  return (
    <article className="grid content-start gap-3 rounded-lg border bg-card p-4">
      <header className="flex flex-wrap items-start justify-between gap-2">
        <div className="grid gap-1">
          <div className="flex flex-wrap items-center gap-2">
            <h3 className="ident text-sm font-semibold text-foreground">{device.name}</h3>
            <DeviceStatusPill
              status={device.status}
              asleep={!tokenOnly && device.sleepable && device.status !== "online"}
              statusSource={effectiveSource}
            />
            <Badge variant={roleBadgeVariant(device.role)} shape="tag">
              {device.role}
            </Badge>
            {device.drain && (
              <Badge variant="warn" shape="tag">
                draining
              </Badge>
            )}
          </div>
          <p className="text-meta text-muted-foreground">
            {subtitle}
            {device.preference !== 0 ? ` · pref ${device.preference}` : ""}
          </p>
        </div>
        <div className="flex flex-wrap items-center justify-end gap-2">
          <span className="text-xs whitespace-nowrap text-muted-foreground">
            {tokenOnly ? (
              "API identity"
            ) : effectiveSource === "telemetry" ? (
              device.telemetry_at ? (
                <>
                  telemetry <RelTime at={device.telemetry_at} />
                </>
              ) : (
                "no telemetry"
              )
            ) : device.heartbeat_at ? (
              <>
                heartbeat <RelTime at={device.heartbeat_at} />
              </>
            ) : (
              "no heartbeat"
            )}
          </span>
          {!tokenOnly && (
            <>
              <DevicePreferenceControl
                device={device}
                pending={updateMutation.isPending}
                onSave={(preference, onDone) =>
                  updateMutation.mutate(
                    { name: device.name, patch: { preference } },
                    { onSuccess: onDone },
                  )
                }
                onCancel={() => updateMutation.reset()}
              />
              <DeviceDrainButton
                device={device}
                pending={drainMutation.isPending}
                onToggle={() => drainMutation.mutate({ name: device.name, drain: !device.drain })}
              />
            </>
          )}
        </div>
      </header>

      {drainMutation.error && <ErrorNotice error={drainMutation.error} compact />}
      {updateMutation.error && <ErrorNotice error={updateMutation.error} compact />}

      {totalUnits !== null && (
        <div className="grid gap-1">
          <div className="flex items-center justify-between text-xs text-muted-foreground tabular-nums">
            <span>Weighted load</span>
            <span className="font-medium text-foreground">
              {activeUnits !== null
                ? `${activeUnits} / ${totalUnits} units`
                : `${totalUnits} units cap`}
              {freeUnits !== null ? ` (${freeUnits} free)` : ""}
            </span>
          </div>
          <MeterBar
            percent={loadPct}
            tone={barTone}
            label={`${device.name} weighted load ${Math.round(loadPct)}%`}
          />
        </div>
      )}

      {device.taints.length > 0 && (
        <div className="flex flex-wrap items-center gap-1.5">
          <span className="text-xs font-medium text-muted-foreground">Taints:</span>
          {device.taints.map((t) => (
            <Badge
              key={formatTaint(t)}
              variant={t.effect === "no_schedule" ? "bad" : "warn"}
              shape="tag"
              className="font-mono"
            >
              {formatTaint(t)}
            </Badge>
          ))}
        </div>
      )}

      <div className="flex flex-wrap items-center justify-between gap-2 border-t pt-2.5 text-xs text-muted-foreground">
        <div className="flex flex-wrap items-center gap-1.5">
          <span>Runners:</span>
          {device.runners.length > 0 ? (
            device.runners.map((runner) => (
              <Badge key={runner} variant="outline" shape="tag" className="font-mono">
                {runner}
              </Badge>
            ))
          ) : (
            <span>none</span>
          )}
        </div>
        <span className="tabular-nums">
          {device.repos.length} {device.repos.length === 1 ? "repo" : "repos"}
        </span>
      </div>

      {(device.repos.length > 0 || device.capabilities.length > 0) && (
        <details className="text-xs text-muted-foreground">
          <summary className="cursor-pointer hover:text-foreground">
            {device.repos.length > 0 && device.capabilities.length > 0
              ? "Mapped repositories & capabilities"
              : device.repos.length > 0
                ? "Mapped repositories"
                : "Capabilities"}
          </summary>
          <div className="mt-1.5 grid gap-1.5 rounded-sm bg-muted p-2.5">
            {device.repos.length > 0 && (
              <div>
                <p className="font-medium text-subtle-foreground">Repos</p>
                <ul className="mt-0.5 grid gap-0.5 font-mono">
                  {device.repos.map((repo) => (
                    <li key={repo} className="truncate">
                      {repo}
                    </li>
                  ))}
                </ul>
              </div>
            )}
            {device.capabilities.length > 0 && (
              <div>
                <p className="font-medium text-subtle-foreground">Capabilities</p>
                <p className="mt-0.5 font-mono">{device.capabilities.join(", ")}</p>
              </div>
            )}
          </div>
        </details>
      )}
    </article>
  );
}

const USAGE_FRESH_MS = 30 * 60 * 1000;
const PACE_DAY_MS = 24 * 60 * 60 * 1000;
const PACE_NEAR_POINTS = 2.0;

export function useDeleteUsageBucket() {
  const queryClient = useQueryClient();
  return useMutation<DeleteUsageBucketResponse, ApiFailure, { provider: string; account: string }>({
    mutationFn: fetching(({ provider, account }: { provider: string; account: string }) =>
      api.deleteUsageBucket(provider, account),
    ),
    onSuccess(_deleted, { provider, account }) {
      queryClient.setQueryData<UsageBucket[]>(queries.usageBuckets().queryKey, (prev) =>
        prev?.filter((b) => !(b.provider === provider && b.account === account)),
      );
      void invalidateTags(queryClient, [tags.usage, tags.health, tags.scheduler]);
    },
  });
}

export function QuotaBucketCard({ bucket, now }: { bucket: UsageBucket; now: number }) {
  const [confirmingDelete, setConfirmingDelete] = useState(false);
  const deleteMutation = useDeleteUsageBucket();
  const bucketLabel = `${bucket.provider}/${bucket.account}`;
  const five = bucket.five_hour;
  const week = bucket.seven_day;
  const pace = bucket.pace;
  const reserve = pace?.reserve ?? bucket.reserve;

  const readAtMs = bucket.read_at ? Date.parse(bucket.read_at) : Number.NaN;
  const isFresh = Number.isFinite(readAtMs) && now - readAtMs <= USAGE_FRESH_MS;
  const isStale = bucket.read_at !== null && !isFresh;

  const fiveResetMs = five?.resets_at ? Date.parse(five.resets_at) : Number.NaN;
  const fiveActive = !Number.isFinite(fiveResetMs) || fiveResetMs > now;
  const weekResetMs = week?.resets_at ? Date.parse(week.resets_at) : Number.NaN;
  const weekActive = !Number.isFinite(weekResetMs) || weekResetMs > now;
  const dayStartMs = pace ? Date.parse(pace.day_start) : Number.NaN;
  const nextDayMs = Number.isFinite(dayStartMs) ? dayStartMs + PACE_DAY_MS : Number.NaN;
  const nextDayIso = Number.isFinite(nextDayMs) ? new Date(nextDayMs).toISOString() : null;
  const inPaceDay = Boolean(
    pace && week && weekActive && Number.isFinite(nextDayMs) && now < nextDayMs,
  );
  const hardLine = pace ? 100 - pace.reserve : reserve !== null ? 100 - reserve : null;
  const hardBreached = Boolean(
    pace &&
    week &&
    weekActive &&
    ((isFresh && pace.hard_since !== null) || (hardLine !== null && week.percent >= hardLine)),
  );
  const softPaceHolding = Boolean(
    inPaceDay &&
    pace &&
    week &&
    !hardBreached &&
    (isFresh ? pace.projected >= pace.line : week.percent >= pace.line),
  );
  const paceNear = Boolean(
    inPaceDay &&
    isFresh &&
    pace &&
    !hardBreached &&
    !softPaceHolding &&
    pace.projected >= pace.line - PACE_NEAR_POINTS,
  );
  const waitingNewDay = Boolean(
    pace &&
    week &&
    weekActive &&
    isFresh &&
    Number.isFinite(nextDayMs) &&
    now >= nextDayMs &&
    !hardBreached,
  );
  const reserveUntilMs = bucket.reserve_until ? Date.parse(bucket.reserve_until) : Number.NaN;
  const reserveUntilActive =
    bucket.reserve_until !== null && Number.isFinite(reserveUntilMs) && reserveUntilMs > now;

  return (
    <article className="grid content-start gap-3 rounded-lg border bg-card p-4">
      <header className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-1.5">
          <h3 className="ident text-sm font-semibold text-foreground">{bucketLabel}</h3>
          {hardBreached && (
            <Badge variant="bad" shape="tag">
              Hard line
            </Badge>
          )}
          {softPaceHolding && (
            <Badge variant="warn" shape="tag">
              Pace hold
            </Badge>
          )}
          {paceNear && (
            <Badge variant="outline" shape="tag">
              Near pace line
            </Badge>
          )}
          {isStale && (
            <Badge variant="outline" shape="tag">
              Stale
            </Badge>
          )}
        </div>
        <div className="flex flex-wrap items-center justify-end gap-2">
          <span className="text-xs text-muted-foreground">
            {bucket.read_at ? (
              <>
                read <RelTime at={bucket.read_at} />
                {bucket.device ? ` by ${bucket.device}` : ""}
              </>
            ) : (
              "reserve only"
            )}
          </span>
          <Button
            type="button"
            variant="outline"
            size="xs"
            disabled={deleteMutation.isPending}
            aria-busy={deleteMutation.isPending}
            aria-label={`Delete ${bucketLabel}`}
            title={`Delete usage bucket ${bucketLabel}`}
            onClick={() => {
              deleteMutation.reset();
              setConfirmingDelete(true);
            }}
          >
            {deleteMutation.isPending ? "Deleting…" : "Delete"}
          </Button>
        </div>
      </header>

      {deleteMutation.error && <ErrorNotice error={deleteMutation.error} compact />}

      {five && (
        <div className="grid gap-1">
          <div className="flex items-center justify-between gap-2 text-xs tabular-nums">
            <span className="font-medium text-subtle-foreground">5-hour window</span>
            <span className="text-foreground">
              <strong className="font-semibold">{five.percent.toFixed(1)}%</strong>
              {five.resets_at && (
                <span className="ml-1.5 text-muted-foreground">
                  · resets {formatUntil(five.resets_at, now)}
                </span>
              )}
            </span>
          </div>
          <MeterBar
            percent={five.percent}
            tone={
              !isFresh || !fiveActive
                ? "doing"
                : five.percent >= 90
                  ? "blocked"
                  : five.percent >= 75
                    ? "warn"
                    : "doing"
            }
            label={`5-hour usage ${five.percent.toFixed(1)}%`}
          />
        </div>
      )}

      {week && (
        <div className="grid gap-1">
          <div className="flex items-center justify-between gap-2 text-xs tabular-nums">
            <span className="font-medium text-subtle-foreground">7-day window</span>
            <span className="text-foreground">
              <strong className="font-semibold">{week.percent.toFixed(1)}%</strong>
              {week.resets_at && (
                <span className="ml-1.5 text-muted-foreground">
                  · resets {formatUntil(week.resets_at, now)}
                </span>
              )}
            </span>
          </div>
          <MeterBar
            percent={week.percent}
            tone={
              hardBreached
                ? "blocked"
                : softPaceHolding
                  ? "warn"
                  : isFresh && weekActive && week.percent >= 90
                    ? "blocked"
                    : "ready"
            }
            markerPercent={inPaceDay ? pace?.line : undefined}
            reservePercent={reserve ?? undefined}
            label={`7-day usage ${week.percent.toFixed(1)}%`}
          />
        </div>
      )}

      {(pace || reserve !== null || reserveUntilActive) && (
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1 border-t pt-2.5 text-xs text-muted-foreground tabular-nums">
          {reserve !== null ? (
            <span>
              Reserve {reserve.toFixed(1)}%
              {reserveUntilActive && bucket.reserve_until && (
                <> (until {formatUntil(bucket.reserve_until, now)})</>
              )}
            </span>
          ) : (
            reserveUntilActive &&
            bucket.reserve_until && (
              <span>Pace off until {formatUntil(bucket.reserve_until, now)}</span>
            )
          )}
          {pace && inPaceDay && (
            <>
              <span>Today line {pace.line.toFixed(1)}%</span>
              {isFresh && <span>Projected {pace.projected.toFixed(1)}%</span>}
              {nextDayIso && (
                <span>
                  Next day{" "}
                  <time dateTime={nextDayIso} title={formatAbsolute(nextDayIso)}>
                    {formatUntil(nextDayIso, now)} ({formatRelative(nextDayIso, now)})
                  </time>
                </span>
              )}
            </>
          )}
          {pace && hardBreached && !inPaceDay && hardLine !== null && (
            <span>Hard line {hardLine.toFixed(1)}% · holds until weekly reset</span>
          )}
          {waitingNewDay && <span>New pace day started · awaiting reading</span>}
          {pace && weekActive && isStale && !inPaceDay && !hardBreached && (
            <span>Pace inactive (stale reading)</span>
          )}
          {pace && !weekActive && <span>Week reset · awaiting reading</span>}
        </div>
      )}

      <ConfirmDialog
        open={confirmingDelete}
        title={
          <>
            Delete usage bucket <span className="ident">{bucketLabel}</span>?
          </>
        }
        confirmLabel="Delete bucket"
        onConfirm={() => {
          setConfirmingDelete(false);
          deleteMutation.mutate({ provider: bucket.provider, account: bucket.account });
        }}
        onCancel={() => setConfirmingDelete(false)}
      >
        <p>
          Removes stored quota readings, weekly pace anchors, and samples for{" "}
          <span className="ident">{bucketLabel}</span>. If a daemon still reports for this bucket,
          it will reappear on its next reading.
        </p>
      </ConfirmDialog>
    </article>
  );
}

export function PolicyCard({ policy }: { policy: SchedulerPolicyResponse }) {
  const weights: [string, number][] = [
    ["kind", policy.weights.w_kind],
    ["prio", policy.weights.w_prio],
    ["rank", policy.weights.w_rank],
    ["age", policy.weights.w_age],
    ["fair", policy.weights.w_fair],
    ["loc", policy.weights.w_loc],
    ["pref", policy.weights.w_pref],
    ["backfill", policy.weights.w_backfill],
  ];

  const createdMs = Date.parse(policy.created_at);
  const isBuiltinEpoch = Number.isNaN(createdMs) || createdMs <= 86_400_000;

  return (
    <div className="grid gap-3 rounded-lg border bg-card p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <span className="text-xs font-medium text-muted-foreground">Active policy</span>
          <Badge variant="accent" shape="tag" className="font-mono">
            {policy.version}
          </Badge>
          <span className="text-xs text-muted-foreground tabular-nums">
            lease {policy.lease_ttl_secs}s · sticky grace {policy.sticky_grace_secs}s
          </span>
        </div>
        <span className="text-xs text-muted-foreground">
          {isBuiltinEpoch ? (
            <>built-in default{policy.created_by ? ` · ${policy.created_by}` : ""}</>
          ) : (
            <>
              updated <RelTime at={policy.created_at} />
              {policy.created_by ? ` by ${policy.created_by}` : ""}
            </>
          )}
        </span>
      </div>
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4 lg:grid-cols-8">
        {weights.map(([name, value]) => (
          <div key={name} className="rounded-md border bg-muted px-2.5 py-1.5 text-center">
            <p className="font-mono text-2xs whitespace-nowrap text-muted-foreground">w_{name}</p>
            <p className="text-sm font-semibold text-foreground tabular-nums">{value}</p>
          </div>
        ))}
      </div>
      {policy.notes && (
        <p className="text-meta text-muted-foreground">
          <PlainText className="whitespace-normal" text={policy.notes} />
        </p>
      )}
    </div>
  );
}

export function MetricTile({
  label,
  value,
  sub,
}: {
  label: string;
  value: string;
  sub?: string | undefined;
}) {
  return (
    <div className="rounded-lg border bg-card px-3.5 py-3">
      <p className="text-xs text-muted-foreground">{label}</p>
      <p className="mt-0.5 text-title font-semibold text-foreground tabular-nums">{value}</p>
      {sub && <p className="mt-0.5 text-xs text-muted-foreground tabular-nums">{sub}</p>}
    </div>
  );
}

export function formatTokens(n: number | null): string {
  if (n === null) return "—";
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(2)}M`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}k`;
  return String(n);
}

export function SchedulerTelemetryView({ stats }: { stats: SchedulerStats }) {
  const stateEntries = Object.entries(stats.runs_by_terminal_state).sort((a, b) => b[1] - a[1]);
  const kindEntries = Object.entries(stats.runs_by_kind).sort((a, b) => b[1] - a[1]);
  const holdEntries = Object.entries(stats.holds_by_reason).sort((a, b) => b[1] - a[1]);
  const tokenKindEntries = Object.entries(stats.tokens_by_kind).sort(
    (a, b) => b[1].tokens_in - a[1].tokens_in,
  );

  return (
    <div className="grid gap-4">
      <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
        <MetricTile label={`Runs (${stats.days}d)`} value={String(stats.runs_total)} />
        <MetricTile
          label="Orphan rate"
          value={formatPct(stats.orphan_rate)}
          sub={`${stats.total_weight_unit_minutes.toFixed(1)} unit-min`}
        />
        <MetricTile
          label="First-pass merge"
          value={formatPct(stats.first_pass_merge_rate)}
          sub={
            stats.avg_ci_runs_before_merge !== null
              ? `avg ${stats.avg_ci_runs_before_merge.toFixed(2)} CI runs`
              : undefined
          }
        />
        <MetricTile
          label="Warm cache hit"
          value={formatPct(stats.warm_cache_hit_rate)}
          sub={
            stats.avg_review_rounds !== null
              ? `avg ${stats.avg_review_rounds.toFixed(2)} review rounds`
              : undefined
          }
        />
      </div>

      {stats.runs_with_tokens > 0 ? (
        <div className="rounded-lg border bg-card p-3.5">
          <div className="mb-2 flex flex-wrap items-baseline justify-between gap-2">
            <h3 className="text-xs font-semibold text-subtle-foreground">
              Token usage ({stats.runs_with_tokens} runs)
            </h3>
            <span className="text-meta text-muted-foreground tabular-nums">
              in {formatTokens(stats.tokens_in_total)}
              {stats.cached_tokens_total !== null
                ? ` (cached ${formatTokens(stats.cached_tokens_total)}${
                    stats.token_cache_hit_rate !== null
                      ? `, ${formatPct(stats.token_cache_hit_rate)} hit`
                      : ""
                  })`
                : ""}{" "}
              · out {formatTokens(stats.tokens_out_total)}
              {stats.reasoning_tokens_total
                ? ` (reasoning ${formatTokens(stats.reasoning_tokens_total)})`
                : ""}
            </span>
          </div>
          {tokenKindEntries.length > 0 ? (
            <div className="flex flex-wrap gap-1.5">
              {tokenKindEntries.map(([kind, kt]) => (
                <Badge key={kind} variant="outline" shape="tag" className="tabular-nums">
                  {kind}: {formatTokens(kt.tokens_in)} in / {formatTokens(kt.tokens_out)} out (
                  {kt.runs})
                </Badge>
              ))}
            </div>
          ) : null}
        </div>
      ) : null}

      {/* Breakdown strips */}
      <div className="grid grid-cols-1 gap-3 md:grid-cols-3">
        <div className="rounded-lg border bg-card p-3.5">
          <h3 className="mb-2 text-xs font-semibold text-subtle-foreground">Runs by state</h3>
          {stateEntries.length === 0 ? (
            <p className="text-meta text-muted-foreground">No terminal runs in window.</p>
          ) : (
            <div className="flex flex-wrap gap-1.5">
              {stateEntries.map(([state, count]) => (
                <Badge key={state} variant="secondary" shape="tag" className="tabular-nums">
                  {state}: {count}
                </Badge>
              ))}
            </div>
          )}
        </div>
        <div className="rounded-lg border bg-card p-3.5">
          <h3 className="mb-2 text-xs font-semibold text-subtle-foreground">Runs by kind</h3>
          {kindEntries.length === 0 ? (
            <p className="text-meta text-muted-foreground">No runs in window.</p>
          ) : (
            <div className="flex flex-wrap gap-1.5">
              {kindEntries.map(([kind, count]) => (
                <Badge key={kind} variant="outline" shape="tag" className="tabular-nums">
                  {kind}: {count}
                </Badge>
              ))}
            </div>
          )}
        </div>
        <div className="rounded-lg border bg-card p-3.5">
          <h3 className="mb-2 text-xs font-semibold text-subtle-foreground">Holds by reason</h3>
          {holdEntries.length === 0 ? (
            <p className="text-meta text-muted-foreground">No scheduling holds recorded.</p>
          ) : (
            <div className="flex flex-wrap gap-1.5">
              {holdEntries.map(([reason, count]) => (
                <Badge key={reason} variant="warn" shape="tag" className="tabular-nums">
                  {reason}: {count}
                </Badge>
              ))}
            </div>
          )}
        </div>
      </div>

      {/* Latencies */}
      <div className="overflow-x-auto rounded-lg border bg-card">
        <table className="w-full border-collapse text-left text-sm">
          <thead>
            <tr className="border-b bg-muted text-xs font-medium text-muted-foreground">
              <th className="px-3.5 py-2">Latency metric</th>
              <th className="px-3.5 py-2 text-right">p50</th>
              <th className="px-3.5 py-2 text-right">p90</th>
              <th className="px-3.5 py-2 text-right">Samples</th>
            </tr>
          </thead>
          <tbody className="divide-y tabular-nums">
            {[
              ["Ready → Leased", stats.ready_to_leased_secs],
              ["Leased → Running", stats.leased_to_running_secs],
              ["Running duration", stats.running_secs],
              ["Conflict lock wait", stats.conflict_wait_secs],
            ].map(([label, metric]) => {
              const m = metric as SchedulerStats["ready_to_leased_secs"];
              return (
                <tr key={label as string}>
                  <td className="px-3.5 py-2 font-medium text-foreground">{label as string}</td>
                  <td className="px-3.5 py-2 text-right text-subtle-foreground">
                    {formatSecs(m.p50)}
                  </td>
                  <td className="px-3.5 py-2 text-right text-subtle-foreground">
                    {formatSecs(m.p90)}
                  </td>
                  <td className="px-3.5 py-2 text-right text-muted-foreground">{m.count}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>

      {/* Per-device & Per-board tables */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <div className="overflow-x-auto rounded-lg border bg-card">
          <div className="border-b px-3.5 py-2.5">
            <h3 className="text-xs font-semibold text-subtle-foreground">Per-device breakdown</h3>
          </div>
          {stats.per_device.length === 0 ? (
            <p className="px-3.5 py-4 text-meta text-muted-foreground">No per-device runs.</p>
          ) : (
            <table className="w-full border-collapse text-left text-meta">
              <thead>
                <tr className="border-b bg-muted text-xs font-medium text-muted-foreground">
                  <th className="px-3.5 py-2">Device</th>
                  <th className="px-3.5 py-2 text-right">Runs</th>
                  <th className="px-3.5 py-2 text-right">OK / Fail / Orph</th>
                  <th className="px-3.5 py-2 text-right">Unit-min</th>
                </tr>
              </thead>
              <tbody className="divide-y tabular-nums">
                {stats.per_device.map((d) => (
                  <tr key={d.device}>
                    <td className="px-3.5 py-2">
                      <span className="ident font-medium text-foreground">{d.device}</span>
                    </td>
                    <td className="px-3.5 py-2 text-right">{d.runs}</td>
                    <td className="px-3.5 py-2 text-right text-muted-foreground">
                      {d.succeeded} / {d.failed} / {d.orphaned}
                    </td>
                    <td className="px-3.5 py-2 text-right">{d.weight_unit_minutes.toFixed(1)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>

        <div className="overflow-x-auto rounded-lg border bg-card">
          <div className="border-b px-3.5 py-2.5">
            <h3 className="text-xs font-semibold text-subtle-foreground">Per-board breakdown</h3>
          </div>
          {stats.per_board.length === 0 ? (
            <p className="px-3.5 py-4 text-meta text-muted-foreground">No per-board runs.</p>
          ) : (
            <table className="w-full border-collapse text-left text-meta">
              <thead>
                <tr className="border-b bg-muted text-xs font-medium text-muted-foreground">
                  <th className="px-3.5 py-2">Board</th>
                  <th className="px-3.5 py-2 text-right">Runs</th>
                  <th className="px-3.5 py-2 text-right">Wait p50/p90</th>
                  <th className="px-3.5 py-2 text-right">Fair-share</th>
                </tr>
              </thead>
              <tbody className="divide-y tabular-nums">
                {stats.per_board.map((b) => (
                  <tr key={b.board}>
                    <td className="px-3.5 py-2">
                      <Link to="/boards/$slug" params={{ slug: b.board }} className="ident">
                        {b.board}
                      </Link>
                    </td>
                    <td className="px-3.5 py-2 text-right">
                      {b.runs}{" "}
                      <span className="text-xs text-muted-foreground">({b.succeeded} ok)</span>
                    </td>
                    <td className="px-3.5 py-2 text-right text-muted-foreground">
                      {formatSecs(b.ready_to_leased_p50_secs)} /{" "}
                      {formatSecs(b.ready_to_leased_p90_secs)}
                    </td>
                    <td className="px-3.5 py-2 text-right font-medium text-foreground">
                      {b.fair_share_percent.toFixed(1)}%
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      </div>
    </div>
  );
}

function decisionTone(decision: AutotuneDecision): { label: string; pill: string; dot: string } {
  switch (decision) {
    case "promoted":
      return {
        label: "promoted",
        pill: "bg-status-ready-soft text-status-ready",
        dot: "bg-status-ready",
      };
    case "proposed":
      return {
        label: "proposed",
        pill: "bg-primary-soft text-link",
        dot: "bg-link",
      };
    case "rolled_back":
      return {
        label: "rolled_back",
        pill: "bg-status-blocked-soft text-status-blocked",
        dot: "bg-status-blocked",
      };
    case "skipped_insufficient_data":
      return {
        label: "skipped_insufficient_data",
        pill: "bg-amber-soft text-amber",
        dot: "bg-amber",
      };
    case "keep":
      return {
        label: "keep",
        pill: "bg-secondary text-secondary-foreground",
        dot: "bg-muted-foreground",
      };
    default:
      return {
        label: "unknown",
        pill: "bg-status-open-soft text-status-open",
        dot: "bg-status-open",
      };
  }
}

function DecisionPill({ decision }: { decision: AutotuneDecision }) {
  const tone = decisionTone(decision);
  return (
    <span
      className={cn(
        "inline-flex h-5.5 items-center gap-1.5 rounded-full px-2 font-mono text-xs font-[550] whitespace-nowrap",
        tone.pill,
      )}
    >
      <span className={cn("size-1.75 flex-none rounded-full", tone.dot)} aria-hidden="true" />
      {tone.label}
    </span>
  );
}

function modeBadgeVariant(mode: AutotuneMode): "ok" | "accent" | "outline" {
  switch (mode) {
    case "apply":
      return "ok";
    case "propose":
      return "accent";
    default:
      return "outline";
  }
}

function formatInterval(secs: number): string {
  if (secs < 60) return `${secs}s`;
  if (secs < 3600) return `${Math.round(secs / 60)}m`;
  const hours = secs / 3600;
  return Number.isInteger(hours) ? `${hours}h` : `${hours.toFixed(1)}h`;
}

function formatDeltaPct(delta: number | null): string {
  if (delta === null || !Number.isFinite(delta)) return "—";
  const sign = delta > 0 ? "+" : "";
  return `${sign}${delta.toFixed(1)}%`;
}

function policyTransitionLabel(evalItem: SchedulerEvaluation): string {
  if (evalItem.applied_policy_version) {
    return `${evalItem.baseline_policy_version} → ${evalItem.applied_policy_version}`;
  }
  if (evalItem.candidate_policy_version) {
    return `${evalItem.baseline_policy_version} vs ${evalItem.candidate_policy_version}`;
  }
  return evalItem.baseline_policy_version;
}

export function SchedulerAutotuneView({
  data,
  running,
  runError,
  onRun,
}: {
  data: SchedulerEvaluationsResponse;
  running: boolean;
  runError: ApiFailure | null;
  onRun: () => void;
}) {
  const latest = data.evaluations[0] ?? null;

  return (
    <div className="grid gap-4">
      <div className="grid gap-3 rounded-lg border bg-card p-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-xs font-medium text-muted-foreground">Autotune</span>
            <Badge variant={data.enabled ? "ok" : "outline"} shape="tag">
              {data.enabled ? "enabled" : "paused"}
            </Badge>
            <Badge variant={modeBadgeVariant(data.mode)} shape="tag" className="font-mono">
              mode: {data.mode}
            </Badge>
            <span className="text-xs text-muted-foreground tabular-nums">
              every {formatInterval(data.interval_secs)}
            </span>
          </div>
          <Button variant="outline" size="sm" onClick={onRun} disabled={running}>
            {running ? "Running…" : "Run evaluation"}
          </Button>
        </div>

        {runError && <ErrorNotice error={runError} retry={onRun} compact />}

        {latest ? (
          <div className="grid gap-3 border-t pt-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex flex-wrap items-center gap-2">
                <DecisionPill decision={latest.decision} />
                <span className="font-mono text-xs font-medium text-foreground">
                  {policyTransitionLabel(latest)}
                </span>
                {latest.score_delta_pct !== null && (
                  <Badge
                    variant={latest.score_delta_pct >= 5 ? "ok" : "secondary"}
                    shape="tag"
                    className="tabular-nums"
                  >
                    {formatDeltaPct(latest.score_delta_pct)}
                  </Badge>
                )}
                {latest.feedback_task_id && (
                  <Link
                    to="/tasks/$id"
                    params={{ id: latest.feedback_task_id }}
                    className="ident text-xs"
                  >
                    {latest.feedback_task_id}
                  </Link>
                )}
              </div>
              <span className="text-xs text-muted-foreground tabular-nums">
                {latest.sample_runs} runs · {latest.sample_tasks} tasks ({latest.window_days}d) ·{" "}
                <RelTime at={latest.evaluated_at} />
              </span>
            </div>

            {latest.baseline_metrics && latest.candidate_metrics && (
              <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
                <div className="rounded-md border bg-muted px-2.5 py-1.5">
                  <p className="text-2xs text-muted-foreground">p90 wait</p>
                  <p className="text-xs font-semibold text-foreground tabular-nums">
                    {formatSecs(latest.baseline_metrics.p90_wait_secs)} →{" "}
                    {formatSecs(latest.candidate_metrics.p90_wait_secs)}
                  </p>
                </div>
                <div className="rounded-md border bg-muted px-2.5 py-1.5">
                  <p className="text-2xs text-muted-foreground">p50 wait</p>
                  <p className="text-xs font-semibold text-foreground tabular-nums">
                    {formatSecs(latest.baseline_metrics.p50_wait_secs)} →{" "}
                    {formatSecs(latest.candidate_metrics.p50_wait_secs)}
                  </p>
                </div>
                <div className="rounded-md border bg-muted px-2.5 py-1.5">
                  <p className="text-2xs text-muted-foreground">Fair-share Gini</p>
                  <p className="text-xs font-semibold text-foreground tabular-nums">
                    {latest.baseline_metrics.fair_share_gini.toFixed(3)} →{" "}
                    {latest.candidate_metrics.fair_share_gini.toFixed(3)}
                  </p>
                </div>
                <div className="rounded-md border bg-muted px-2.5 py-1.5">
                  <p className="text-2xs text-muted-foreground">Scheduled / Conflicts</p>
                  <p className="text-xs font-semibold text-foreground tabular-nums">
                    {latest.baseline_metrics.tasks_scheduled}→
                    {latest.candidate_metrics.tasks_scheduled} ·{" "}
                    {latest.baseline_metrics.conflict_blocks}→
                    {latest.candidate_metrics.conflict_blocks}
                  </p>
                </div>
              </div>
            )}

            <p className="text-meta text-muted-foreground">
              <PlainText className="whitespace-normal" text={latest.reason} />
            </p>
          </div>
        ) : (
          <p className="border-t pt-3 text-meta text-muted-foreground">
            No automated evaluations recorded yet. The server sweeper runs on its configured cadence
            or you can trigger one now.
          </p>
        )}
      </div>

      {data.evaluations.length > 0 && (
        <div className="overflow-x-auto rounded-lg border bg-card">
          <div className="border-b px-3.5 py-2.5">
            <h3 className="text-xs font-semibold text-subtle-foreground">Evaluation history</h3>
          </div>
          <table className="w-full border-collapse text-left text-meta">
            <thead>
              <tr className="border-b bg-muted text-xs font-medium text-muted-foreground">
                <th className="px-3.5 py-2">Evaluated</th>
                <th className="px-3.5 py-2">Decision</th>
                <th className="px-3.5 py-2">Policies</th>
                <th className="px-3.5 py-2 text-right">Delta</th>
                <th className="px-3.5 py-2 text-right">Sample</th>
                <th className="px-3.5 py-2">Reason</th>
              </tr>
            </thead>
            <tbody className="divide-y tabular-nums">
              {data.evaluations.map((ev) => (
                <tr key={ev.id} className="align-top">
                  <td className="px-3.5 py-2 whitespace-nowrap text-muted-foreground">
                    <RelTime at={ev.evaluated_at} />
                  </td>
                  <td className="px-3.5 py-2">
                    <DecisionPill decision={ev.decision} />
                  </td>
                  <td className="px-3.5 py-2 font-mono text-xs whitespace-nowrap text-foreground">
                    {policyTransitionLabel(ev)}
                  </td>
                  <td className="px-3.5 py-2 text-right whitespace-nowrap text-foreground">
                    {formatDeltaPct(ev.score_delta_pct)}
                  </td>
                  <td className="px-3.5 py-2 text-right whitespace-nowrap text-muted-foreground">
                    {ev.sample_runs}r / {ev.sample_tasks}t
                  </td>
                  <td className="max-w-md min-w-60 px-3.5 py-2 text-muted-foreground">
                    <PlainText className="whitespace-normal" text={ev.reason} />
                    {ev.feedback_task_id && (
                      <>
                        {" "}
                        <Link
                          to="/tasks/$id"
                          params={{ id: ev.feedback_task_id }}
                          className="ident text-xs"
                        >
                          {ev.feedback_task_id}
                        </Link>
                      </>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
