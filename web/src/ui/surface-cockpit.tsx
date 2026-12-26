import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useContext, useId, useMemo, useState } from "react";
import { type ApiFailure, api } from "@/api/client.ts";
import type { Agent, Ask, SurfaceTaskResponse } from "@/api/schema.ts";
import { Button } from "@/components/ui/button.tsx";
import { NativeSelect, NativeSelectOption } from "@/components/ui/native-select.tsx";
import { fetching, invalidateTags, queries } from "@/live/query.ts";
import { tags } from "@/live/refresh.ts";
import { resolveCockpitLink, ThreadBasesContext } from "@/text/thread-links.ts";
import { ErrorNotice } from "@/ui/common.tsx";
import { Icon } from "@/ui/icons.tsx";

const DEVICE_RPC_FEATURE = "device-rpc-v1";

/**
 * True when an open ask is attached to a task and was raised by a headless / ACP worker
 * (rather than an already-interactive T3 or Orca session), so surfacing it into a live cockpit
 * thread is helpful right on `/asks`.
 */
export function isHeadlessTaskAsk(ask: Ask, agents: ReadonlyMap<string, Agent>): boolean {
  if (ask.status !== "open" || !ask.task) return false;
  if (ask.agent.startsWith("acp:")) return true;
  if (ask.agent.startsWith("t3:") || ask.agent.startsWith("orca:")) return false;
  const info = agents.get(ask.agent);
  if (info?.runtime === "acp") return true;
  return info?.wakeable !== true;
}

export function SurfaceCockpitControl({
  taskId,
  board,
  askId,
  compact = false,
}: {
  taskId: string;
  board: string;
  askId?: number | undefined;
  compact?: boolean;
}) {
  const selectId = useId();
  const queryClient = useQueryClient();
  const threadBases = useContext(ThreadBasesContext);
  const [selectedDevice, setSelectedDevice] = useState("");
  const [result, setResult] = useState<SurfaceTaskResponse | null>(null);

  const devicesQuery = useQuery(queries.devices());
  const eligibleDevices = useMemo(
    () =>
      (devicesQuery.data ?? [])
        .filter(
          (d) =>
            d.status === "online" &&
            d.status_source === "heartbeat" &&
            d.protocol_features.includes(DEVICE_RPC_FEATURE),
        )
        .sort(
          (a, b) =>
            Number(a.drain) - Number(b.drain) ||
            b.preference - a.preference ||
            a.name.localeCompare(b.name),
        ),
    [devicesQuery.data],
  );

  const mutation = useMutation<SurfaceTaskResponse, ApiFailure, void>({
    mutationFn: fetching(() =>
      api.surfaceTask(taskId, {
        ...(selectedDevice ? { device: selectedDevice } : {}),
        ...(askId !== undefined ? { ask_id: askId } : {}),
      }),
    ),
    onSuccess(data) {
      setResult(data);
      void invalidateTags(queryClient, [
        tags.task(taskId),
        tags.tasks,
        tags.asks,
        tags.agents,
        tags.board(board),
        tags.boards,
      ]);
    },
  });

  const resolvedLink = result ? resolveCockpitLink(result.deep_link, threadBases) : null;

  return (
    <div className="grid gap-2" data-slot="surface-cockpit">
      <div className="flex flex-wrap items-center gap-2">
        {eligibleDevices.length > 1 && (
          <NativeSelect
            id={selectId}
            size="sm"
            aria-label="Target device for cockpit"
            className={compact ? "h-7 text-xs" : "h-8 text-xs"}
            disabled={mutation.isPending}
            value={selectedDevice}
            onChange={(event) => setSelectedDevice(event.currentTarget.value)}
          >
            <NativeSelectOption value="">Auto device</NativeSelectOption>
            {eligibleDevices.map((d) => (
              <NativeSelectOption key={d.name} value={d.name}>
                {d.name}
              </NativeSelectOption>
            ))}
          </NativeSelect>
        )}
        <Button
          type="button"
          variant="outline"
          size={compact ? "xs" : "sm"}
          disabled={mutation.isPending}
          onClick={() => mutation.mutate()}
        >
          <Icon name="external" className="size-3.5" />
          {mutation.isPending ? "Opening cockpit…" : "Open in Cockpit"}
        </Button>
      </div>
      {mutation.error && <ErrorNotice error={mutation.error} compact />}
      {result && (
        <div
          className="grid gap-1 rounded-md border bg-muted/50 px-3 py-2 text-meta"
          data-slot="surface-cockpit-result"
        >
          <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
            <span className="font-medium text-foreground">
              Opened in {result.host_kind} on {result.device}
            </span>
            <span className="ident text-muted-foreground">{result.session_id}</span>
          </div>
          {resolvedLink ? (
            <a
              href={resolvedLink.href}
              {...(resolvedLink.external ? { target: "_blank", rel: "noopener noreferrer" } : {})}
              className="inline-flex w-fit items-center gap-1 font-medium text-link underline-offset-4 hover:underline"
            >
              Open cockpit thread
              <Icon name="external" className="size-3" />
            </a>
          ) : (
            result.deep_link && (
              <code className="text-xs break-all text-muted-foreground">{result.deep_link}</code>
            )
          )}
          {result.branch && (
            <span className="text-xs text-muted-foreground">
              Branch: <code className="ident">{result.branch}</code>
            </span>
          )}
        </div>
      )}
    </div>
  );
}
