// The only place that talks HTTP. Calls are same-origin; the browser's identity comes from
// the `Tailscale-User-Login` header that `tailscale serve` adds, so nothing extra is sent.

import { array, type Decoder, DecodeError } from "./decode.ts";
import * as s from "./schema.ts";

/** A failed call: the server's `ApiError`, or a client-side failure with the same shape. */
export class ApiFailure extends Error {
  constructor(
    /** HTTP status, or 0 when the server could not be reached. */
    readonly status: number,
    /** `ErrorCode` from the server, or `network` / `timeout` / `bad_response` / `http_<status>`. */
    readonly code: string,
    message: string,
    /** What to do next, when known. */
    readonly next: string | null,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = "ApiFailure";
  }
}

export type Fetch = (input: string, init?: RequestInit) => Promise<Response>;

export interface ApiTimers {
  setTimeout(callback: () => void, ms: number): unknown;
  clearTimeout(handle: unknown): void;
}

export interface ApiOptions {
  timeoutMs?: number;
  timers?: ApiTimers;
}

/** Default per-request timeout in milliseconds (matches the CLI's 20s budget). */
export const REQUEST_TIMEOUT_MS = 20_000;

/** Minimum timeout for `surfaceTask`, exceeding the server's 60s device-RPC budget. */
export const SURFACE_TASK_TIMEOUT_MS = 90_000;

const defaultTimers: ApiTimers = {
  setTimeout: (callback, ms) => globalThis.setTimeout(callback, ms),
  clearTimeout: (handle) => globalThis.clearTimeout(handle as number),
};

const seg = encodeURIComponent;

/** Largest `limit` `GET /v1/tasks` accepts. */
export const MAX_TASKS = 1000;

function query(params: Record<string, string | number | boolean | undefined>): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== "") search.set(key, String(value));
  }
  const text = search.toString();
  return text ? `?${text}` : "";
}

export interface UpdateTaskPatch {
  version: number;
  priority?: s.Priority | undefined;
  size?: (typeof s.TASK_SIZES)[number] | null | undefined;
  rank?: number | null | undefined;
  before?: string | undefined;
  after?: string | undefined;
  cooled?: boolean | undefined;
  status?: s.TaskStatus | undefined;
  reason?: string | undefined;
  auto?: boolean | undefined;
  proposal?: boolean | undefined;
  expedited?: boolean | undefined;
  wait_for_device?: string | null | undefined;
  repo?: string | null | undefined;
}

export function createApi(
  fetchImpl: Fetch = (input, init) => fetch(input, init),
  options: ApiOptions = {},
) {
  const defaultTimeoutMs = options.timeoutMs ?? REQUEST_TIMEOUT_MS;
  const timers = options.timers ?? defaultTimers;

  async function request<T>(
    method: string,
    path: string,
    decode: Decoder<T>,
    body?: unknown,
    timeoutMs = defaultTimeoutMs,
  ): Promise<T> {
    const controller = new AbortController();
    let timedOut = false;
    let rejectTimeout!: (error: ApiFailure) => void;
    const timeoutPromise = new Promise<never>((_, reject) => {
      rejectTimeout = reject;
    });
    timeoutPromise.catch(() => {});
    const timer = timers.setTimeout(() => {
      timedOut = true;
      controller.abort();
      rejectTimeout(timeoutFailure());
    }, timeoutMs);

    let response: Response;
    let text: string;
    try {
      const fetchPromise = (async () =>
        await fetchImpl(path, {
          method,
          credentials: "same-origin",
          signal: controller.signal,
          headers:
            body === undefined
              ? { accept: "application/json" }
              : {
                  accept: "application/json",
                  "content-type": "application/json",
                },
          ...(body === undefined ? {} : { body: JSON.stringify(body) }),
        }))();
      fetchPromise.catch(() => {});
      try {
        response = await Promise.race([fetchPromise, timeoutPromise]);
      } catch (cause) {
        if (cause instanceof ApiFailure) throw cause;
        if (timedOut) throw timeoutFailure(cause);
        throw new ApiFailure(
          0,
          "network",
          "Could not reach the board server.",
          "Check that this device is on the tailnet; the page retries when the connection returns.",
          { cause },
        );
      }

      const textPromise = response.text();
      textPromise.catch(() => {});
      try {
        text = await Promise.race([textPromise, timeoutPromise]);
      } catch (cause) {
        if (cause instanceof ApiFailure) throw cause;
        if (timedOut) throw timeoutFailure(cause);
        throw new ApiFailure(
          0,
          "network",
          "Could not read the board server's response.",
          "Try again; if this keeps happening, check the server connection.",
          { cause },
        );
      }
    } finally {
      timers.clearTimeout(timer);
    }

    if (!response.ok) throw failureFrom(response, text);

    let parsed: unknown;
    try {
      parsed = JSON.parse(text);
    } catch (cause) {
      throw badResponse(response.status, path, "the body is not JSON", cause);
    }
    try {
      return decode(parsed, "");
    } catch (cause) {
      if (cause instanceof DecodeError)
        throw badResponse(response.status, path, cause.message, cause);
      throw cause;
    }
  }

  const get = <T>(path: string, decode: Decoder<T>) => request("GET", path, decode);
  const updateDevice = (name: string, patch: { drain?: boolean; preference?: number }) =>
    request("PATCH", `/v1/admin/devices/${seg(name)}`, s.deviceEntry, patch);

  return {
    health: () => get("/healthz", s.health),
    boards: () => get("/v1/boards", array(s.board)),
    board: (slug: string) => get(`/v1/boards/${seg(slug)}`, s.board),
    setAutopilot: (slug: string, autopilot: boolean) =>
      request("PATCH", `/v1/boards/${seg(slug)}`, s.board, { autopilot }),
    setBoardStatus: (slug: string, status: s.BoardStatus) =>
      request("PATCH", `/v1/boards/${seg(slug)}`, s.board, { status }),
    // The server defaults to 200 tasks; screens ask for its maximum so a busy board is complete.
    tasks: (params: {
      board?: string;
      status?: string;
      owner?: string;
      parent?: string;
      icebox?: boolean;
      limit?: number;
    }) => get(`/v1/tasks${query({ ...params, limit: params.limit ?? MAX_TASKS })}`, array(s.task)),
    /** Cooled Icebox tasks for a board (`GET /v1/tasks?board=<slug>&icebox=true`). */
    listIceboxTasks: (board: string, limit = MAX_TASKS) =>
      get(`/v1/tasks${query({ board, icebox: true, limit })}`, array(s.task)),
    task: (id: string) => get(`/v1/tasks/${seg(id)}`, s.taskDetail),
    updateTask: (id: string, patch: UpdateTaskPatch) =>
      request("PATCH", `/v1/tasks/${seg(id)}`, s.task, { agent: "user", ...patch }),
    surfaceTask: (id: string, body: { device?: string; ask_id?: number } = {}) =>
      request(
        "POST",
        `/v1/tasks/${seg(id)}/surface`,
        s.surfaceTaskResponse,
        body,
        Math.max(defaultTimeoutMs, SURFACE_TASK_TIMEOUT_MS),
      ),
    rankBoardTasks: (board: string, tasks: string[], clearOthers = false) =>
      request("POST", `/v1/boards/${seg(board)}/rank`, s.rankedTasks, {
        agent: "user",
        tasks,
        clear_others: clearOthers,
      }),
    agents: (params: { board?: string; state?: string } = {}) =>
      get(`/v1/agents${query(params)}`, array(s.agent)),
    /** `null` when the agent has not written a handoff yet (404). */
    handoff: async (agentId: string) => {
      try {
        return await get(`/v1/agents/${seg(agentId)}/handoff`, s.handoff);
      } catch (error) {
        if (error instanceof ApiFailure && error.status === 404) return null;
        throw error;
      }
    },
    asks: (params: { status?: string; board?: string }) =>
      get(`/v1/asks${query(params)}`, array(s.ask)),
    ask: (id: number) => get(`/v1/asks/${id}`, s.ask),
    answerAsk: (id: number, answer: string) =>
      request("POST", `/v1/asks/${id}/answer`, s.ask, { answer }),
    secrets: () => get("/v1/secrets", array(s.secretPrompt)),
    secret: (id: string) => get(`/v1/secrets/${seg(id)}`, s.secretPrompt),
    submitSecret: (id: string, values: Record<string, string>) =>
      request("POST", `/v1/secrets/${seg(id)}/submit`, s.secretPrompt, { values }),
    declineSecret: (id: string) =>
      request("POST", `/v1/secrets/${seg(id)}/decline`, s.secretPrompt),
    /** An agent's newest turn endings, newest first (`limit` 1 to 50). */
    agentSaid: (agentId: string, limit?: number) =>
      get(`/v1/agents/${seg(agentId)}/said${query({ limit })}`, array(s.said)),
    events: (params: { since: number; limit?: number; board?: string }) =>
      get(`/v1/events${query(params)}`, s.eventsPage),
    runs: (
      params: {
        board?: string | undefined;
        task?: string | undefined;
        device?: string | undefined;
        agent?: string | undefined;
        kind?: string | undefined;
        origin?: string | undefined;
        state?: string | undefined;
        active?: boolean | undefined;
        limit?: number | undefined;
      } = {},
    ) => get(`/v1/runs${query(params)}`, array(s.run)),
    run: (id: string) => get(`/v1/runs/${seg(id)}`, s.run),
    runEvents: (id: string, params: { after_seq?: number; limit?: number } = {}) =>
      get(`/v1/runs/${seg(id)}/events${query(params)}`, array(s.runEvent)),
    runEventsStreamUrl: (id: string, afterSeq?: number) =>
      `/v1/runs/${seg(id)}/events${query({ after_seq: afterSeq })}`,
    steerRun: (id: string, message: string) =>
      request("POST", `/v1/runs/${seg(id)}/steer`, s.steerRunResponse, { message }),
    cancelRun: (id: string, reason?: string) =>
      request("POST", `/v1/runs/${seg(id)}/cancel`, s.cancelRunResponse, reason ? { reason } : {}),
    devices: () => get("/v1/devices", array(s.deviceEntry)),
    updateDevice,
    setDeviceDrain: (name: string, drain: boolean) => updateDevice(name, { drain }),
    usageBuckets: () => get("/v1/usage/buckets", array(s.usageBucket)),
    deleteUsageBucket: (provider: string, account: string) =>
      request("DELETE", `/v1/usage/${seg(provider)}/${seg(account)}`, s.deleteUsageBucketResponse),
    schedulerStats: (params: { days?: number; board?: string; policy_version?: string } = {}) =>
      get(`/v1/stats/scheduler${query(params)}`, s.schedulerStats),
    schedulerPolicy: (history = false) =>
      get(
        `/v1/scheduler/policy${query(history ? { history: true } : {})}`,
        s.schedulerPolicyResponse,
      ),
    schedulerEvaluations: (limit = 20) =>
      get(`/v1/scheduler/evaluations${query({ limit })}`, s.schedulerEvaluationsResponse),
    runSchedulerEvaluation: () =>
      request("POST", "/v1/scheduler/evaluations/run", s.schedulerEvaluation),
    healthOverview: (days = 7) => get(`/v1/health/overview${query({ days })}`, s.healthOverview),
    refreshHealth: () => request("POST", "/v1/health/refresh", s.healthRefreshResponse),
    schedules: (
      params: {
        host?: string | undefined;
        source?: string | undefined;
        category?: string | undefined;
        status?: string | undefined;
        include_os?: boolean | undefined;
        q?: string | undefined;
      } = {},
    ) => get(`/v1/schedules${query(params)}`, s.scheduleListResponse),
    scheduleHistory: (jobKey: string) =>
      get(`/v1/schedules/${seg(jobKey)}/history`, s.scheduleHistoryResponse),
  };
}

export type Api = ReturnType<typeof createApi>;

function failureFrom(response: Response, text: string): ApiFailure {
  try {
    const body = s.apiError(JSON.parse(text), "");
    return new ApiFailure(response.status, body.code, body.message, body.next);
  } catch {
    // Not an ApiError body, for example a proxy page: describe the HTTP status instead.
    const status = `${response.status} ${response.statusText}`.trim();
    return new ApiFailure(
      response.status,
      `http_${response.status}`,
      `The server answered ${status}.`,
      response.status >= 500 ? "The server may be restarting; try again shortly." : null,
    );
  }
}

function timeoutFailure(cause?: unknown): ApiFailure {
  return new ApiFailure(
    0,
    "timeout",
    "The board server did not answer in time.",
    "Try again; if this keeps happening, check the board server and your tailnet connection.",
    cause === undefined ? undefined : { cause },
  );
}

function badResponse(status: number, path: string, detail: string, cause: unknown): ApiFailure {
  return new ApiFailure(
    status,
    "bad_response",
    `Unexpected response from ${path}: ${detail}.`,
    "The web view may be older than the server; reload the page.",
    { cause },
  );
}

export const api = createApi();
