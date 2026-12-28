import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { getRouteApi, Link } from "@tanstack/react-router";
import { useId, useMemo, useState } from "react";
import { api, type ApiFailure } from "@/api/client.ts";
import type { SecretFieldSpec, SecretPrompt } from "@/api/schema.ts";
import { Badge } from "@/components/ui/badge.tsx";
import { Button } from "@/components/ui/button.tsx";
import { Input } from "@/components/ui/input.tsx";
import { Label } from "@/components/ui/label.tsx";
import { cn } from "@/lib/utils.ts";
import { fetching, queries } from "@/live/query.ts";
import { PlainText } from "@/text/markdown.tsx";
import {
  Crumbs,
  Empty,
  ErrorNotice,
  PageHeader,
  QueryFrame,
  RelTime,
  useTitle,
} from "@/ui/common.tsx";
import { Icon } from "@/ui/icons.tsx";

const secretRoute = getRouteApi("/secrets/$id");

/** Validates that an optional external sign-in URL uses http:// or https://. */
export function safeExternalUrl(raw: string | null): string | null {
  if (!raw) return null;
  try {
    const parsed = new URL(raw);
    if (parsed.protocol === "https:" || parsed.protocol === "http:") return parsed.href;
    return null;
  } catch {
    return null;
  }
}

/** Normalized fields for rendering: an empty `fields` list renders one required `value` input. */
export function effectiveSecretFields(prompt: SecretPrompt): SecretFieldSpec[] {
  if (prompt.fields.length > 0) return prompt.fields;
  return [{ name: "value", label: prompt.label || "Secret", optional: false }];
}

function formatTtl(seconds: number): string {
  if (seconds >= 3600 && seconds % 3600 === 0) return `${seconds / 3600}h`;
  if (seconds >= 60 && seconds % 60 === 0) return `${seconds / 60}m`;
  return `${seconds}s`;
}

/** `/secrets`: active Tailscale-only ephemeral secret requests awaiting entry. */
export function SecretsScreen() {
  useTitle("Secret requests");
  const secrets = useQuery(queries.secrets());

  return (
    <>
      <Crumbs current="Secret requests">
        <Link to="/asks">Needs you</Link>
      </Crumbs>
      <PageHeader
        title="Secret requests"
        sub="Ephemeral credentials delivered directly over Tailscale to the requesting host — never stored in SQLite or chat."
      />
      <QueryFrame query={secrets} label="Loading secret requests">
        {(list) => {
          if (list.length === 0) {
            return (
              <Empty title="No pending secret requests" icon="lock">
                When an agent calls request_secret while away from a local desktop prompt, its
                time-bounded card appears here.
              </Empty>
            );
          }
          return (
            <div className="grid gap-3">
              {list.map((prompt) => (
                <SecretCard key={prompt.request_id} prompt={prompt} />
              ))}
            </div>
          );
        }}
      </QueryFrame>
    </>
  );
}

/** `/secrets/$id`: the Tailscale-only fallback card linked from Telegram notifications. */
export function SecretScreen() {
  const { id } = secretRoute.useParams();
  const valid =
    /^[A-Za-z0-9_.-]{1,64}$/.test(id) && id !== "." && id !== ".." && !id.includes("..");
  const prompt = useQuery({ ...queries.secret(id), enabled: valid });
  const heading = prompt.data ? `Secret · ${prompt.data.label}` : `Secret request`;
  useTitle(heading);

  return (
    <>
      <Crumbs
        current={
          prompt.data ? <PlainText className="whitespace-normal" text={prompt.data.label} /> : id
        }
      >
        <Link to="/asks">Needs you</Link>
        <Link to="/secrets">Secrets</Link>
      </Crumbs>
      <PageHeader
        title={
          prompt.data ? (
            <>
              Secret · <PlainText className="whitespace-normal" text={prompt.data.label} />
            </>
          ) : (
            "Secret request"
          )
        }
        sub="Tailscale-only ephemeral delivery directly to the target host. Never persisted in SQLite, transcripts, or Telegram."
      />
      {valid ? (
        <QueryFrame query={prompt} label="Loading secret request">
          {(data) => <SecretCard prompt={data} standalone />}
        </QueryFrame>
      ) : (
        <Empty title={`“${id}” is not a valid secret request id`} icon="lock">
          Open the link from Telegram or check active requests under Secrets.
        </Empty>
      )}
    </>
  );
}

export function SecretCard({
  prompt,
  standalone = false,
}: {
  prompt: SecretPrompt;
  standalone?: boolean;
}) {
  const fields = useMemo(() => effectiveSecretFields(prompt), [prompt]);
  const signInLink = useMemo(() => {
    const href = safeExternalUrl(prompt.url);
    return href ? { href, host: new URL(href).host } : null;
  }, [prompt.url]);

  return (
    <article
      className={cn(
        "relative grid gap-3 overflow-hidden rounded-lg border bg-card px-4 pt-3.5 pb-4",
        "before:absolute before:inset-y-0 before:left-0 before:w-[3px]",
        prompt.status === "pending" ? "before:bg-amber" : "before:bg-input",
      )}
      data-status={prompt.status}
    >
      <header className="flex flex-wrap items-center gap-x-3 gap-y-1.5 text-meta">
        <span className="inline-flex items-center gap-1.5 font-semibold text-amber">
          <Icon name="lock" className="size-3.5" />
          Secret
        </span>
        {!standalone && (
          <h2 className="text-sm font-semibold text-foreground">
            <Link className="text-foreground" to="/secrets/$id" params={{ id: prompt.request_id }}>
              <PlainText className="whitespace-normal" text={prompt.label} />
            </Link>
          </h2>
        )}
        <Badge variant="outline" shape="tag">
          {prompt.device}
        </Badge>
        {prompt.agent && <span className="ident text-muted-foreground">{prompt.agent}</span>}
        {prompt.sudo_scope && (
          <Badge variant="outline" shape="tag">
            <span>
              sudo: <PlainText className="whitespace-normal" text={prompt.sudo_scope} />
            </span>
          </Badge>
        )}
        <span className="text-muted-foreground sm:ml-auto">
          file TTL {formatTtl(prompt.ttl_secs)} · expires <RelTime at={prompt.expires_at} />
        </span>
      </header>

      <p className="text-sm leading-normal text-foreground">
        <PlainText text={prompt.reason} />
      </p>

      {signInLink && (
        <p className="flex flex-wrap items-center gap-x-1.5 gap-y-0.5 text-meta">
          <a
            href={signInLink.href}
            target="_blank"
            rel="noopener noreferrer nofollow"
            referrerPolicy="no-referrer"
            className="inline-flex items-center gap-1 font-medium text-link hover:underline"
          >
            Open sign-in page
            <Icon name="external" className="size-3.5" />
          </a>
          <span className="link-target text-muted-foreground" title={signInLink.href}>
            ({signInLink.host})
          </span>
        </p>
      )}

      {prompt.status === "pending" && <SecretEntryForm prompt={prompt} fields={fields} />}
      {prompt.status === "saved" && (
        <div className="grid gap-1 rounded-sm bg-status-ready-soft px-3.5 py-3">
          <p className="text-meta font-semibold text-status-ready">
            Delivered securely to {prompt.device}
          </p>
          <p className="text-meta text-muted-foreground">
            Stored only as a local 0600 file on {prompt.device} (TTL {formatTtl(prompt.ttl_secs)}).
            No secret bytes were saved on the board server.
          </p>
        </div>
      )}
      {prompt.status === "declined" && (
        <p className="text-meta text-muted-foreground">You declined this secret request.</p>
      )}
      {prompt.status === "cancelled" && (
        <p className="text-meta text-muted-foreground">
          This secret request was cancelled or answered locally.
        </p>
      )}
      {prompt.status === "timed_out" && (
        <p className="text-meta text-muted-foreground">
          This secret request expired before it was answered.
        </p>
      )}
    </article>
  );
}

function SecretEntryForm({ prompt, fields }: { prompt: SecretPrompt; fields: SecretFieldSpec[] }) {
  const baseId = useId();
  const queryClient = useQueryClient();
  const [values, setValues] = useState<Record<string, string>>(() =>
    Object.fromEntries(fields.map((f) => [f.name, ""])),
  );
  const [revealed, setRevealed] = useState<Record<string, boolean>>({});
  const [missingFieldLabel, setMissingFieldLabel] = useState<string | null>(null);

  const submitMutation = useMutation<SecretPrompt, ApiFailure, Record<string, string>>({
    mutationFn: fetching((payload: Record<string, string>) =>
      api.submitSecret(prompt.request_id, payload),
    ),
    onSuccess: (updated) => {
      // Clear plaintext from React component memory immediately after delivery.
      setValues(Object.fromEntries(fields.map((f) => [f.name, ""])));
      setRevealed({});
      queryClient.setQueryData(queries.secret(prompt.request_id).queryKey, updated);
      void queryClient.invalidateQueries({ queryKey: queries.secrets().queryKey });
    },
  });

  const declineMutation = useMutation<SecretPrompt, ApiFailure, void>({
    mutationFn: fetching(() => api.declineSecret(prompt.request_id)),
    onSuccess: (updated) => {
      setValues(Object.fromEntries(fields.map((f) => [f.name, ""])));
      setRevealed({});
      queryClient.setQueryData(queries.secret(prompt.request_id).queryKey, updated);
      void queryClient.invalidateQueries({ queryKey: queries.secrets().queryKey });
    },
  });

  const busy = submitMutation.isPending || declineMutation.isPending;

  const handleSubmit = (event: React.FormEvent) => {
    event.preventDefault();
    if (busy) return;
    const payload: Record<string, string> = {};
    for (const field of fields) {
      const val = values[field.name] ?? "";
      if (!val && !field.optional) {
        setMissingFieldLabel(field.label);
        return;
      }
      if (val) payload[field.name] = val;
    }
    setMissingFieldLabel(null);
    submitMutation.mutate(payload);
  };

  return (
    <form className="grid gap-3 border-t pt-3" noValidate onSubmit={handleSubmit}>
      <div className="grid gap-2.5">
        {fields.map((field) => {
          const inputId = `${baseId}-${field.name}`;
          const isShown = Boolean(revealed[field.name]);
          return (
            <div key={field.name} className="grid gap-1.5">
              <div className="flex items-center justify-between gap-2">
                <Label htmlFor={inputId} className="text-meta font-medium text-subtle-foreground">
                  <PlainText className="whitespace-normal" text={field.label} />
                  {field.optional && (
                    <span className="ml-1 font-normal text-muted-foreground">(optional)</span>
                  )}
                </Label>
                <button
                  type="button"
                  className="text-xs font-medium text-muted-foreground hover:text-foreground"
                  onClick={() =>
                    setRevealed((prev) => ({ ...prev, [field.name]: !prev[field.name] }))
                  }
                >
                  {isShown ? "Hide" : "Show"}
                </button>
              </div>
              <Input
                id={inputId}
                name={field.name}
                type={isShown ? "text" : "password"}
                autoComplete="off"
                autoCorrect="off"
                autoCapitalize="off"
                spellCheck={false}
                required={!field.optional}
                value={values[field.name] ?? ""}
                onChange={(event) => {
                  const next = event.currentTarget.value;
                  setValues((prev) => ({ ...prev, [field.name]: next }));
                  if (missingFieldLabel) setMissingFieldLabel(null);
                }}
              />
            </div>
          );
        })}
      </div>

      {missingFieldLabel && (
        <p className="text-meta font-medium text-error" role="alert">
          Enter a value for <PlainText className="whitespace-normal" text={missingFieldLabel} />.
        </p>
      )}
      {submitMutation.error && <ErrorNotice error={submitMutation.error} compact />}
      {declineMutation.error && <ErrorNotice error={declineMutation.error} compact />}

      <div className="flex flex-wrap items-center gap-2.5">
        <Button type="submit" disabled={busy}>
          {submitMutation.isPending ? "Delivering…" : `Deliver to ${prompt.device}`}
        </Button>
        <Button
          type="button"
          variant="outline"
          disabled={busy}
          onClick={() => declineMutation.mutate()}
        >
          {declineMutation.isPending ? "Declining…" : "Decline"}
        </Button>
        <span className="inline-flex items-center gap-1 text-meta text-muted-foreground sm:ml-auto">
          <Icon name="shield" className="size-3.5" />
          0600 ephemeral file only · never stored in SQLite
        </span>
      </div>
    </form>
  );
}
