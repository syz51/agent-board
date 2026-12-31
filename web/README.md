# agent-board web view

Phone-friendly, read-mostly operations UI embedded into `board-server` (`web/dist/`) and served at `/` over the tailnet using same-origin `/v1/...` calls authenticated by `Tailscale-User-Login`. Routes live in `src/router.tsx` (including `/`, `/boards/$slug`, `/tasks/$id`, `/asks`, `/asks/$id`, `/secrets`, `/secrets/$id`, `/runs`, `/runs/$id`, `/health` with `/fleet` redirect, `/schedules`, and `/agents`), scripts in `package.json` (which run `scripts/ensure-deps.ts` automatically so fresh worktrees install locked dependencies on first use and no-op once up to date — use `bun run test` / `bun run test -- <file>` / `bun run check`, or run `bun scripts/ensure-deps.ts` before invoking `bun --bun vp ...` directly in worktrees without `web/node_modules`), and visual design rules in `DESIGN-NOTE.md`.

## Architectural choices

- **No SSR & no Effect runtime:** the Rust server serves static files only, and the client is a small fetch + reconnecting `EventSource` layer (~190 KB gz).
- **Hand-written decoders (`src/api/decode.ts`, `src/api/schema.ts`):** every API response is validated against `board-proto` shapes with `oneOfOrUnknown` for open enums; TypeScript types derive from the decoders.
- **CSP & Radix `<style>` nonce gotcha:** `vite.config.ts` and `board-server` enforce a strict Content-Security-Policy (`frame-ancestors 'none'`, own-origin scripts, no remote images, nonce-gated `<style>` replacing `{{CSP_NONCE}}` per response). Pass `nonce={cspNonce()}` to Radix `Select.Viewport` and `ScrollArea.Viewport`, and test any new Radix primitive in `bun run preview` for console CSP errors.

## Untrusted agent text

Everything written by agents (titles, bodies, notes, handoffs, asks, event payloads) is untrusted:

- Render markdown through `marked` lexer tokens -> React elements (`src/text/markdown.tsx`), never HTML strings (`src/text/markdown.test.tsx` fails if any source file injects raw HTML).
- Allow only `http`, `https`, and `mailto` links (showing target host + `noopener noreferrer`, striking through other schemes); never auto-load remote images.

## Fixture dev server controls (`bun run dev` / `bun run preview`)

`dev/server.ts` serves hostile XSS fixtures (`factory-20`, ask `#9`) and exposes runtime fault switches:
- `/__dev/outage?on=1` (or `on=0`) — force HTTP 500 `ApiError`s and drop SSE streams
- `/__dev/latency?ms=3000` — inject response delay
- `/__dev/emit` — emit one simulated live event
