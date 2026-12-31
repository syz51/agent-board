# agent-board Web UI Brief

Single source of truth for UI Hill-Climb (`web/ui-climb.json`) judging and polish of the
`agent-board` web interface.

## Product North Star

`agent-board` is the shared work board for autonomous AI coding agents and the person who
runs them. Operators open it mostly on desktop (and occasionally on a phone) to:

1. **See what waits on them first** (open asks requiring decisions or approvals on Home and
   Needs you).
2. **Scan active work and board health at a glance** (in-progress Doing/Review tasks,
   board tallies, autopilot state, and live agent handoffs).
3. **Inspect one task deeply and act** (read acceptance checks, notes, findings, and
   evidence; filter a board to find one task cleanly; answer an ask without ambiguity).
4. **Trust failures** (distinguish a server outage from an empty board immediately, without
   duplicate noisy banners).

The interface should feel **calm, dense, effortless, and trustworthy**—a quiet tool in the
spirit of Linear and GitHub where signal dominates chrome.

## Screen & Journey Jobs

- **Home (`/`):** Surfaces waiting asks first, then boards with readable names/slugs and
  single-line task tallies, then in-progress work (Doing/Review) and recent changes.
- **Board (`/boards/factory`):** Edge-to-edge dense rows grouped by collapsible status bands
  (Done collapsed by default), clean tier tabs (`Up Next`, `Proposals`, `Backlog`,
  `Icebox`), and a quiet filter bar that disappears on empty boards (`/boards/sandbox`).
- **Task (`/tasks/factory-12`):** Clear title, status/priority/owner properties, readable
  prose measure, structured notes/findings/evidence, and scannable history.
- **Agents (`/agents`):** Compact two-column scan of who (state, last seen, location
  truncated cleanly with ellipsis) and what they are working on with handoff context.
- **Needs you (`/asks`) & Ask (`/asks/9`):** Asks grouped cleanly with kind color edge,
  scannable question prose, clear options + growing answer field + primary Send button, and
  task/handoff context beside it on desktop or below on phone.
- **Secrets (`/secrets` & `/secrets/$id`):** Tailscale-only fallback queue and single-prompt
  entry cards for ephemeral `request_secret` prompts linked from Telegram notifications,
  showing device, label, reason, TTL, masked inputs, and explicit Submit / Decline controls
  with zero secret persistence.
- **Runs (`/runs` & `/runs/$id`):** Unified managed and interactive run list across devices
  with compact filters (active, origin, kind, device, board, state) and a detail view with
  streaming events plus steer/cancel actions.
- **Health (`/health`):** Unified fleet and system health screen combining host posture,
  device status/capacity/drain controls, usage quota buckets, and scheduler telemetry /
  autotune evaluations.
- **Schedules (`/schedules`):** Cross-machine scheduled-job list and timeline (`launchd`,
  `systemd`, `crontab`, host schedules) with host/category/status filters, OS-job toggle,
  and per-job run history dialog.
- **Empty board (`/boards/sandbox`):** Calm empty state with no dead filter bar.
- **Server down (`outage`):** Connection banner warns once while the failed view renders a
  neutral error-tinted placeholder (never mimicking an empty board) with a clear Try again
  action.
- **Filter-to-task journey (`board-filter-and-open`):** Typing in the board search field
  narrows visible rows cleanly without layout jank or clipped controls, and clicking a
  matching task opens its detail view with coherent navigation state.

## Visual Taste & Hierarchy Goals

- **Quiet density & single alignment:** Tinted sidebar + inset content panel with subtle
  outline elevation; edge-to-edge lists aligned to one consistent gutter (`--gutter`).
- **Status without color alone:** Every status pairs a distinct shape/dot and explicit word
  (e.g. "3 done 1 review"), never relying on color alone.
- **Restrained surfaces & color:** Cool neutral greys, graphite primary actions, amber only
  for what waits on the user (Needs you / board ask counts), and one calm accent signal for
  links, selection, and unseen marks across both light and dark themes.
- **Phone usability:** Comfortable touch targets (`>= 40px`), readable wrapping without
  horizontal overflow, and clean top-bar / bottom-tab navigation on narrow screens.

## Project-Specific Anti-Patterns

- Wrapping list rows in redundant nested cards or heavy drop shadows that waste vertical
  density.
- Truncating board names or slugs mid-word without a clean second line or ellipsis + full
  context.
- Color-only status indicators lacking shape or text labels.
- Making a server outage look like an empty board, or stacking duplicate error alerts while
  the connection banner is already shown.
- Hard-clipped text, overlapping interactive controls, clipped popovers/dialogs, or broken
  keyboard focus rings.

## Unrestricted Design Evolution

Themes, color palettes, typography, spacing, layout structure, and component composition are
free to evolve—including bold `--structural` redesigns—so long as every change better serves
the Product North Star, passes all deterministic Layer 1 UX physics and binary `jobChecks`,
and preserves internal coherence across all screens, journeys, and light/dark themes.
