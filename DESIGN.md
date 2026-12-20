# Design System: Columbina

## 1. Visual Theme & Atmosphere

Columbina uses **Soft Structuralism with Architectural Precision**. The interface feels like a calm, machined desktop instrument rather than a marketing template or crowded server console: cool mineral off-white surfaces in light mode, cool obsidian slate in dark mode, concentric Double-Bezel enclosures, tactile pill actions with nested icon wells, and disciplined monospace readouts for operational state.

A fixed, non-interactive film-grain texture (`opacity: 0.022`) softens digital flatness without hurting legibility. Surfaces never invert mid-page (no dark terminal box dropped into a light canvas). Status dots appear only for real daemon health in the app sidebar.

### Tunable Dials

| Surface | Variance | Motion | Density | Layout Shell |
| --- | :---: | :---: | :---: | --- |
| Desktop App GUI (`internal/desktop/static/`) | 5 | 5 | 6 | Sticky left sidebar (`256px`) + workspace |
| Coordinator Dashboard (`internal/dashboard/static/`) | 5 | 5 | 6 | Sticky left sidebar (`244px`) + scrollspy workspace |
| Landing Page (`docs/site/`) | 7 | 6 | 4 | Detached floating pill nav + asymmetric editorial grid |

## 2. Color Palette & Roles

One neutral family (cool slate) and one calibrated accent (**Cobalt `#3459C7`**, HSL `225deg 59% 49%`, saturation below 80%). Pure `#000000` and pure `#FFFFFF` are never used. Both modes respect `prefers-color-scheme` and support an explicit `[data-theme="light" | "dark"]` toggle.

### Light Mode

| Token | Value | Functional Role |
| --- | --- | --- |
| `--canvas` | `#F5F6F9` | Page and workspace ground |
| `--rail` | `#ECEEF3` | Left sidebar rail ground |
| `--surface` | `#FCFCFD` | Inner bezel core cards, panels, dialogs, table shells |
| `--surface-recessed` | `#E8ECF3` | Code wells, endpoint strips, install commands, inputs |
| `--bezel-bg` | `rgba(15, 23, 42, 0.032)` | Outer tray fill of Double-Bezel enclosures |
| `--bezel-ring` | `rgba(15, 23, 42, 0.075)` | Hairline outer border on Double-Bezel trays |
| `--hairline` | `rgba(15, 23, 42, 0.09)` | Structural row dividers and column rules |
| `--ink` | `#14171F` | Primary headings, labels, values (> 16:1 on `--surface`) |
| `--ink-2` | `#434C5E` | Body copy, descriptions (> 8.1:1 on `--surface`) |
| `--ink-muted` | `#5C667A` | Metadata, table headers, hints (>= 5.2:1 on `--surface`) |
| `--accent` | `#3459C7` | Primary pill CTA fill (`#FCFCFD` text = 6.0:1) |
| `--accent-ink` | `#3459C7` | Active nav text, links, focus ring (6.0:1 on `--surface`) |
| `--accent-hover` | `#2A4AB0` | Hover state for primary cobalt controls |
| `--accent-soft` | `rgba(52, 89, 199, 0.10)` | Active sidebar item and subtle highlight wash |
| `--ok-ink` / `--ok-bg` / `--ok-border` | `#176B3A` / `#E8F5ED` / `#BDDDC9` | Running, idle, healthy, completed state |
| `--warn-ink` / `--warn-bg` / `--warn-border` | `#8A4F08` / `#FCF3E3` / `#E9CFA0` | Paused, draining, queued, yielded, single-replica warning |
| `--danger-ink` / `--danger-bg` / `--danger-border` | `#A32626` / `#FCECEC` / `#EBBBBB` | Revoked, failed, unhealthy, canceled, destructive action |
| `--shadow-ambient` | `0 1px 2px rgba(15, 23, 42, 0.04), 0 10px 28px -14px rgba(15, 23, 42, 0.09)` | Cool-slate tinted elevation shadow |

### Dark Mode

| Token | Value | Functional Role |
| --- | --- | --- |
| `--canvas` | `#0D0F14` | Cool off-black obsidian page and workspace ground |
| `--rail` | `#11141B` | Left sidebar rail ground |
| `--surface` | `#161A23` | Inner bezel core cards, panels, dialogs, table shells |
| `--surface-recessed` | `#0E1118` | Code wells, endpoint strips, install commands, inputs |
| `--bezel-bg` | `rgba(255, 255, 255, 0.028)` | Outer tray fill of Double-Bezel enclosures |
| `--bezel-ring` | `rgba(255, 255, 255, 0.075)` | Hairline outer border on Double-Bezel trays |
| `--hairline` | `rgba(255, 255, 255, 0.085)` | Structural row dividers and column rules |
| `--ink` | `#F1F3F7` | Primary headings, labels, values |
| `--ink-2` | `#A9B2C3` | Body copy, descriptions |
| `--ink-muted` | `#8893A8` | Metadata, table headers, hints (>= 5.4:1 on `--surface`) |
| `--accent` | `#3459C7` | Primary pill CTA fill (`#FCFCFD` text = 6.0:1) |
| `--accent-ink` | `#7C9DF2` | Active nav text, links, focus ring (>= 6.8:1 on `--surface`) |
| `--accent-hover` | `#4168D8` | Hover state for primary cobalt controls |
| `--accent-soft` | `rgba(124, 157, 242, 0.14)` | Active sidebar item and subtle highlight wash |
| `--ok-ink` / `--ok-bg` / `--ok-border` | `#72D69A` / `rgba(34, 155, 86, 0.16)` / `rgba(114, 214, 154, 0.25)` | Running, idle, healthy, completed state |
| `--warn-ink` / `--warn-bg` / `--warn-border` | `#F2B963` / `rgba(217, 138, 28, 0.16)` / `rgba(242, 185, 99, 0.28)` | Paused, draining, queued, yielded, single-replica warning |
| `--danger-ink` / `--danger-bg` / `--danger-border` | `#F58F8F` / `rgba(214, 65, 65, 0.18)` / `rgba(245, 143, 143, 0.28)` | Revoked, failed, unhealthy, canceled, destructive action |
| `--shadow-ambient` | `0 1px 2px rgba(0, 0, 0, 0.35), 0 14px 32px -12px rgba(0, 0, 0, 0.55)` | Dark ambient depth shadow |

## 3. Typography Rules

Both font families are **self-hosted variable WOFF2 binaries** (SIL OFL, zero CDN calls, zero external network dependencies inside the Desktop App and Dashboard):

- **Display & UI Sans:** `Geist` (`./fonts/geist-latin.woff2`, variable weight `100 900`, `font-display: swap`).
  - Display headings: weight `500` or `600`, tight tracking (`-0.03em`), line height `1.08` to `1.15`, `text-wrap: balance`.
  - Body text: `15px`-`16px`, line height `1.55`, constrained to `max-width: 65ch`, `text-wrap: pretty`.
  - Section headers and UI labels use sentence case rather than stacked all-caps labels.
- **Technical Monospace:** `Geist Mono` (`./fonts/geist-mono-latin.woff2`, variable weight `100 900`, `font-display: swap`).
  - Used for all metric values, IP addresses, CA fingerprints, worker/job IDs, timestamps, ports, and install commands with `font-variant-numeric: tabular-nums`.
- **Banned Families:** `Inter`, `Roboto`, `Arial`, `Helvetica`, Open Sans, and serif fonts inside operational dashboards.

## 4. Shape Consistency Lock & Component Stylings

- **Double-Bezel Enclosures (`.bezel` > `.bezel-core`):** Major panels, role cards, forms, and bento cells sit inside a machined outer tray (`border-radius: 20px`, `padding: 5px`, `--bezel-bg`, `1px solid --bezel-ring`) framing a concentric inner surface (`border-radius: 15px`, `--surface`, subtle top inner highlight, `--shadow-ambient`).
- **Inputs, Recessed Wells, Nav Items:** `border-radius: 10px`. Labels sit strictly above inputs (`gap: 6px`); no placeholder-only labels. Invalid inputs highlight via `:user-invalid` after interaction.
- **Metadata & Status Tags:** Square-soft `border-radius: 6px` (`Geist Mono` for host/version tags) so they visually stay subordinate to interactive pill buttons.
- **Buttons & Button-in-Button CTAs:** All buttons use `border-radius: 9999px` with crisp one-line labels and tactile `:active { transform: scale(0.98); }`. Primary action pills with trailing icons nest the icon inside a concentric `26px` circular well flush with the right inner padding (`transition: transform 280ms cubic-bezier(0.32, 0.72, 0, 1)`).
- **Icons:** Official **Phosphor Light** (`@phosphor-icons/core`, MIT license) inlined as uniform `18px` / `16px` / `14px` SVGs with `fill="currentColor"`. No thick-stroked Lucide/Material icons and no hand-rolled icon paths.
- **Loading, Empty & Error States:** Metrics render a subtle skeleton shimmer (`[data-loading="true"]`) until live data loads. Empty panels and tables render composed empty-state messages with next actions. Errors display inline inside forms or via quiet toast notifications (no `window.alert()`, no exclamation marks).
- **Dialogs:** Native `<dialog>` elements with `border-radius: 15px`, top-layer `@starting-style` + `transition-behavior: allow-discrete` + `overlay` transitions, and `overscroll-behavior: contain`.

## 5. Layout Principles

- **Desktop App & Dashboard:** Persistent left sidebar (`256px` Desktop App, `244px` Dashboard) with vertical icon+label navigation, live status dock, Run on Boot switch, theme toggle, and Quit/primary actions. On viewports `<= 860px`, the sidebar transforms into a smooth slide-over drawer with backdrop, menu trigger (`aria-expanded` / `aria-controls`), Escape dismissal, and `inert` background workspace.
- **Landing Page:** Centered detached floating pill navbar (`max-width: 980px`, `58px` height, frosted glass with solid fallback under `prefers-reduced-transparency`), asymmetric split hero fitting inside a `1440x900` initial viewport, 3-cell asymmetric architecture bento (no 3-equal-card rows, no 3-row zigzag), hairline-divided 1+2 reading notes layout, and asymmetric closing split.
- **Viewport Stability:** Full-height shells use `min-height: 100dvh` (never `100vh`). All interactive mobile targets meet `>= 44px` height where touch-operated. No horizontal scroll overflow at `1440px` or `390px`.

## 6. Motion & Interaction

- **Curves:** `cubic-bezier(0.32, 0.72, 0, 1)` for drawers, buttons, switches, and dialog top-layer motion; `cubic-bezier(0.16, 1, 0.3, 1)` for tab/section entry reveals. Never `linear` or default `ease-in-out` on UI transitions.
- **Compositor Safety:** Animate strictly `transform` and `opacity` (plus `overlay` / `display` for `<dialog>` top-layer). `backdrop-filter` appears exclusively on the detached floating nav bar on the landing page, never on scrolling content containers.
- **Scroll Discipline:** Scroll reveals use `IntersectionObserver` (landing page) and native CSS `scroll-target-group: auto` with `IntersectionObserver` fallback (Coordinator Dashboard). Zero `window.addEventListener('scroll')` handlers.
- **Reduced Motion:** Spatial motion and shimmers live inside `@media (prefers-reduced-motion: no-preference)` or slow down/settle cleanly under `@media (prefers-reduced-motion: reduce)` so final states are always visible.

## 7. Anti-Patterns (Banned)

- Zero em-dashes (`—`) and zero en-dashes (`–`) anywhere in visible copy, headings, labels, JS fallbacks, or titles. Use regular hyphens (`-`), colons, commas, or separate sentences.
- Zero emojis and zero exclamation marks in status/success messages.
- Zero `Inter`, `Roboto`, `Arial`, `Helvetica`, or CDN font `<link>` tags.
- Zero AI purple/neon glows, gradient display text, or mid-page light/dark inversions.
- Zero 3-equal-card feature grids, zero 3-consecutive zigzag rows, zero fake hand-coded `<div>` screenshots, zero hand-rolled decorative topology SVGs.
- Zero hero version pills, zero trust micro-strips inside heroes, zero overlay pills on images, zero decorative colored dots, zero section-number eyebrows (`01 / ...`), zero scroll cues.
