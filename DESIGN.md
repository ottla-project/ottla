---
version: alpha
name: Console
description: >-
  A dense, flat, square-cornered operations console where people supervise
  automated agents and review the items they process. Zinc greys carry the
  structure. One accent color marks where you are and what needs action. Four
  muted status colors carry the state of runs and items.
colors:
  # Accent. Swap these four values to change the accent (see "Colors").
  primary: "#002BFF"
  primary-hover: "#0022CC"
  primary-subtle: "#EEF2FF"
  on-primary: "#FFFFFF"
  # Neutrals (zinc scale, same values as the wireframe CSS variables)
  canvas: "#FFFFFF"
  block: "#F4F4F5"
  block-2: "#E4E4E7"
  line: "#D4D4D8"
  line-strong: "#A1A1AA"
  ink: "#18181B"
  ink-hover: "#3F3F46"
  ink-2: "#52525B"
  ink-3: "#636369"
  # Status (text and marks only; the -subtle tints are backgrounds)
  success: "#15803D"
  success-subtle: "#F0FDF4"
  warning: "#B45309"
  warning-subtle: "#FFFBEB"
  danger: "#B91C1C"
  danger-subtle: "#FEF2F2"
  # Syntax (code text only; dark values are in "Colors")
  syn-string: "#0F766E"
  syn-number: "#A21CAF"
  syn-keyword: "#6D28D9"
  syn-comment: "#52525B"
typography:
  display-lg:
    fontFamily: -apple-system, BlinkMacSystemFont, "Segoe UI", "Apple SD Gothic Neo", "Malgun Gothic", system-ui, sans-serif
    fontSize: 28px
    fontWeight: 700
    lineHeight: 1.25
    letterSpacing: -0.01em
  stat-lg:
    fontFamily: -apple-system, BlinkMacSystemFont, "Segoe UI", "Apple SD Gothic Neo", "Malgun Gothic", system-ui, sans-serif
    fontSize: 30px
    fontWeight: 600
    lineHeight: 1.1
    fontFeature: '"tnum"'
  stat-md:
    fontFamily: -apple-system, BlinkMacSystemFont, "Segoe UI", "Apple SD Gothic Neo", "Malgun Gothic", system-ui, sans-serif
    fontSize: 24px
    fontWeight: 600
    lineHeight: 1.2
    fontFeature: '"tnum"'
  headline-lg:
    fontFamily: -apple-system, BlinkMacSystemFont, "Segoe UI", "Apple SD Gothic Neo", "Malgun Gothic", system-ui, sans-serif
    fontSize: 17px
    fontWeight: 600
    lineHeight: 1.35
  headline-md:
    fontFamily: -apple-system, BlinkMacSystemFont, "Segoe UI", "Apple SD Gothic Neo", "Malgun Gothic", system-ui, sans-serif
    fontSize: 15px
    fontWeight: 600
    lineHeight: 1.35
  headline-sm:
    fontFamily: -apple-system, BlinkMacSystemFont, "Segoe UI", "Apple SD Gothic Neo", "Malgun Gothic", system-ui, sans-serif
    fontSize: 13px
    fontWeight: 600
    lineHeight: 1.45
  body-md:
    fontFamily: -apple-system, BlinkMacSystemFont, "Segoe UI", "Apple SD Gothic Neo", "Malgun Gothic", system-ui, sans-serif
    fontSize: 13px
    fontWeight: 400
    lineHeight: 1.45
  body-sm:
    fontFamily: -apple-system, BlinkMacSystemFont, "Segoe UI", "Apple SD Gothic Neo", "Malgun Gothic", system-ui, sans-serif
    fontSize: 12px
    fontWeight: 400
    lineHeight: 1.45
  label-md:
    fontFamily: -apple-system, BlinkMacSystemFont, "Segoe UI", "Apple SD Gothic Neo", "Malgun Gothic", system-ui, sans-serif
    fontSize: 12px
    fontWeight: 600
    lineHeight: 1.45
  mono-md:
    fontFamily: ui-monospace, "SF Mono", Menlo, Consolas, monospace
    fontSize: 12px
    fontWeight: 400
    lineHeight: 1.45
  mono-sm:
    fontFamily: ui-monospace, "SF Mono", Menlo, Consolas, monospace
    fontSize: 11px
    fontWeight: 400
    lineHeight: 1.45
  mono-xs:
    fontFamily: ui-monospace, "SF Mono", Menlo, Consolas, monospace
    fontSize: 10px
    fontWeight: 400
    lineHeight: 1.4
rounded:
  none: 0px
  full: 9999px
spacing:
  "2xs": 2px
  xs: 4px
  sm: 6px
  md: 8px
  lg: 12px
  xl: 16px
  2xl: 20px
  3xl: 28px
  4xl: 40px
  control-sm: 22px
  control-md: 28px
  control-lg: 30px
  topbar: 44px
  tracker: 30px
  sidebar: 228px
components:
  button-primary:
    backgroundColor: "{colors.primary}"
    textColor: "{colors.on-primary}"
    typography: "{typography.body-md}"
    rounded: "{rounded.none}"
    height: "{spacing.control-md}"
    padding: 0 10px
  button-primary-hover:
    backgroundColor: "{colors.primary-hover}"
    textColor: "{colors.on-primary}"
  button-secondary:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink}"
    typography: "{typography.body-md}"
    rounded: "{rounded.none}"
    height: "{spacing.control-md}"
    padding: 0 10px
  button-secondary-hover:
    backgroundColor: "{colors.block}"
    textColor: "{colors.ink}"
  button-quiet:
    backgroundColor: transparent
    textColor: "{colors.ink}"
    height: "{spacing.control-md}"
    padding: 0 10px
  button-small:
    typography: "{typography.body-sm}"
    height: "{spacing.control-sm}"
    padding: 0 6px
  input:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink}"
    typography: "{typography.body-md}"
    rounded: "{rounded.none}"
    height: "{spacing.control-md}"
    padding: 4px 6px
  field-label:
    textColor: "{colors.ink-3}"
    typography: "{typography.mono-sm}"
  topbar:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink}"
    height: "{spacing.topbar}"
    padding: 0 12px
  nav-place:
    textColor: "{colors.ink-2}"
    typography: "{typography.body-md}"
    padding: 0 12px
  nav-place-active:
    textColor: "{colors.ink}"
    typography: "{typography.headline-sm}"
  sidebar:
    backgroundColor: "{colors.block}"
    textColor: "{colors.ink}"
    width: "{spacing.sidebar}"
  sidebar-item-hover:
    backgroundColor: "{colors.block-2}"
    textColor: "{colors.ink}"
  sidebar-item-active:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink}"
    typography: "{typography.headline-sm}"
  sidebar-label:
    textColor: "{colors.ink-2}"
    typography: "{typography.mono-sm}"
  tab:
    textColor: "{colors.ink-2}"
    padding: 6px 12px
  tab-active:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink}"
    typography: "{typography.headline-sm}"
  table-header:
    backgroundColor: "{colors.block}"
    textColor: "{colors.ink}"
    typography: "{typography.label-md}"
    padding: 5px 8px
  table-cell:
    textColor: "{colors.ink}"
    typography: "{typography.body-md}"
    padding: 5px 8px
  table-row-hover:
    backgroundColor: "{colors.block}"
    textColor: "{colors.ink}"
  table-row-selected:
    backgroundColor: "{colors.primary-subtle}"
    textColor: "{colors.ink}"
  choice:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink}"
    height: "{spacing.control-lg}"
    padding: 0 10px
  choice-selected:
    backgroundColor: "{colors.ink}"
    textColor: "{colors.canvas}"
  segment-selected:
    backgroundColor: "{colors.ink}"
    textColor: "{colors.canvas}"
    padding: 2px 9px
  badge:
    backgroundColor: "{colors.primary}"
    textColor: "{colors.on-primary}"
    typography: "{typography.label-md}"
    rounded: "{rounded.full}"
    height: 18px
    padding: 0 6px
  mark:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink}"
    typography: "{typography.mono-sm}"
    rounded: "{rounded.none}"
    padding: 0 4px
  mark-solid:
    backgroundColor: "{colors.ink}"
    textColor: "{colors.canvas}"
  status-running:
    backgroundColor: "{colors.primary-subtle}"
    textColor: "{colors.primary}"
    typography: "{typography.mono-sm}"
    padding: 0 4px
  status-success:
    backgroundColor: "{colors.success-subtle}"
    textColor: "{colors.success}"
    typography: "{typography.mono-sm}"
    padding: 0 4px
  status-warning:
    backgroundColor: "{colors.warning-subtle}"
    textColor: "{colors.warning}"
    typography: "{typography.mono-sm}"
    padding: 0 4px
  status-danger:
    backgroundColor: "{colors.danger-subtle}"
    textColor: "{colors.danger}"
    typography: "{typography.mono-sm}"
    padding: 0 4px
  status-neutral:
    backgroundColor: "{colors.block}"
    textColor: "{colors.ink-2}"
    typography: "{typography.mono-sm}"
    padding: 0 4px
  kbd:
    backgroundColor: "{colors.block}"
    textColor: "{colors.ink}"
    typography: "{typography.mono-sm}"
    padding: 0 4px
  toast:
    backgroundColor: "{colors.ink}"
    textColor: "{colors.canvas}"
    padding: 8px 12px
  toast-action-hover:
    backgroundColor: "{colors.ink-hover}"
    textColor: "{colors.canvas}"
  drawer:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink}"
    width: 640px
  empty-state:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink-2}"
    padding: 28px
  diff-after:
    backgroundColor: "{colors.block-2}"
    textColor: "{colors.ink}"
  link-underline:
    textColor: "{colors.line-strong}"
  divider:
    backgroundColor: "{colors.line}"
---

## Overview

Console is a design system for operations tools where people supervise automated agents. Agents work through queues of items in multi-step tasks, and people approve, send back or correct what the agents produce. People open the console to answer three questions: what is running, what is waiting for me, and what went wrong.

The style is a working tool, not a showcase. It is dense (13px body text, 28px controls), flat (no shadows), square (no rounded corners) and mostly greyscale. Structure comes from 1px borders and two grey fills. Color carries meaning only:

- **Accent (`primary`)**: where you are and the one action to take. Selection, focus, the primary button, the active nav underline, counts that need you, and things that are running right now.
- **Status colors**: the state of an agent run or an item. They appear as small text marks, never as large fills.

If a screen looks colorful, too many things are shouting. A typical screen shows the accent in two or three places at most.

## Colors

### Neutrals

The zinc scale does almost all of the work. The values match the wireframe's CSS variables, so the tokens map 1:1 to the code (`--canvas`, `--block`, `--block-2`, `--line`, `--line-strong`, `--ink`, `--ink-2`, `--ink-3`).

| Token | Role |
|---|---|
| `canvas` | Page, cards, drawers, inputs |
| `block` | Sidebar, table header, hover fill, quiet panels |
| `block-2` | Stronger fill: sidebar hover, highlight, image placeholders, row dividers |
| `line` | Light borders inside a surface: card outlines, section dividers |
| `line-strong` | Structural borders: topbar, panes, inputs, buttons, tabs. Also link underlines |
| `ink` | Body text, headings, strong borders (confirm dialog, picker menu) |
| `ink-hover` | Hover on dark fills (toast actions) |
| `ink-2` | Secondary text, inactive nav and tabs, metadata lines |
| `ink-3` | Mono labels and captions: 5.43:1 on `block` (a hovered row), 4.70:1 on `block-2`. Darker than zinc-500 (`#71717A`, 4.40:1 on `block`) for that reason |

### Accent

`primary` is the accent: **Electric Blue `#002BFF`**. It is a pure, highly saturated blue (7.53:1 on white). Against the zinc greys it is the most vivid thing on the screen, which is why it must stay rare. Four tokens define it:

| Token | Use |
|---|---|
| `primary` | Primary button, focus ring, active nav underline, selected-row bar (3px inset), badge, running status text |
| `primary-hover` | Primary button hover (about 15% darker) |
| `primary-subtle` | Selected row fill, running status background, current-step highlight |
| `on-primary` | Text on `primary` |

Large blue areas are tiring at this saturation. Keep the accent to lines, small fills and text. `primary-subtle` is the only way to tint an area with it.

### Status

Status colors are text colors with a matching tint for the background. They pass AA on both `canvas` and their own tint.

| Token | Means | Example states |
|---|---|---|
| `primary` (shared with the accent) | Live, in motion | Running, In progress, Requested |
| `success` | Finished well | Done, Applied, Completed, Active |
| `warning` | Needs a person | Waiting for review, Needs approval, On hold, Sent back, Flagged |
| `danger` | Failed or refused | Failed, Denied, Not allowed, Stopped (with error) |
| `ink-2` on `block` (neutral) | Idle or out of scope | Paused, Not started, Skipped, Removed |

Domain verdicts (the category an item was classified into) are not health states. Keep them as neutral `mark`s unless a screen exists to triage them.

### Syntax

Code (JSON, TOML, Protobuf, SQL) is the one place with hues outside the accent and status colors. They are text colors only, pass AA on `canvas` and `block`, and avoid green, red, amber and blue so they never read as a status or the accent.

| Token | Marks | Light | Dark |
|---|---|---|---|
| `syn-string` | Strings | `#0F766E` | `#5EEAD4` |
| `syn-number` | Numbers, `true`, `false`, `null` | `#A21CAF` | `#F0ABFC` |
| `syn-keyword` | SQL and Protobuf keywords | `#6D28D9` | `#C4B5FD` |
| `syn-comment` | Comments | `#52525B` | `#A1A1AA` |

Keys and punctuation stay `ink`. An error range keeps its text color and gets a wavy `danger` underline. No bold or italic: the CSS Custom Highlight API paints color and underline only.

## Typography

The font is the system UI stack, with Apple SD Gothic Neo and Malgun Gothic for Korean. Monospace (`ui-monospace`, SF Mono) is the second voice. It marks machine-ish text: field labels, metadata, IDs (`ID-1042`), keyboard hints, line numbers and file names.

| Token | Size / weight | Use |
|---|---|---|
| `display-lg` | 28 / 700 | Document title in the editor |
| `stat-lg` | 30 / 600, tabular | One status number on a result page |
| `stat-md` | 24 / 600, tabular | Count tiles |
| `headline-lg` | 17 / 600 | Page title (`h1`) |
| `headline-md` | 15 / 600 | Section title (`h2`), item title |
| `headline-sm` | 13 / 600 | Sub-section (`h3`), active nav, tab or sidebar item |
| `body-md` | 13 / 400 | Default text and controls |
| `body-sm` | 12 / 400 | Small buttons, secondary rows, toast sub-lines |
| `label-md` | 12 / 600 | Table headers, badges |
| `mono-md` | 12 mono | Inline code, IDs |
| `mono-sm` | 11 mono | Field labels, meta, `kbd`, `mark`, status marks |
| `mono-xs` | 10 mono | Image placeholders only |

Rules:

- Weight is 400 or 600. Use 700 only for the editor title and the logo.
- Numbers in tables, tiles and counts use `font-variant-numeric: tabular-nums` and are right-aligned in columns.
- Labels stay in their original case. Do not uppercase them (`text-transform: none` is deliberate).

## Layout

The app is a fixed frame: a topbar (44px), a sidebar (228px) next to the work area, and a tracker bar (30px) at the bottom that expands into a 260px panel. Only the inner panes scroll. The page itself never scrolls.

Common page shapes:

- **Page**: padding `16px 20px 40px`. A header row (title, sub-line, actions) sits above the content.
- **Workspace**: a head with tabs (`12px 20px 0`), then a scroll body (`14px 20px 40px`).
- **List and inspector split**: list `minmax(420px, 44%)`, inspector fills the rest, 1px `line-strong` between them.
- **Three-pane editor**: page list 184px, middle editor, inspector 370px.
- **Drawer**: slides over from the right, 640px (wide: 920px), with a 12% `ink` scrim.

Spacing uses a small scale (2, 4, 6, 8, 12, 16, 20, 28, 40). Use 8px between controls in a row, 12px between blocks, 18–20px above a new section and 40px of bottom padding in scroll areas, so sticky bars do not cover the last row. Controls are 28px high (22px small, 30px for answer choices).

## Elevation & Depth

Console is flat and has no drop shadows. Depth comes from four things, in this order:

1. **Borders**: `line` inside a surface, `line-strong` between structural regions, `ink` for things that float and need attention (picker menu, confirm dialog, backplate).
2. **Fills**: `block` and `block-2` for recessed areas and hover or selection.
3. **Inset bars**: a 3px inset left bar (`box-shadow: inset 3px 0 0`) marks the current item in a list, sidebar or tree. With an accent it uses `primary`. Without one it uses `ink`.
4. **Scrim**: one translucent `ink` layer (`#18181B1F`) behind drawers.

Stacked cards are drawn as offset bordered rectangles, not shadows.

## Shapes

Every box, button, input, tab and card is square (`rounded.none`). That is part of the identity: the console reads as a precise instrument. The only round shape is the count `badge` (`rounded.full`).

Dashed borders mean "placeholder or not real yet": empty states, drop zones, reference images, running agent boxes and agent notes. Do not use dashes for decoration.

## Motion & Micro-interaction

There is no motion. State changes (hover, selection, opening a drawer, toasts) are instant. Keep it that way. Operators move through queues with the keyboard (Enter, Escape, arrow keys) and animation slows that loop. If motion is ever added, keep it under 120ms, limit it to drawers and toasts, and turn it off under `prefers-reduced-motion`.

## Voice & Content Strategy

- **Sentence case everywhere**: "Waiting for review", "Send on its own", "Approve each group", "Save results".
- **States are short participles or phrases** (Running, Paused, Failed, Denied, Skipped). The same word means the same state on every screen.
- **Buttons are verbs**: Approve, Send back, Save results, Cancel.
- **Domain terms stay as the operators say them.** Name tasks and objects with the words the team already uses. Do not invent product-speak synonyms.
- **Mono for facts, sans for sentences.** IDs, timestamps, counts in labels and keyboard keys go in mono.
- Empty states say what is empty and what fills it, in one line, inside a dashed box.

## Components

### Buttons

Square, 28px high, 1px `line-strong` border, `canvas` fill, `block` on hover. **Primary** fills with `primary` and has no visible border. Use one primary button per region. **Quiet** buttons have no border and an underlined label in `line-strong`, for low-stakes actions. **Small** buttons are 22px with 12px text. Disabled buttons drop to 45% opacity with a `not-allowed` cursor.

### Inputs and pickers

28px high, 1px `line-strong` border, square. The label sits above the input in `mono-sm` and `ink-3`. Picker menus float with a 1px `ink` border and no shadow.

### Navigation

- **Topbar places**: text links with a 2px bottom border. Active: `ink` text at 600 weight with a `primary` underline.
- **Sidebar**: `block` background, mono section labels. The active item gets a `canvas` fill and a 3px `primary` inset bar.
- **Tabs**: classic folder tabs. The active tab gets a `line-strong` border on three sides, a `canvas` fill, and covers the bottom rule. Counts follow in mono `ink-3`. Use a `badge` when the count needs action.

### Tables

Full width with collapsed borders. Headers stick, use a `block` fill, `label-md` and a `line-strong` bottom rule. Rows are divided by `block-2`. Hover: `block`. Selected row: `primary-subtle` fill and a 3px `primary` bar on the first cell. A row that just arrived gets a 2px `ink` outline. Number columns are right-aligned and tabular. Dense tables use 3px vertical padding.

### Marks and status

`mark` is the small mono tag (11px, 1px border, 0 4px). Variants: solid (`ink` fill) for strong facts, dashed for not-yet-real. Status marks use the status text color on its tint, with a 1px border in the same text color at about 30% opacity. Agent progress strips are rows of 9×15px boxes: filled means done, dashed means running, grey means stopped. With an accent, running boxes use a `primary` dashed border and failed boxes use `danger`.

### Choices and segments

Answer choices (30px) and segmented controls invert to an `ink` fill when selected. This stays black on purpose: a selected answer is a decision, not navigation.

### Feedback

- **Toast**: an `ink` bar at the bottom center, 360–720px wide, with ghost buttons inside.
- **Confirm**: a centered `canvas` box with a 1px `ink` border, 460px wide.
- **Notice**: an inline 1px `ink` bordered strip above content. Use `warning` text when it asks the user to act.
- **Diff**: removed text is `ink-3` and struck through. Added text gets a `block-2` fill.

## Do's and Don'ts

**Do**

- Use the accent for location, focus and the single next action. Count the accent uses on a screen. Three or fewer is right.
- Pair every status color with its word. Color is never the only signal.
- Keep status color to text and thin marks. Use the `-subtle` tint only as the mark's background.
- Use mono for labels and IDs, and tabular figures for numbers.
- Reference tokens. The wireframe CSS hard-codes `#3f3f46`, `#71717a` and `#d4d4d8` in a few places (primary hover, toast). Point those at `ink-hover`, `ink-3` and `line`.

**Don't**

- Don't fill large areas (panels, rows, headers) with the accent or a status color.
- Don't add shadows, gradients or rounded corners. The flat, square look is intentional.
- Don't put `ink-3` text on anything darker than `block-2`.
- Don't introduce new font sizes. 12.5px (tree) and 10px outside placeholders should fold into `body-sm` and `mono-sm`.
- Don't introduce a second accent hue. New emphasis needs come from the existing accent, `ink` or a status color.
