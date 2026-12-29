# Settings & Connection Hooks

A reference for every Settings section and for connection hooks — the commands,
scripts, or Lua snippets DBFlux runs around a connection's lifecycle.

Open Settings from the command palette (**Open settings**) or the sidebar. The
window is organized into sections down the left side.

| Section | Covers |
|---------|--------|
| [General](#general) | App-wide behavior: startup, refresh, query safety. |
| [Appearance](#appearance) | Theme, accent color, density, language, fonts and scrollbars. |
| [Updates & privacy](#updates--privacy) | Update checks, the changelog, and the optional telemetry levels. |
| [Audit](#audit) | What the audit log captures and how long it's kept. |
| [Environments](#environments) | Environment names, tones and the safety rule of each. |
| [Keybindings](#keybindings) | Browse and change the keymap. |
| [Snippets](#snippets) | Templates inserted into the query editor by prefix or from the picker. |
| [Auth Profiles](#auth-profiles-proxies-ssh-tunnels) | AWS SSO / shared-credentials profiles. |
| [Proxies](#auth-profiles-proxies-ssh-tunnels) | SOCKS5 / HTTP proxy profiles. |
| [SSH Tunnels](#auth-profiles-proxies-ssh-tunnels) | Reusable SSH tunnel profiles. |
| [Services](#services-rpc) | External RPC drivers and auth providers. |
| [Hooks](#connection-hooks) | Reusable connection-hook definitions. |
| [Drivers](#drivers) | Per-driver overrides and settings. |
| About | Version and build information. |

MCP-related sections (Clients, Roles, Policies) appear only when the binary is
built with the `mcp` feature, which is the default; see [AI + MCP
Integration](MCP_AI_INTEGRATION.md).

---

## General

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/settings/general-dark.webp">
  <img src="images/settings/general-light.webp" alt="The Settings window on the General section, showing the editor and startup settings">
</picture>

Save applies the changes at once and writes them to the DBFlux database
(`dbflux.db`, or `dbflux-nightly.db` on a Nightly build without
**Use the stable database**) in the background, so a slow or busy database never freezes the window. The success
message appears once they are on disk. If the write fails, an error says so and
the changes stay applied until DBFlux quits; save again to keep them.

### Editor

| Setting | Default | What it does |
|---------|---------|--------------|
| **Vim mode in editors** | Off | Modal editing in every multi-line editor (code editor, object editor, JSON dialogs, value panel, collection JSON view and pipeline; motions only in read-only viewers): Normal and Insert modes with `h`, `j`, `k`, `l`, `i`, `Escape`, `x`, and `u`. Applies to open editors when you save. See [Vim mode](KEYBOARD.md#vim-mode-opt-in) in the keyboard reference. |
| **Leader key** | Space | The key that starts Vim's leader sequences in Normal and Visual modes, such as the leader then `a` for the pane actions: Space, comma or backslash. Applies to open editors when you save, and leader bindings you changed in **Keybindings** follow it. |
| **Add an alias to table completions** | On | Accepting a table, view or CTE from SQL completion after `FROM` or `JOIN` inserts it with an alias built from the initials of its name: `access_control` becomes `access_control ac`, `public.order_items` becomes `public.order_items oi`. An alias already used in the statement, a reserved word or the name of a known table gets a number (`ac2`). No alias is added when one already follows the cursor, or after `INSERT INTO`. The target of `UPDATE` and `DELETE FROM` is aliased only on databases that accept it there: PostgreSQL and DuckDB, and SQLite and Turso with `AS`. |
| **Write the alias with AS** | Off | Inserts `access_control AS ac` instead of `access_control ac`. |

### Data grid

| Setting | Default | What it does |
|---------|---------|--------------|
| **Show referenced-row labels in foreign-key cells** | Off | Cells that hold a foreign key resolve and show the referenced row's label next to its id. Applies to pages loaded after you save; the row inspector always resolves references. |

### Startup & session

| Setting | Default | What it does |
|---------|---------|--------------|
| **Restore session on startup** | On | Reopen the tabs you had open last time. |
| **Reopen last connections** | Off | Reconnect at startup to the connections that were open when you last quit, and to the ones your restored tabs use. Works whether or not the session is restored. |
| **Default focus** | Sidebar | Where focus lands on launch (Sidebar or the last tab). |
| **Max history entries** | 1000 | Query-history cap (minimum 10). |
| **Auto-save interval (ms)** | 2000 | How often open editors auto-save (minimum 500). A script backed by a file is written to that file; unsaved untitled content is kept in the sessions folder. |

### Refresh & background

| Setting | Default | What it does |
|---------|---------|--------------|
| **Default refresh policy** | Manual | Manual or Interval auto-refresh for data views. |
| **Default refresh interval (seconds)** | 5 | Interval used when the policy is Interval (minimum 1). |
| **Max concurrent background tasks** | 8 | Cap on connection and schema tasks (minimum 1). Running connects, disconnects, connection hooks, database switches, schema loads, refreshes and drops, and key-value scans count toward it. At the cap, a new connect, database switch, schema or table-detail load, or key-value page is refused with a notice until a running task finishes; it is not queued. Queries, data-grid loads, exports, dashboards, mutations and connection tests (**Test connection**) neither count nor are limited. A task being cancelled still counts until it stops. |
| **Pause auto-refresh on error** | On | Stop auto-refreshing a view after it errors. |
| **Auto-refresh only if tab is visible** | Off | Skip refreshing tabs you're not looking at. |

### Notifications

| Setting | Options | Default |
|---------|---------|---------|
| **Toast timeout** | 4 seconds, 8 seconds, 15 seconds, Keep until dismissed | 8 seconds |
| **Error toast timeout** | 8 seconds, 15 seconds, 30 seconds, Keep until dismissed | Keep until dismissed |

**Toast timeout** sets how long a toast stays before it closes on its own.
Success and Info toasts close after it, and Warning toasts after twice it. One
with an action button or a progress bar stays until you dismiss it. **Keep until
dismissed** turns automatic closing off for these three kinds. Pointing at a
toast holds its timer, which resumes when the pointer leaves.

Error toasts do not follow **Toast timeout**. They stay until you dismiss them
unless **Error toast timeout** sets a delay, which also closes those with
buttons such as **Copy**; one with a progress bar stays. Most
errors stay in the audit log or in the notifications center, which keeps the
latest 200 of the session and shows only the summary and the first line of the
cause; one that is in neither cannot be read again once its toast closes.

Toasts stack in the top-right corner of the document area. At most four are
shown at once; older ones fold into an *N more* entry that expands them or
dismisses them together.

**Notify when an MCP agent requests approval** (default on, builds with MCP
support only) shows a desktop notification when an MCP agent creates a pending
approval, or a toast when DBFlux is focused.

### Execution safety (dangerous-query confirmation)

These three settings govern how DBFlux treats risky queries across **all**
drivers and query languages. There is no per-database toggle — the same rules
apply to SQL `DELETE`/`DROP`/`TRUNCATE`, MongoDB `deleteMany`/`drop`, Redis
`FLUSHALL`/`FLUSHDB`, and so on.

| Setting | What it does |
|---------|--------------|
| **Confirm dangerous queries** | On by default; show a confirmation before running a dangerous query. Turn off to allow them without prompting. |
| **Require WHERE for DELETE/UPDATE** | On by default; treat a `DELETE`/`UPDATE` with no `WHERE` as dangerous. |
| **Always require preview (ignore suppressions)** | Off by default; force the confirm/preview modal even for queries you previously chose to stop confirming. |

**Editor row limit** (default 10,000) caps how many rows a query run from the
query editor returns. It is a separate execution-safety setting, not one of the
three dangerous-query controls above. It accepts any whole number from 1 upward
and cannot be set to zero or turned off: saving any other value shows an error
and keeps the previous limit. DBFlux sends the limit to the driver instead of
adding a `LIMIT` to the query text. When a result left
rows out, its footer reads "First 10,000 rows loaded" instead of the row count.
For a single statement that only reads, the footer then offers **Count rows**,
which runs the statement inside `SELECT COUNT(*)` without fetching its rows and
shows "10,000/52,310 rows loaded" (SQL connections only), and **Load all
rows**, which runs the statement again without the limit in the same result
tab. Both are also in the table menu (`m`). In a script with several statements
the limit is one budget shared by all of its result sets, and every statement
still runs.

The limit reaches only a driver whose `execute` enforces it: PostgreSQL,
MySQL/MariaDB, SQL Server, SQLite, DuckDB, MongoDB, Redis, Turso, InfluxDB,
ClickHouse, Redshift, CloudWatch and DynamoDB. Some of them still read the
whole response before cutting it, and Redis bounds only replies shown as a
table; each driver's page lists its limits. External RPC drivers receive the
limit when DBFlux and the driver both speak driver RPC 1.6 or newer and the
driver declares `REQUEST_ROW_LIMIT`; any other external driver gets no limit at
all and the query runs uncapped. A result that carried
no limit shows its full row count, because
nothing was left out, and its footer offers neither Count rows nor Load all
rows; put a `LIMIT` or a `.limit()` in the statement when the result may be
large. The limit adds no timeout and does not apply to Lua, Python, or Bash
scripts, connection hooks, or metrics. The [console](CONSOLE.md) sends the same
limit to drivers that can enforce it and runs its commands without one on the
others.

### Storage (Nightly builds only)

| Setting | Default | What it does |
|---------|---------|--------------|
| **Use the stable database** | Off | Make a Nightly build share the stable `dbflux.db` instead of `dbflux-nightly.db`. Applies on next launch. |

See [Data & Privacy](../PRIVACY.md#data-locations) for how the Nightly and
stable databases are separated.

## Appearance

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/settings/appearance-dark.webp">
  <img src="images/settings/appearance-light.webp" alt="The Settings window on the Appearance section, showing the theme, density, language, font and scrollbar settings">
</picture>

Theme, accent color, density, language, fonts and scrollbars. Save works as described under [General](#general): it applies the changes at once and writes them in the background.

| Setting | Options | Default |
|---------|---------|---------|
| **Theme** | Follow system, Dark, Light | Dark |
| **Accent color** | One `#RRGGBB` color for Dark and one for Light | The palette's own (`#702963`) |
| **Density** | Default, Compact | Default |
| **Language** | System, then every language with a shipped translation catalog | System |
| **Interface font** | Default (Archivo), or any installed font | Default |
| **Interface font size** | 8 to 32 px, decimals allowed | 13 |
| **Editor font** | Default (JetBrains Mono), or any installed font | Default |
| **Editor font size** | 8 to 32 px, decimals allowed | 13 |
| **Data grid font** | Same as editor, or any installed font | Same as editor |
| **Data grid font size** | 8 to 32 px, decimals allowed | 12.5 |
| **Show scrollbars** | While scrolling, On hover, Always | While scrolling |
| **Reduce motion** | On, Off | Off |

**Accent color** drives the primary buttons, checked boxes, the progress bar,
the text cursor, the selection, the focus ring and selected rows (in the sidebar
and the data grid), with their hover, pressed and text shades. Each palette has
its own field, with a swatch of the color it applies and a **Reset** button
(`R` on the field) that puts the palette's accent back; Reset is disabled while
the field already holds it. Typing the palette's own accent counts as no
override. Anything that is not `#RRGGBB` shows "Use a color as #RRGGBB." under the
field, is never saved, and leaves the accent that is applied as it is (the saved
custom accent, or the palette's when none is saved) until the value is valid. The accent applies to every open window when you save.

Your color is a starting point: DBFlux moves it until it reads on the pane. The
fills (buttons, checked boxes, the progress bar, the focus ring, the text cursor
and the selection) are lightened on Dark, and darkened on Light, until they
reach 3:1 against the pane; the text tint until it reaches 4.5:1; and the text
on a primary button turns near-black when white would fall under 4.5:1 on the
fill. The palette's own accent is used exactly as it is. Syntax colors,
including editor keywords and the schema tree, never follow the accent.

**Show scrollbars** decides when the scrollbars of every window appear: only
while the content scrolls, while the pointer is over a scrollable area, or all
the time. It applies to every open window as soon as you save.

The horizontal scrollbar of the data grid is the exception: it is always
shown, because it is driven by a separate scroller that never receives wheel
events and would otherwise stay hidden.

Font changes apply to every open window as soon as you save; no restart is
needed. The editor font also sets the monospace text in the interface
(metadata, key hints, console), and a custom interface font also replaces the
expanded display face of section labels. What each size controls:

- **Interface font size** scales all interface text, rows, controls and icons.
- **Editor font size** sets the code editor text and line height, and the
  console text.
- **Data grid font size** sets cell text, row and header height, and the
  automatic column widths. Columns you resized by hand keep their width.

`Ctrl+=` / `Cmd+=` and `Ctrl+-` / `Cmd+-` change all three sizes at once by
1 px each, keeping their relative sizes, and `Ctrl+0` / `Cmd+0` restores the
defaults. They work in the workspace window, are also in the command palette,
and can be rebound in [Keybindings](#keybindings). A size
already at 8 or 32 px stays there while the others keep moving. The new sizes
are saved like any other setting, so these fields show them and they survive a
restart.

The font lists have a search field, since a system can have hundreds of fonts.
A saved font that is no longer installed stays selected, marked
"(not installed)", and DBFlux draws with the default until it is installed
again; the data grid falls back to the editor font.

The language list is derived from DBFlux's shipped translation catalogs: English
appears first, followed by the remaining languages in deterministic order and
shown by their native names. System follows your OS locale and falls back to
English when no shipped locale matches unambiguously. A language change takes
effect after you restart DBFlux, so the control shows a permanent note to that
effect. Partial catalogs fall back to English for untranslated general UI text.
This release translates, among others, the General and Updates & privacy
sections; the rest of the UI is being converted crate by crate and stays in
English for now.

---

## Updates & privacy

The update-check and changelog preferences, plus the optional telemetry
levels. Changes are staged until you **Save** (Ctrl+S); **Reset to defaults**
stages the defaults without saving.

### Updates

| Setting | Effect |
|---------|--------|
| Check GitHub for a new release at startup | Runs the update check when the app starts. |
| Show what is new after each update | Opens the changelog once, the first time a new version starts. |
| Check now | Runs an update check immediately. |
| Open what is new / Show welcome again | Reopens the two dialogs. |

### Usage statistics

DBFlux has an optional telemetry module with three levels:

- **Off** — nothing is sent: no ping, no activity event and no usage report.
  Nothing is queued.
- **Minimal** — a ping once per published build, plus one activity event per
  week: random installation identifier, version, channel, OS and architecture.
  No system language, country or usage counts.
- **Basic** (preselected in the Welcome dialog) — Minimal's ping, plus a weekly
  report instead of the activity event. The report adds system language (not
  the UI language), country, and bounded counts of
  supported successful query runs, visual builder runs, dashboard opens,
  script runs, MCP operations and schema inspections. These are whole-operation
  counts, including successful zero-row results, not row counts or timings.

Nothing is queued, sent or counted until you confirm the Welcome disclosure
with **Get started**. If you had disabled the Welcome dialog, it opens at every
start after updating, whenever usage statistics start, until you confirm;
closing it another way, such as with Escape, does not confirm.

The app sends no country; it sends the placeholder `ZZ`. For Basic reports
only, the collector stores the coarse country that Cloudflare resolves at its
edge. The collector never stores the IP address; Cloudflare and Fly.io keep
their own request logs.

Background refreshes, partial failures, errors and cancellations do not count.
Builder approvals without actual execution do not count; implicit dashboard
creation, import and restore do not count. Script runs require canonical exit
code 0 without timeout or detachment; schema inspection requires a new complete
metadata load, not an existing-tab refocus.

**MCP counts only reviewed, supported successful primary operations with an
existing authenticated, running GUI foreground owner**, not every tool call or
a standalone server without that owner. `count_records`, `insert_record` and
`list_scripts` are excluded even when successful. `update_records` and
`delete_records` require primary typed `QueryResult` mutation completion, not
opaque successful `DocumentCrudResult`; proven typed SQL update/upsert/delete
can count with zero affected rows. Help/protocol, unknown tools, approval
controls and pending approvals do not count. Permission is acquired after Allow
and before work; credit follows completed primary work and successful execution
Audit. See the privacy policy below for the complete coverage limits.

Events go to `https://telemetry.dbflux.dev`. Never sent: queries, results, credentials, file paths
or connection metadata. See [Data & Privacy](../PRIVACY.md#telemetry-optional)
for the full list of what a report contains and the operation coverage limits.
Basic must be active and the visible Welcome disclosure confirmed
before work starts; unavailable sources or disabled/degraded Audit prevent
credit. Saving Basic does not guarantee an immediate send. Leaving Basic clears
the pending Basic report and the counters, and Off also clears a pending ping;
a delivery already handed to the network may still complete. Delivery
acknowledgement preserves newer increments. Installation and delivery UUIDs are pseudonymous; operation, query,
client and person identifiers, tool names and per-engine statistics are not sent.
The installation id never rotates on a schedule; a reset preserves
acknowledged-build history and sends no old/new ID link or retirement notice. Readable report
labels do not alter raw payload storage, copy, export or transmission.

| Control | Effect |
|---------|--------|
| Level (Off / Minimal / Basic) | The staged level; Left and Right or a click change it, Save applies it. |
| Install id | A masked display of the pseudonymous identifier. **Reset id** replaces it at once, cancels pending sends, and keeps acknowledged builds. |
| Reports | The last confirmed report, read from the durable audit log. **View last report** opens a read-only viewer over the stored payload; **Open in Audit** opens the audit viewer at the report's correlation id. |

---

## Audit

The Audit section controls the unified audit log. The main user-facing control
is **Log Capture → Minimum Level** (trace / debug / info / warn / error), which
sets how much of DBFlux's internal logging is folded into the audit trail. Saving
takes effect without a restart.

Retention (how long events are kept) drives a periodic background purge when
configured. For the day-to-day audit experience — opening the viewer, filtering,
exporting — see [Audit → Audit viewer](AUDIT.md#audit-viewer). For
the full event schema and redaction behavior see [Audit](AUDIT.md) and
[Data & Privacy](../PRIVACY.md#audit-and-privacy).

---

## Keybindings

This section lists the active keymap grouped by context. Filter it by command,
key or context predicate with the text field, or show one context with the
context filter. A context that inherits from another (the Editor inherits from
Global) also lists the inherited bindings it does not shadow. The full default
keymap is documented in [Keyboard Reference](KEYBOARD.md).

**Key hints.** The Key hints group at the top of the page configures the
which-key popup that lists the keys that can come next while a key sequence
is pending. **Show key hints** turns it on and off, **Style** picks the
centered island, the full-width bar above the status bar, or the
single-column corner list, **Delay** sets how long it waits before showing
(in milliseconds), **Order** keeps the keymap order or sorts the entries
alphabetically, and **Show for** limits it to the leader key or shows it for
every pending sequence, such as `d d` and `y y` in the results grid. Every
change applies and is saved at once.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/settings/keybindings-dark.webp">
  <img src="images/settings/keybindings-light.webp" alt="The Keybindings section of the Settings window, listing the global shortcuts with a pencil to change each one">
</picture>

**Changing a shortcut.** Press the pencil on a binding, or select it and press
`Enter`, then press the new keys. A shortcut can be one key with its modifiers
or a sequence of up to four, such as `g g` or `Ctrl+K Ctrl+S`: press them one
after the other, and the recording is saved after a one-second pause. `Esc`
cancels. While recording, **Remove shortcut** leaves the binding with no key.
Keys the settings window uses itself, such as `Ctrl+S` or `Tab`, can be recorded
too. A bare `Esc` cannot be recorded because it cancels.

**Contexts.** Every binding applies in a context, written as a predicate in the
same language Zed uses. Press the layers button on a binding, or select it and
press `p`, to edit it; `Enter` saves and `Esc` cancels. A predicate combines
names with `&&`, `||` and `!`, compares a value with `==` or `!=`, and uses
`A > B` for "B inside A", with parentheses for grouping:

| Predicate | Applies |
|-----------|---------|
| `Editor && !Modal` | in a code editor, not while a dialog is open |
| `Editor && vim_mode == normal` | in a code editor in Vim Normal mode |
| `Editor && language == mongo` | in a code editor for a MongoDB query |
| `Results \|\| Audit` | in a result grid or the audit viewer |
| `SidebarPanel && tab == scripts` | in the Scripts tab of the sidebar |
| `CodeEditor > Input` | in the code editor's text buffer |

The names are the context names shown by the context filter (`Global`,
`Sidebar`, `Editor`, `Results`, `DataTable`, `Input`, `Modal`, …), the window
names `Workspace`, `SettingsWindow` and `ConnectionManagerWindow`, and the
panel names `ActivityRail`, `CommandSearch`, `SidebarPanel`, `CodeEditor`,
`ResultPanel`, `RowInspector`, `KeyValueConsole`, `NativeConsole`, `DocumentQueryBar`,
`DocumentSchema`, `DocumentAggregate`, `DashboardsPanel` and `SettingsSection`. The values are
`vim_mode` (`normal`, `insert`, `replace`, `visual`, `visual_line`,
`visual_block`, present only with Vim editing on), `language` (`sql`, `mongo`,
`redis`, `lua`, `python`, `bash`, …), `tab`, `section` and `focus`. A predicate
that does not parse is not saved; one that names something DBFlux never sets is
saved with a warning, because it never matches.

**Which binding wins.** A binding of an element that has focus (a text field,
a data table, a dialog, the document tree) wins over a binding of the panel
around it, and a binding you changed wins over a default bound to the same keys
in the same place. With Vim editing on, a binding you made for a Vim mode, such
as `space r` in `Editor && vim_mode == normal`, runs before Vim reads the key;
the default bindings leave Vim's own keys to Vim. A focused button, checkbox or
list row always takes `Enter` and `Space` itself.

**Warnings and conflicts.** If the new keys are already used by another command
in a context that can be active at the same time, nothing is saved yet: a
warning names the other command and its context. **Cancel** keeps everything as
it was. **Replace** gives the keys to the binding you are editing and removes
them from the other one, which keeps no shortcut until you reset it. A binding
that collides with another shows a "conflicts with" badge, and the footer counts
the conflicts. Two badges warn without blocking: "shares a key sequence" when one
binding's keys start another's (DBFlux then waits a second after the shorter one
to see whether the longer one follows), and "takes typed text" when a plain
letter is bound where text is typed, such as a text field or the code editor
outside Vim's Normal and Visual modes.

**Commands without a default shortcut.** Settings lists the commands that
declare a home context and ship with no key there, such as **Copy as Markdown**
under Results, in that context with **No shortcut**. A command with no home
context, such as **Go to query error**, is not listed. Press the pencil to give it keys, like any other row:
the shortcut works at once, is checked for conflicts, and counts as overridden.
Its reset arrow, or **Remove shortcut**, returns it to no binding. DBFlux builds
that predate this feature ignore the stored row.

A bare printable key (a letter, digit, symbol or Space) that you assign, to such a
command or by moving a default binding, applies in Results, Audit and Inspector
only while no text field has focus, so the letter is still typed into a filter
or search field. Other keys, such as chords with Ctrl, Alt or Cmd, function keys and arrows, keep the binding's own condition,
and a context condition you set yourself is used as written.

**Resetting.** An overridden binding shows a reset arrow that restores its
default keys and context (`r` on a selected binding does the same, and `Delete`
removes its shortcut). **Reset to defaults** in the footer drops every override,
as `Shift+R` does from the list. `c` opens the context filter.
The footer also shows how many bindings are overridden.

Changes apply at once in every window, without a restart. Only your overrides
are stored, in the `cfg_keybinding_overrides` table of `dbflux.db`, so bindings
you did not change follow the defaults of future releases. An override whose
default binding a later release removes is ignored.

---

## Snippets

This section manages the templates you insert into the query editor, by prefix
or from the snippet picker (see [Editor → Snippets](EDITOR.md#snippets)). It sits
in the General group, right after Keybindings.

The list on the left shows every snippet with its name, its prefix, its
language, and a **Built-in** tag on the ones DBFlux ships. **New snippet** opens
a blank form; selecting a row opens that snippet. With the keyboard, `j` / `k`
move through the list, `n` starts a new snippet and `d` deletes the open one.

| Field | Description |
|---|---|
| **Name** | What the snippet is called in the list and the picker. Names need not be unique. |
| **Prefix** | What you type in the editor to see the snippet in the completion menu. Unique per language: two SQL snippets cannot share a prefix. |
| **Language** | The query language of the editors where the snippet appears. SQL is the only choice for now. |
| **Body** | The text that is inserted, with `$1`, `${1:default}` and `$0` placeholders. Repeating a number mirrors the field. |

**Save** (`Ctrl+S`; the button reads **Update** for an existing snippet) checks
the form and shows what is wrong under the field: *Name is required*, *Prefix is
required*, *Body is required*, *Another SQL snippet already uses the prefix
sel*, or the placeholder error with its line, column and the offending text
(*Unclosed placeholder at line 2, column 6: ${1:table*). Nothing is stored until
every field is valid. **Delete** asks for confirmation first.

The six built-in SQL snippets are ordinary rows: edit or delete them like your
own. A built-in you delete stays deleted.

---

## Environments

**Settings → Environments** names where connections run and decides what DBFlux
does before a change reaches them. The page lists the **Built-in** environments
(Development, Staging, Production) and your **Custom** ones, each with a **Tag**,
**Name**, **Tone** and **Safety rule**.

| Control | What it does |
|---------|--------------|
| **Safety rule** | **No rule** (the default for every environment, Production included), **Warn only**, **Require typed confirmation**, **Require approval**, **Block destructive operations** or **Read-only**. It applies to every connection in the environment. |
| **Tone** | **Neutral**, **Info**, **Success**, **Warning** or **Danger**: the color of the tag. Tones come from the app palette. |
| **Add environment** | Creates a custom environment from a **Name**, a **Tone** and a **Safety rule**. A name that already exists is refused. |
| **Delete environment** | Removes a custom environment. It is refused while connections use it: move them to another environment first. Built-in environments cannot be renamed or deleted. |

A connection can add a stricter rule of its own in the Connection Manager. What
each rule does, and where it applies, is in
[Environments and safety rules](ENVIRONMENTS.md). The dangerous-query settings
under [Execution safety](#execution-safety-dangerous-query-confirmation) are
separate and stay in force.

---

## Auth Profiles, Proxies, SSH Tunnels

These three sections manage the reusable profiles you then select per connection
on the Access tab. They're documented in full — fields, AWS SSO flow, no-proxy
rules, SSH auth methods — in
[Connecting to a Database → Advanced Setup](CONNECTIONS.md):

- [Auth Profiles](CONNECTIONS.md#auth-profiles-aws-sso-and-shared-credentials)
- [Proxies](CONNECTIONS.md#proxies)
- [SSH Tunnels](CONNECTIONS.md#ssh-tunnels)

Credentials entered here are stored in your OS keyring, not the database. See
[Data & Privacy → Secrets](../PRIVACY.md#secrets-and-the-os-keyring).

---

## Services (RPC)

External drivers and auth providers run as separate processes that DBFlux talks
to over a local socket. Each service you add here has:

| Field | Notes |
|-------|-------|
| **Socket ID** | Unique identifier, used as the socket filename. ASCII letters, digits, `.`, `_`, `-` only. |
| **Command** | The executable to launch (optional for some setups). |
| **Startup Timeout (ms)** | How long to wait for the process to come up. Default 5000. |
| **Service Type** | **Driver** or **Auth Provider**. |
| **Enable this service** | Whether the service starts. Default on. |
| **Arguments** | Ordered process arguments. |
| **Environment Variables** | `KEY=value` pairs passed to the process. |

Changes here **take effect on the next launch**. Full reference:
[RPC Services Config](RPC_SERVICES_CONFIG.md) and the
[Driver RPC Protocol](DRIVER_RPC_PROTOCOL.md).

---

## Drivers

Pick a driver to see and override its behavior. Two groups are editable:

**Global overrides** — per-driver versions of the General settings. Each is a
tri-state (Inherit / On / Off, or an explicit value); leaving it on *Inherit*
uses the General default shown next to the control:

- Refresh policy and interval
- Confirm dangerous queries
- Require WHERE
- Require preview

**Driver settings** — options defined by the driver itself (rendered generically
from the driver's own schema, so the available fields depend on the driver).

The section also shows, read-only, the driver's **capability matrix**, category,
and query language.

---

## Connection Hooks

Hooks are reusable commands, scripts, or Lua snippets that run around a
connection's lifecycle. You **define** them globally in **Settings → Hooks**, then
**bind** them to phases on individual connections in the Connection Manager's
**Hooks** tab.

### Quick path

1. **Settings → Hooks → add a hook.** Give it a **Hook ID**, pick a **Type**, and
   fill in the command/script.
2. Open a connection in the **Connection Manager → Hooks tab**.
3. Select your hook in one of the four phase dropdowns (Pre-connect, Post-connect,
   Pre-disconnect, Post-disconnect).
4. Connect. Hook output streams into the **Tasks** panel.

### Hook types

| Type | What it runs | What you provide |
|------|--------------|------------------|
| **Command** | An executable | A command and space-separated arguments. |
| **Script** | A Bash or Python file | A language, a file path, and an optional interpreter override (blank = `bash` / `python3`, platform-adjusted). |
| **Lua** | An in-process Lua script | A file path and a set of capabilities (see below). Lua runs inside DBFlux — no external interpreter. |

Scripts are edited in DBFlux's editor and stored under a `hooks/` folder by
default.

#### Lua capabilities

A Lua hook only gets the abilities you enable:

| Capability | Grants |
|------------|--------|
| **Logging** | On by default; write to the hook's output. |
| **Environment read** | On by default; read environment variables. |
| **Connection metadata** | On by default; read the connecting profile's metadata. |
| **Controlled process run** | Off by default; call `dbflux.process.run(...)` to launch external processes. |

> Enabling **Controlled process run** lets the hook execute arbitrary external
> commands. DBFlux shows a security warning when it's on, both in the hook
> definition and on the per-connection binding. Enable it only for hooks you
> trust.

The embedded Lua runtime (available APIs, sandboxing) is documented in
[Lua Scripting](LUA.md).

### Hook options

| Option | Notes |
|--------|-------|
| **Enabled** | Disabled hooks are skipped. |
| **Working Directory** | Process/script cwd (not used by Lua). |
| **Environment** | Extra `KEY=value` pairs. |
| **Inherit parent environment** | On by default; pass DBFlux's env to the hook. |
| **Env Denylist** | Variable names to strip from the inherited env. |
| **Timeout (ms)** | Blank = no timeout. On timeout the process group is killed. |
| **Execution mode** | **Blocking** (default) waits for the hook; **Detached** runs in the background and does not block connect/disconnect. |
| **Ready signal** (Detached) | Text DBFlux waits for in the hook's output before continuing. |
| **On Failure** | The failure policy — see below. |

DBFlux always injects context env vars into process hooks: `DBFLUX_PROFILE_ID`,
`DBFLUX_PROFILE_NAME`, `DBFLUX_DB_KIND`, and, when known, `DBFLUX_HOST`,
`DBFLUX_PORT`, `DBFLUX_DATABASE`.

> **Secrets never leak into hooks by accident.** On top of your Env Denylist,
> DBFlux always strips inherited variables whose name contains `SECRET`, `TOKEN`,
> `PASSWORD`, or `_KEY`, and any `AWS_*` variable.

### Failure policies

What happens when a hook fails (non-zero exit, timeout, or error):

| Policy | Effect |
|--------|--------|
| **Disconnect** (default) | Abort the phase — the connect or disconnect flow stops. |
| **Warn** | Continue, but surface a warning. |
| **Ignore** | Continue; the failure is only logged. |

### Phases

| Phase | Runs |
|-------|------|
| **Pre-connect** | Before the connection opens. |
| **Post-connect** | After a successful connect. |
| **Pre-disconnect** | Before disconnecting. |
| **Post-disconnect** | After disconnecting. |

A connection's Hooks tab has one dropdown per phase (plus an "Extra" input for
binding additional hook IDs). The dropdowns list the reusable hooks you defined
in Settings → Hooks. Each hook runs as its own background task with live
stdout/stderr in the Tasks panel; output is capped at 4 MiB per hook.

---

## Related

- [Getting Started](GETTING_STARTED.md) — the core workflow.
- [Keyboard Reference](KEYBOARD.md) — the full default keymap.
- [Connecting → Advanced Setup](CONNECTIONS.md) — SSH, proxy, auth, value sources.
- [Environments and safety rules](ENVIRONMENTS.md) — what each safety rule does.
- [Data & Privacy](../PRIVACY.md#your-data-on-this-machine) — where settings and secrets are stored.
- [Lua Scripting](LUA.md) — the embedded Lua runtime for hooks.
