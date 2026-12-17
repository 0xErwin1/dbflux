# Browsing the Schema

The sidebar has three views, chosen from the activity rail on its left:

- **Connections** — the schema tree (databases, schemas, tables/collections,
  columns, indexes, and — where the driver supports it — a Routines folder).
- **Scripts** — file and folder management for saved query files, script hooks,
  and other user files.
- **Dashboards** — every saved dashboard, grouped by the connection it belongs
  to, whether or not that connection is open. Dashboards without a connection
  are listed under **No connection**. Double-click a dashboard, or select it
  and press `Enter`, to open it; right-click it to open, rename, duplicate or
  delete it. The `+` button creates a dashboard.

Cycle through the views with `q` or `e`. Choosing the view already on screen
from the rail collapses the sidebar.

## Navigating the tree

- `j`/`k` (or `Down`/`Up`) — move the selection.
- `h` collapses, `l` expands the current node. `Space` toggles expand/collapse.
- `g` jumps to the first item, `Shift+g` to the last; `Home`/`End` do the same.
- `Ctrl+d`/`Ctrl+u` (or `PageDown`/`PageUp`) — page through long lists.
- `/` focuses the sidebar search/filter.
- `Enter` opens the selected item (for example, a table opens a data grid).
- `r` refreshes the schema; `d` disconnects the active connection.
- `m` opens the context menu for the selected item. On a table, view,
  collection, column or collection field, the menu copies its bare name,
  without the schema or database.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/schema-browser/tree-dark.webp">
  <img src="images/schema-browser/tree-light.webp" alt="The sidebar schema tree of a PostgreSQL connection, with a table expanded to its columns, indexes and constraints">
</picture>

## Simple and advanced layout

Each connection to a database with schemas has a **Navigator view** in the
Main tab of the connection manager:

- **Advanced** (the default) — each schema groups its tables and views in
  **Tables** and **Views** folders, next to its types, indexes, foreign keys
  and, where the driver supports them, routines.
- **Compact** — the tree hides intermediate folders: the connection lists its
  databases, each database its schemas, and each schema its tables, views,
  routines and data types directly. Tables still expand to their columns,
  indexes, foreign keys and constraints, so the schema-level Indexes and
  Foreign Keys folders are left out. Instance Overview, Instance Metrics and
  Instance Inspectors are grouped under one **Instance** folder. Nothing that
  Advanced shows becomes unreachable.
- **Simple** — only databases, their schemas, and each schema's tables and
  views, as DBeaver's simple view does. Routines, data types, dashboards and
  the instance views are hidden; switch to Compact or Advanced to reach them.
  Tables still expand to their columns, indexes and constraints.

The layout changes as soon as you save the connection, also while it is open.

Next to the **Database** field, **Show all databases** decides which databases
the tree lists for a server that holds several. It is on by default, and the
tree lists every database. Turn it off to list only the database typed in the
field. If the field is empty, or names a database the server does not list,
every database is still shown.

## External scripts folders

The Scripts view can list scripts that live outside DBFlux's own scripts
folder, such as a repository of SQL files shared across projects, without
copying them. Choose **Add external folder** from the `+` menu of the Scripts
view, or run **Add external scripts folder…** from the command palette, and
pick the folder.

- The folder appears below your own scripts, with its name as the label. Only
  files the editor opens (`.sql`, `.js`, `.redis`, `.lua`, `.py`, `.sh` and the
  other script types) are listed. Subfolders that hold only other files are
  hidden; empty ones are shown, so a folder you just created stays visible.
  Symbolic links that lead out of the folder are not listed, and nothing is
  written through them.
- Scripts open and save in place, so the files stay in sync with the folder.
  Creating, renaming and deleting files and subfolders inside it works as in
  your own scripts folder. Moving a file between two different folders is
  refused.
- DBFlux does not watch the folder. Press `r` on the folder, or choose
  **Refresh** from its menu, to pick up files added or changed outside DBFlux.
  The folders are also scanned in the background each time DBFlux starts.
- If the folder is moved, deleted, unmounted or cannot be read, it stays in the
  list marked **unavailable** until it comes back or you remove it. Its menu
  says why it could not be read.
- **Remove from sidebar** (`x`) only forgets the folder. Its files are never
  touched, and the folder itself cannot be renamed, moved or deleted from
  DBFlux.
- External folders are not shared with AI clients: the MCP script tools only
  see DBFlux's own scripts folder.

## Lazy loading

Schema is loaded lazily. On connect, DBFlux fetches shallow metadata (names).
Detailed metadata — columns, indexes, and similar — is fetched on demand when you
expand a node. This keeps the initial connection fast on large databases.

## Collapsed sidebar preview

When the sidebar is collapsed, hovering over it reveals it after 250 ms; entering
with the keyboard (FocusSidebar, focus cycling, directional navigation, or the
command palette) reveals it immediately. The preview closes once both pointer
and focus have left, unless a menu, child picker, tracked drag-and-drop target,
or resize is active. Outside a preview, ToggleSidebar (Ctrl+B) changes the
explicit collapsed/expanded choice. During a preview, Ctrl+B or the visible
left-chevron only closes the preview. The migration wizard's source and target
pickers share the lazy hierarchy but keep their own selections.

## Routines / stored procedures

For drivers that advertise routine support (PostgreSQL is the first
implementation), the schema tree includes a **Routines** folder containing
functions, procedures, aggregates, and window routines. Opening a routine opens a
read-only code document showing its definition. The document is non-editable but
you can still select and copy its text; execution and mutation controls are
hidden.

## Schema diagram

Relational connections whose driver reports foreign-key support (for example
PostgreSQL, MySQL/MariaDB, SQLite, and SQL Server) can draw tables and their
foreign keys as a diagram. Open it from the sidebar context menu:

- **View schema diagram** on a loaded database draws every table in it, up to
  100. A larger database shows the notice "Showing first 100 tables — the
  schema has more."
- **View relationships** on a table draws that table, the tables it references,
  and the tables that reference it.

The diagram opens in its own tab, and opening the same diagram again switches to
that tab. Loading runs as a background task ("Schema diagram: _database_") that
you can cancel from the Tasks panel. Each table lists its columns, with a key
icon on primary-key columns and a link icon on foreign-key columns, and lines
connect each foreign key to the table it references.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/schema-browser/diagram-dark.webp">
  <img src="images/schema-browser/diagram-light.webp" alt="The schema diagram of a PostgreSQL database, with four tables and lines from each foreign key to the table it references">
</picture>

| Toolbar control | What it does |
|---|---|
| `+` / `-` | Zoom in / out, between 25% and 400%. The current zoom is shown beside them. |
| **Reset** | Returns to 100% zoom and the starting position. |
| **Arrange** | Discards the positions of tables you moved and recomputes the layout. |
| **Fit** | Zooms and pans so every table is visible. |
| Layout dropdown | **Left to right** (default) places tables that hold foreign keys on the left and the tables they reference on the right. **Snowflake** puts one table in the center and its direct neighbors in a circle around it: the chosen table for **View relationships**, the most connected table for a database diagram. **Compact** packs tables into a tight grid sorted by name. Changing the layout also discards moved tables and fits the diagram into view. |
| **Export** | **Copy as DBML** or **Copy as SQL** copies the tables shown in the diagram to the clipboard. The SQL is `CREATE TABLE` statements plus `ALTER TABLE ... ADD CONSTRAINT` for the foreign keys. |
| _N_ tables · _M_ relations | How many tables and foreign keys the diagram shows. |
| **Types** / **Indexes** | Show column types (on by default) / an index list under each table (off by default). |

Drag empty space to pan, drag a table to move it (it snaps to the grid), and use
the mouse wheel to zoom around the pointer. A database diagram opens fitted into
view. Click a table to select it and open its details in the panel on the right:
the qualified table name, a summary line (columns, indexes, foreign keys, and how
many foreign keys reference it), then INDEXES, FOREIGN KEYS, and REFERENCED BY.
Each section appears only when it has entries. While the panel is open, selecting
another table with the keyboard moves the panel to it. Right-click
opens a context menu with **Zoom in**, **Zoom out**, **Layout**, and **Copy as**.
Right-clicking a table also selects it, and while a table is selected the menu
adds **Inspect schema**, which opens the same panel. Keyboard shortcuts are listed in
the [Keyboard Reference](KEYBOARD.md#schema-diagram).

### Edit mode: the schema designer

On a connection that can change its schema, the diagram toolbar has a **View** /
**Edit** switch (`e`). Edit mode turns the diagram into a schema designer: you
stage changes to tables, columns and constraints on the canvas, review the DDL
they produce, and apply it. Nothing runs until you apply.

Open it from the sidebar context menu:

- **Edit structure…** on a table, right after **View schema**, opens the
  diagram of the whole database in Edit mode, with the table selected, centered
  and its inspector open.
- **Design schema…** on a loaded database, after **Compare schema…**, opens the
  same diagram in Edit mode.

A schema has one designer and one changeset: both items open or reuse the one
database diagram tab ("shop · schema"), never a separate tab per table, and
pending changes in it are kept. A diagram focused on one table (**View
schema**) stays a read-only view: its Edit switch is disabled with the reason
"Tables are edited in the schema diagram of the whole database. Use Design
schema… or Edit structure… to open it." The command palette has the same
entries under **Schema:** (see the [keyboard reference](KEYBOARD.md#schema-diagram)).
Press `/` or choose **Find table…** to open the **Find table** popover over the
canvas: type to filter the tables by name, choose with `Up` / `Down`, pick with
`Enter` and close with `Escape`. With no match it says "No table matches" and
the text you typed. The table you pick is selected, centered and, when the view
is zoomed out, zoomed in. Fit centers the diagram in the view.

Both items follow what the connection reports, never the name of its driver.
They are not offered on connections that are not relational. On a relational
connection they stay in the menu but are disabled, with the reason under the
label, when the connection is read-only ("This connection is read-only. Schema
changes are not allowed.") or its driver generates no schema changes ("This
driver cannot generate schema changes."). The Edit switch applies the same
rule. Inside Edit mode each action is checked against what the driver can
generate, so an unsupported change is refused with its reason instead of being
staged and skipped.

In Edit mode a second toolbar row has **Add table** (`n`), **Add column**
(`a`), **Foreign key…** (`f`), **Discard** (`Shift+d`) and **Review changes**
(`Ctrl+Enter`), with a count of pending changes. Staged changes are marked on
the canvas: **NEW**, **DROP**, **CHANGED** and **RENAMED** on tables and
columns, and on the lines of added or removed foreign keys. Drag from a column
to another table's key column to create a foreign key, or press `f` to pick
both columns with the keyboard.

Select a table to edit it in the inspector on the right. **Columns** is a
grid of name, type, nullability, default and key; **Constraints** lists the
primary key, foreign keys, unique constraints and check constraints, and
**Add constraint** opens a form for each kind. Rows can be reverted or
dropped. When you rename a column that a check constraint mentions, the
expression is rewritten with the new name and it does not count as a check
change. `Ctrl+l` moves from the canvas into the inspector and `Ctrl+h` comes
back.

**Review changes** opens a bottom panel that compares the desired schema with
the live one, grouped by table or, with `g`, by apply order. The numbers are
the apply order: foreign keys are dropped first, then primary key, unique and
check constraints, then tables (a table before the tables it references), then
column and index changes, then new tables (referenced tables first), then
constraints are added, and foreign keys are created last, including those of
new tables unless the driver declares them inside `CREATE TABLE`. A
changed foreign key is one row with a drop and an add. Rows carry the same
risk badges as the schema diff. When other changes would break a foreign key,
the planner adds a row marked **DEPENDENT** that drops it first and creates it
again afterwards. A change the driver cannot apply is listed as unsupported,
and **Apply…** stays unavailable until it is reverted or edited.

The numbers follow the order the statements run, in either grouping. A row is
also a link to its change: click it, or move with `j` / `k` and press `Enter`,
and the table is selected and centered on the canvas while the inspector opens
on the column or constraint the change targets (the table's own header for a
new table). A table the driver rebuilds (SQLite) says so in one plain line on
its first row; **Show plan** (`Right` on the row) reveals the driver's
illustrative steps and **Hide plan** (`Left`) closes them. Those steps are not
SQL the apply submits, and the confirmation lists only what runs. When the
driver refuses part of the changeset, a callout ("These changes can't be
applied together") says what was refused and why, with the driver's own wording
under **Details from the driver**. Nothing has run, and **Apply…** stays
unavailable until the problem is resolved.

**Apply…** checks the connection's mutation policy again, asks for approval
when the connection requires it, and asks for a confirmation that names
destructive changes. The panel says whether the statements run in one
transaction ("All statements run in one transaction. If one fails, none are
applied.") or not ("Not atomic: if a statement fails, the ones before it stay
applied."). After a failure the statements that ran are kept, the
changes that remain are listed again, and a callout, **Apply stopped part-way**,
names the tables that were applied, the one that failed and the ones not
attempted, with the reason. After a success the diagram reads the schema again
from the database. After a success or a partial failure, the sidebar's table
list and the command palette also reflect the tables that were created or
dropped, without a manual refresh. The schema diff's Apply does the same.

Driver limits to know about:

- **SQLite** refuses to add, change or drop constraints (primary key, foreign
  key, unique, check) on an existing table. The inspector says so up front: an
  inline banner in the constraints section gives the reason ("This driver
  cannot change constraints on an existing table. New tables can still declare
  their constraints."), **Add constraint** and the edit and drop controls of
  that table's constraints are disabled, and no chooser opens only to fail.
  Column type, nullability and
  default changes on an existing table are applied by rebuilding the table.
  The rebuild carries CHECK constraints and DEFAULT expressions verbatim. It
  refuses a change when a retained CHECK constraint uses the column being
  dropped or changed ("SQLite rebuild found known dependency: CHECK constraint
  on main.{table}.{owner} uses selected column {column}", or "table CHECK
  constraint {clause} on main.{table}" for a table-level one). Generated
  columns (`GENERATED ALWAYS AS (expr)` or `AS (expr)`, `STORED` or `VIRTUAL`)
  are carried verbatim and left out of the row copy, because SQLite recomputes
  them. Retained `STORED` values are compared with the source rows, so a rebuild
  that would change one fails and rolls back; one can be dropped, but not altered ("SQLite rebuild cannot alter
  generated column main.{table}.{column}"), and a column a retained generated
  column uses cannot be dropped or altered ("SQLite rebuild found known
  dependency: generated column main.{table}.{owner} uses selected column
  {column}"). A CHECK that qualifies a column with a table
  name is refused ("SQLite rebuild cannot safely reconstruct main.{table}: cannot carry a CHECK constraint that qualifies a column with a table name: {clause}"), and so is a generated column that does the same ("SQLite rebuild cannot safely reconstruct main.{table}: cannot carry a generated column that qualifies a column with a table name: {clause}"). Setting a default to an
  expression is refused as well ("SQLite rebuild cannot reconstruct main.{table}: a DEFAULT change must be a single literal value (number, string, blob, NULL, TRUE, FALSE, CURRENT_TIME, CURRENT_DATE or CURRENT_TIMESTAMP), not an expression: {value}");
  only a single literal can be set, while an existing expression default is
  kept as it is. These refusals happen before anything
  runs. If existing rows already violate a retained CHECK constraint, the copy
  fails and the rebuild is rolled back with "SQLite rebuild cannot copy existing rows: they violate CHECK constraint {name or expression}" (hint: "Fix or remove the rows that violate the CHECK constraint, then retry"). A plain column drop uses SQLite's native `DROP COLUMN` instead of the
  rebuild; when a retained CHECK uses that column, the drop is refused before
  anything runs ("SQLite native DROP found known dependency: CHECK constraint
  on main.{table}.{owner} uses selected column {column}", or "table CHECK
  constraint {clause} on main.{table}" for a table-level one). A table outside
  the rebuild grammar (STRICT, AUTOINCREMENT, WITHOUT ROWID, or a CHECK that
  qualifies a column with the table name) is not checked at prepare time, and
  neither is a column a retained generated column uses: the drop goes straight
  to SQLite. When SQLite rejects it (for example with "no such column"), it
  fails at execute time and rolls back; when SQLite accepts it, the drop stays,
  even if a retained CHECK then reads a name differently (a CHECK that named a
  column called `true` falls back to the literal). Support is tracked in
  [#1506](https://github.com/0xErwin1/dbflux/issues/1506).
- **MySQL and MariaDB** rename a column with `RENAME COLUMN`, which needs MySQL
  8.0 or MariaDB 10.5.2. Check constraints need MySQL 8.0.16 to add and 8.0.19
  to drop, or MariaDB 10.2.1; an older server returns its own error. DDL is not
  transactional there, so Apply is not atomic.
- **PostgreSQL** runs its DDL in a transaction.
