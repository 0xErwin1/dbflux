# Running Queries

Open a new query tab with `Ctrl+n` (`Cmd+n` on macOS), or open a script file with
`Ctrl+o`. The editor's query language (SQL, MongoDB query syntax, Redis commands,
etc.) is determined by the active connection's driver, which also drives syntax
highlighting and the placeholder text. A `.csv` or `.tsv` file opens as a table
instead; see [CSV and TSV Files](CSV_FILES.md).

For SQL connections, the [Visual Query Builder](QUERY_BUILDER.md) composes
queries without writing SQL.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/editor/query-result-dark.webp">
  <img src="images/editor/query-result-light.webp" alt="A query tab with a SQL query that groups orders by country, and its result grid">
</picture>

## Saving and closing tabs

A new query tab (`Ctrl+n`) is backed by a real file in your scripts folder, the
same way a script opened with `Ctrl+o` is. Open editors auto-save to that file
on the configured interval, and `Ctrl+s` / **Save file as…** go through the same
queue. Autosave and closing never overwrite a file that changed outside DBFlux:
your version stays in the editor and DBFlux reports the refused write. `Ctrl+s`
and **Save file as…** are deliberate and write the file even then.

Closing a tab with pending edits saves them first, then closes; if the write
cannot land (for example, the file changed outside DBFlux or is read-only), the
tab stays open with your changes and DBFlux points at `Ctrl+s` / **Save file as…**
as the deliberate overwrite. A buffer with no file yet is the exception: closing
it asks first, so you can save it, close it without saving, or cancel. Quitting
DBFlux saves pending edits the same way before it shuts down. If the scripts
folder could not be created at startup, new queries are kept in the session store
instead, and **Save file as…** is offered when you close them.

## Executing

- `Ctrl+Enter` (`Cmd+Enter`) — **Run query**.
- `Ctrl+Shift+Enter` (`Cmd+Shift+Enter`) — **Run query in new tab**.

If a non-empty text selection exists, only the selected text runs. With no
selection and several `;`-separated statements in the buffer, only the
statement under the cursor runs: a cursor after a statement's `;` or in the
blank lines below it runs that statement, and a cursor above every statement
runs the first. To run the whole buffer, select all (`Ctrl+A`) first. A buffer
with a single statement, or in a language without statement splitting, runs
whole. So does a buffer with a compound block, such as the `BEGIN ... END` body
of a procedure or trigger, since the `;` inside it does not end a statement;
`BEGIN` that opens a transaction is not a block.

Without a selection, when the statement under the cursor only opens or ends a
transaction (`BEGIN`,
`START TRANSACTION`, `COMMIT`, `END`, `ROLLBACK` or `ABORT`) and the buffer
holds other statements, the editor asks first: run the entire script, which is
the default, or run only that statement. A connection whose driver cannot run
a whole script at once offers only that statement. Run alone, a `BEGIN` leaves a
transaction open that later runs in the same tab silently join, and a `COMMIT`
or `ROLLBACK` skips the rest of the script, ending at most a transaction an
earlier run left open.

Each result is captioned with the lines of the statement that produced it. A
statement that returns no result set, such as `UPDATE` or `COMMIT`, shows
**Statement executed** and, when the driver reports it, how many rows it
affected, which the footer repeats in place of the row count. When nothing in
the run returned a result set or a server message, no result tab opens; a
success toast and the status bar report that outcome instead. Notices and
warnings the server sends while the statement runs, such as PostgreSQL's
`WARNING: there is no transaction in progress` after a `COMMIT` outside a
transaction, are listed under that line, or in the footer of a result with rows.
Only drivers that report them show them; PostgreSQL does.

When execution actually omits rows, the editor reports one warning for the query and the grid marks the affected result set, even if no rows were retained. A result that exactly fills a limit without omitting rows does not trigger the warning. A retained-row cap limits stored rows only; byte and time limits are separate execution controls. This does not imply a default editor row cap.

## Multi-statement scripts

To run several statements as a script, select them (`Ctrl+A` selects the
whole buffer) and press `Ctrl+Enter`. When the active driver advertises batch
support, each statement's result set is rendered in its own result tab.

Statement splitting is language-aware for SQL-family languages: separators inside
strings, identifiers, line/block comments, and PostgreSQL dollar-quoted bodies are
not treated as statement boundaries. Non-SQL languages remain single-statement.
Batch support is per-driver — among the built-in SQL drivers, PostgreSQL,
MySQL/MariaDB, SQLite, and Microsoft SQL Server support it. A selection always
runs as-is.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/editor/multi-statement-dark.webp">
  <img src="images/editor/multi-statement-light.webp" alt="A query tab that ran three statements as a script, with one result tab per statement">
</picture>

## Wrapping a selection

With text selected, typing `(`, `[`, `{`, `"`, `'` or `` ` `` wraps the
selection in the pair instead of replacing it: selecting `col_a + col_b` and
typing `(` gives `(col_a + col_b)`. The original text stays selected, so a
second pair goes inside the first: selecting `x` and typing `'` and then `(`
gives `'(x)'`. The selection can span several lines.

With several cursors, each selection is wrapped on its own, and one Undo removes
every pair. When one of the cursors has nothing selected, every cursor types the
character as usual. Any other character replaces the selection.

## Completion

In a SQL editor every suggestion names what it is: a word on the right of the
row says **table**, **view**, **schema**, **column**, **alias**, **keyword** or
**cte**. A name from the query's own `WITH` clause reads **cte**, even when a
table or view has the same name. The label is drawn in the color the same token
has in the editor: tables, views and CTEs in the type color, schemas in the
namespace color, columns in the field color, aliases and keywords in theirs.
The highlighted row keeps its accent colors.

The menu grows to fit its longest row, kind word included, up to a width that
follows the interface font size, in editors that were already open too. MongoDB,
Redis and Lua editors color their suggestions the same way (methods, functions,
classes and operators like the same token in their editor), without a kind word.
A suggestion of any other kind keeps the plain style.

## Snippets

A snippet is a text template you insert into the query editor. It has a name, a
prefix, a body and the query language it belongs to, and it only shows up in
editors of that language. DBFlux ships six SQL snippets; you can edit or delete
them, and add your own in [Settings → Snippets](SETTINGS.md#snippets).

### Inserting a snippet

- **By prefix.** Type the prefix (for example `sel`) and the snippet appears in
  the completion menu with the kind word **snippet**. Choosing it, as with any
  suggestion, replaces the prefix with the snippet's text.
- **From the picker.** `Ctrl+Alt+J` (`Cmd+J` on macOS), or **Insert snippet** in
  the command palette, opens a filterable list of the snippets of the editor's
  language. Type to filter, move with the arrow keys, and press `Enter` to
  insert the highlighted snippet or `Escape` to close the list. The snippet
  replaces the selection, or goes in at the cursor.

### Placeholders

| Syntax | Meaning |
|---|---|
| `$1`, `$2`… | A field the cursor visits, in numeric order. |
| `${1:default}` | A field that starts with `default` selected, so typing replaces it. |
| `$0` | Where the cursor ends. When the body has no `$0`, the end of the text. |

Repeating a number mirrors the field: every `$1` (or `${1:…}`) shows what you
type in the first one. `\$`, `\}` and `\\` insert a literal `$`, `}` and `\`.
Nested placeholders, variables (`$NAME`) and choices (`${1|a,b|}`) are not
supported; Settings rejects a body that uses them and points at the line and
column.

After the insertion the cursor goes to the first field, with its default text
selected. `Tab` moves to the next field and `Shift+Tab` to the previous one.
While the completion menu is open, `Tab` keeps cycling through the suggestions
(see [Completion](#completion)); with no menu open, `Tab` and `Shift+Tab` move
between fields. The fields start to work when a suggestion is committed, not
during the `Tab` preview.

The session ends when you reach the last field (`$0`), press `Escape`, move the
cursor out of the fields, edit the text outside them, undo the insertion, or
leave Vim Insert mode.

### Built-in snippets

| Prefix | Name |
|---|---|
| `sel` | Select rows |
| `ins` | Insert a row |
| `upd` | Update rows |
| `del` | Delete rows |
| `cte` | Common table expression |
| `cnt` | Count rows |

They are ordinary snippets: edit or delete them in Settings. A built-in you
delete stays deleted.

## Formatting

- `Ctrl+Shift+F` (`Cmd+Option+L` on macOS) — **Format query**.

Format is also the toolbar's Format button, an entry in the pane actions menu,
and a command in the command palette. With a selection, it reformats the
selected text. Without one, it reformats the statement under the cursor, with
the same boundaries as **Run query**, so a buffer with a single statement is
formatted whole. To format every statement, select all (`Ctrl+A`, or `Cmd+A` on macOS) first.
Keywords become uppercase and each clause is indented by two spaces.

Format is available on SQL connections whose language service can format:
PostgreSQL, MySQL/MariaDB, SQLite, SQL Server and the other built-in SQL
drivers. Script documents and other query languages keep the button disabled.
On connections that offer it, the **Format statement** code action (`Ctrl+.` /
`Cmd+.`) still makes the same change for the statement under the cursor.

## Query errors

When a query fails and the database says where, the editor marks the token it
rejected with an error underline, and the error notification offers **Go to
error** next to **Copy error**. The same action is **Go to query error** in the
pane actions menu and the command palette, enabled only while a mark exists. It
has no default key binding. Nothing moves on its own: the cursor and the focus
stay where they were until you invoke it, and then the cursor lands on the
marked token in the editor.

The mark is placed on the statement that ran, whether that was the statement
under the cursor, the whole buffer or the selection, and in a script it is on
the statement that failed. It disappears at your first edit and when you run
again. There is no mark when the database gives no position, when the text sent
differs from the text in the editor (time macros are replaced before a query is
sent), or when you changed the editor while the query was running. PostgreSQL,
Redshift and SQLite report positions; the other drivers show the error without
a mark. The mark appears only while the text that was sent still matches the editor, so an edit before the error returns, or a text change before sending, leaves no mark. The position is never part of the notification text.

## Dangerous-query confirmation

DBFlux detects dangerous operations across languages — SQL `DELETE`/`DROP`/
`TRUNCATE` and `DELETE`/`UPDATE` without a `WHERE`, MongoDB `deleteMany`/`drop`,
Redis `FLUSHALL`/`FLUSHDB`/`KEYS` — and prompts for confirmation before running.
This behavior is governed by settings: dangerous-query confirmation can be turned
off, a `WHERE` clause can be required for `DELETE`/`UPDATE`, and Redis
`FLUSHALL`/`FLUSHDB` can be disabled entirely (in which case those commands are
blocked rather than confirmed).

A connection's environment can add its own rule on top of this: refuse every
change, refuse destructive statements, ask you to type the connection name, or
queue the statement for approval. Those rules apply even when dangerous-query
confirmation is off. See [Environments and safety rules](ENVIRONMENTS.md).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/editor/dangerous-query-dark.webp">
  <img src="images/editor/dangerous-query-light.webp" alt="The dangerous-query confirmation for a DELETE without a WHERE clause">
</picture>

## Scripts (Lua / Python / Bash)

Lua, Python, and Bash documents execute as scripts rather than database queries.
Their output streams live into the document's output area while running, and the
final output is kept as a text result. See `docs/LUA.md` for the embedded Lua
runtime.

## Saved Queries and History

DBFlux keeps a history of completed queries and lets you save named queries.

- `Alt+h` (in the editor), or the History button in the action strip on the
  editor's left edge, opens and closes the query history panel beside the
  editor.
- `Ctrl+s` (`Cmd+s`) — **Save** the current query.
- `Ctrl+Shift+s` (`Cmd+Shift+s`) — **Save file as…**.
- `Ctrl+p` (`Cmd+p`, in the editor) — open the saved-queries browser.

The history panel lists recent and saved queries and stays open while you edit.
Clicking an entry or pressing `Enter` loads it into the editor. While the panel
has focus you can navigate with `Ctrl+j`/`Ctrl+k` (or arrow keys), save a recent
query with `Ctrl+s`, and use the local mnemonics `Ctrl+f` (toggle favorite),
`Ctrl+r` (rename), and `Ctrl+d` (delete). `/` or the search button in the panel
header opens the search field, and `Esc` closes the panel.
