# Vendored `gpui`

This directory is the published `gpui` 0.3.0 crate source plus eleven patches. It exists so the
schema visualizer can pan and zoom, and so agents can drive a running DBFlux window, without
DBFlux depending on a fork of Zed. The third patch makes a dropped window-bound subscription
delivery visible in the log. The fourth lets the automation bridge fill a text input by its
element id. The fifth lets a wrapper report a text input it does not render as read-only.
The sixth adds letter spacing to text styles. The seventh adjusts key dispatch and focus
visibility for the app keymap. The eighth reports to the platform whether a dragged file would
be taken where the pointer is. The ninth lets a platform install its system fonts after the
first window, without that window waiting for them, and keeps the text drawn before they
arrive from aborting the process. The tenth makes a cached view that replays its previous
output keep the accessibility nodes it recorded. The eleventh adds file items to the
clipboard (`ClipboardItem::new_files`, `file_paths`, `file_operation`, `FileOperation`) that
the Linux platform crate writes and reads on X11 and Wayland.

## Why

### Clipboard files

`clipboard-files.patch` is the `vendor/gpui/src/platform.rs` part of #1384 (copy and cut
files through the clipboard on Linux). That change edited the vendored source directly and was
not kept as a patch, so `refresh.sh` dropped it on the move to 0.3.16 (gpui-pre); it is now a patch of its
own, applied last. A `ClipboardItem` holding files carries an `ExternalPaths` entry plus a
string entry with the paths joined by newlines and a metadata marker recording copy or cut, so
`ClipboardEntry` keeps no file-operation variant. `ExternalPaths` text is joined with newlines.
Every local change to this crate must live in one of the patch files, because `refresh.sh`
rebuilds `src/` from the published crate and those files alone.

### Element transform

`crates/dbflux_ui_document/src/schema_viz/mod.rs` renders the whole diagram in graph
coordinates and applies a single parent transform for pan/zoom:

```rust
let diagram_transform = ElementTransform::default()
    .translate(pan)
    .scale(size(zoom, zoom));
```

`ElementTransform` is a visual parent transform whose hit testing, culling and glyph
rasterization stay coherent with the transformed subtree. Upstream gpui does not have it:
upstream gpui (0.3.0 and the 0.3.16 gpui-pre before it) only wires `TransformationMatrix` into sprite primitives, so `div` cannot
be transformed and zooming text would either not render or scale a low-resolution glyph
atlas. The feature is proposed upstream in
[zed-industries/zed#53306](https://github.com/zed-industries/zed/discussions/53306) and
implemented in the branch `feature/53306-gpui-transforms` of `0xErwin1/zed`.

### Frame observer

UI automation lets an agent read the rendered element tree of a DBFlux window, click, type
and dispatch actions the way a browser automation tool drives a page. It is gated behind a
non-default feature in DBFlux, so release builds do not expose it. The in-process bridge
reads each completed frame through GPUI's AccessKit tree and injects synthetic GPUI events,
which needs hooks upstream gpui does not have:

- read-only observation of every completed frame (`FrameObserver`, `Window::observe_frames`)
  with stable element paths, frame-unique node identities, bounds and text provenance, and
  `Window::focus_observed_element` to focus a node by that identity;
- programmatic text entry through the active input handler (`Window::insert_input_text`,
  `Window::replace_input_text`, backed by `replace_all_text` on the platform input handler)
  and `Window::is_prepainting`;
- the `Element::frame_node` and `Element::frame_text` hooks, implemented by `div` and the
  text elements, for details AccessKit does not model;
- the `aria_disabled`, `aria_hidden` and `aria_read_only` builders, which forward to the
  AccessKit node states, and the `frame_metadata`, `frame_action` and `frame_redacted`
  builders; redacted text and values are withheld from observers;
- a `div` with click listeners reports `Role::Button`, and an id-bearing hidden `div` with
  no other role reports `Role::Group`;
- pointer ownership, so a stale native mouse position does not cancel a programmatic hover
  before the physical mouse moves. `Window::dispatch_event` is treated as programmatic
  input; events from the platform go through a separate internal path;
- frame cost and view-cache observation: `FrameObserver::frame_drawn` receives a
  `DrawnFrame` when `Window::draw` returns, with the draw's wall time, the part of it spent
  only because the frame was observed, and a `ViewDraw` per view (rendered or replayed, and
  the `ViewRenderCause` of a render). `FrameObserver::accessibility_frame` hands observers a
  shared `Arc<AccessibilityFrame>` instead of a borrowed frame;
- `Window::request_frame`, which schedules a frame without the view-cache invalidation of
  `Window::refresh`, and `Window::frame_pending`, which reports whether the window is
  invalidated;
- `Window::focus_observed_element` runs a node's AccessKit `Focus` listener when it has one,
  so a composite control can move focus to its inner editor, and falls back to the node's
  own focus handle otherwise. A wrapped `div` contributes its interaction provenance
  (actions, metadata, redaction) during prepaint, and text inside a redacted element no
  longer reaches ancestor labels.

  The `Focus` redirect changed one observable result with the refresh to `eb248ccf`: focusing
  gpui-component's `Input` frame by its element id now runs the frame's `Focus` listener,
  which focuses the inner editor, so `Window::has_input_handler` is true afterwards and
  `Window::replace_input_text` succeeds. Before, the frame's own focus handle took focus and
  no input handler was installed. Only the automation bridge calls
  `focus_observed_element`, so the app itself behaves as before. `bolt`'s
  `controls::input::tests` pins the new result.

These come from [themixednuts/gpui-mcp](https://github.com/themixednuts/gpui-mcp), which
carries them as a patched copy of Zed's `crates/gpui` and lists them for removal as soon as
upstream gains an equivalent API.

### Subscription drop log

`Context::subscribe_in`, `Context::observe_in` and `Context::defer_in` run their callback
through `App::with_window`, and `Window::subscribe` and `Window::observe` through a window
update. Upstream discards the failure of either: the `_in` variants still report the
subscription as alive, and the `Window` variants silently remove it. Nothing is logged, so a
callback that never ran leaves no trace.

The patch logs a `log::warn!` naming the event, emitter and subscriber types when such a
delivery fails while its window is still open, that is, while the window is on
`App::window_update_stack`. The other failures are normal teardown and stay silent: the
window has been closed, or the entity no longer has a window. Return values and delivery
order are unchanged.

Effects are flushed only after a window update has put its window back, so this case is not
expected in normal operation. The warning exists so that, if it does happen, the dropped
callback shows up instead of being guessed at.

### Text input automation

The automation bridge addresses a text input by the element id of gpui-component's `Input`
frame. That frame tracks its own focus handle, while the platform input handler belongs to the
inner editor's focus handle and is only installed when that handle is focused at paint. Focusing
the frame by id and then replacing text through the input handler therefore finds no handler.

The frame already registers an accessibility `SetValue` listener that replaces the whole text,
the path a screen reader uses. The patch adds `Window::set_observed_element_value`, which sends
`SetValue` with an `ActionData::Value` payload to the listeners of a node from the last observed
frame, addressed by element id like `Window::focus_observed_element`. It reuses the listener
dispatch of `Window::handle_a11y_action`, extracted into `dispatch_a11y_action_listeners`, and
returns whether a listener handled the action. The built-in fallbacks of `handle_a11y_action`
(click, focus, blur) are unchanged and are not run by the new method.

It also adds `Window::has_input_handler`, so the bridge can tell apart the two reasons
`Window::replace_input_text` returns `false`: no input handler at all, or a handler that
cannot provide its document range.

### Read-only accessibility

gpui-component's `Input` and `Editor` accept `readonly(true)`, which rejects typing and
pasting, but they never mark their accessibility node read-only, and they register the
`SetValue` listener on every enabled input. A read-only editor therefore looked editable to
assistive technology and to UI automation, and `Window::set_observed_element_value` replaced
its text. The node belongs to gpui-component's input frame, which DBFlux cannot configure.

The patch adds `Window::with_accessibility_read_only`. A wrapper element calls it around the
prepaint of its child, and the first accessibility node the child builds is marked read-only,
as `aria_read_only(true)` would mark it. Its descendants are unaffected, so a search field
inside a read-only editor stays editable. When calls nest, a node built inside the inner call
also satisfies the outer one. `dbflux_components::controls::ReadOnlyEditor` is that wrapper; it
delegates layout, prepaint and paint to the editor and adds no layout node.

Every read-only node of a frame, whether marked this way or with `aria_read_only`, is recorded,
and `SetValue` and `ReplaceSelectedText` requests to it run no listener. This covers
`Window::set_observed_element_value`, which then returns `false`, and requests from an
assistive technology through `Window::handle_a11y_action`.

### Letter spacing

The design system sets its uppercase section labels with tracking (about 0.14em), and
upstream `TextStyle` has no letter spacing. The patch adds `TextStyle::letter_spacing`
(`Pixels`, zero by default) and the `Styled::letter_spacing` builder, so it cascades like
any other text style.

The text element passes the value to the new `WindowTextSystem::shape_text_with_letter_spacing`;
`shape_text` delegates to it with zero, so every existing caller is unchanged. Spacing is
applied after shaping: the wrapped-line cache copies the shaped line, moves each glyph right
by the spacing times the number of characters before it and widens the line by the spacing
times the character count, like CSS. Wrap boundaries are computed from those positions, so
wrapping accounts for the spacing. The spacing is part of the wrapped-line cache key; the
unwrapped `layout_line` cache and its entries are untouched, and a zero spacing takes the
exact code path it took before.

Ellipsis truncation still measures characters without the spacing, so a spaced label that
has to truncate is cut slightly late and relies on its container's `overflow_hidden`. Text
shaped directly through `shape_line` or `shape_text` (canvas painting, the input editor)
ignores the style.

### Keyboard dispatch

The app keymap registers every shortcut as a native GPUI key binding (see
`crates/dbflux_ui_base/src/keymap/mod.rs`). Three behaviours of upstream dispatch get in the
way of that, and the patch changes each of them:

- **A focused clickable element answers Enter and Space.** GPUI turns Enter or Space on a
  focused element with click listeners into a click, but only when the key reaches the
  element's key listeners, and key bindings run before key listeners. A binding for Enter in
  an ancestor context (the keymap binds Enter in many panels) would consume the key first,
  so a focused button could no longer be pressed from the keyboard. The element now marks
  its dispatch node while it is focused and clickable (`Window::claim_activation_keys`), and
  `dispatch_key_event` skips key bindings for an unmodified Enter or Space when the focused
  node carries that mark, the way a focused button behaves in a browser. Keystroke
  interceptors still run first, and a pending key sequence is left alone.
- **An interceptor that stops a key stops every key listener.** When a keystroke
  interceptor calls `stop_propagation`, upstream still calls the first key listener on the
  focus path before it checks the flag. The workspace used to own that first listener, which
  hid the problem; without it, the code editor's Vim key listener saw keys its own
  interceptor had already consumed (Replace mode and a pending `r`). `dispatch_key_down_up_event`
  now returns at once when propagation is already stopped.
- **Focus stays visible while the pointer moves.** `Window::last_input_was_keyboard` flips
  to mouse on every pointer move, which is right for hover suppression but made keyboard
  focus rings disappear as soon as the mouse moved. `Window::keyboard_focus_visible` is set
  by a key press and cleared only by a pointer press or a touch, and the window repaints when
  it changes. `last_input_was_keyboard` and hover behave as before;
  `dbflux_components::primitives::is_keyboard_modality` reads the new flag.

The vendored crate's own test suite does not build outside Zed's tree (it reads assets from
the Zed repository), so the behaviour is covered by DBFlux tests instead:
`controls::button::tests::a_focused_button_takes_enter_before_ancestor_bindings` and
`primitives::focus_ring::tests::moving_the_pointer_keeps_keyboard_focus_visible` in
`dbflux_components`, and the Replace-mode tests in `dbflux_ui_document`'s Vim suite.

### External drop acceptance

A platform file drag that enters a window is answered by the display server's protocol before
the app has said anything: X11's `XdndStatus` told the source to accept the drop wherever the
pointer was, so a window offered files on elements that would ignore them (a row that refuses
them in `can_drop`, plain chrome) showed the source an accepting cursor and received a drop
that did nothing.

`DispatchEventResult::external_drop_accepted` carries the answer. For
`FileDropEvent::Entered` and `FileDropEvent::Pending`, `Window::dispatch_event` asks the
elements under the pointer after dispatching the move, with a `DropAcceptanceProbe` sent
through the mouse listeners. Every element with an `on_drop` listener registers a listener for
the probe next to its mouse-up listener, so the probe reaches the same elements in the same
order as the mouse-up that completes a drop: the first hovered element with a listener for the
dragged type decides, and `can_drop` runs on the dragged value. The answer is `None` for every
other event and when no drag is active, so a platform that does not look at it behaves as
before. `can_drop` is shared between the two listeners, so `Interactivity::can_drop_predicate`
is an `Rc`.

The behaviour is covered by `linux::external_drop_tests` in the Linux platform crate
(`vendor/gpui-pre-linux`, being renamed with the platform crates in T7), because this crate's own test suite does not build
outside Zed's tree.

### Background system fonts

On Linux the text system was created from a font database that `CosmicTextSystem::new` filled
synchronously, which parses every face fontconfig reports: 594 faces on the reference machine
and about half a second with a cold page cache, before the first window could be created. The
platform now starts its text system without them and installs them later, so `Platform` gains
`take_system_font_receiver`: it returns a receiver of `Vec<Cow<'static, [u8]>>` that the
platform fills once its font load finishes, or `None` (the default) when it has nothing to
send.

`App` takes that receiver while it is constructed and spends it on a foreground task: each
message is passed to `TextSystem::add_fonts`, which clears the cached font ids and bumps the
font generation so every cached line layout is rebuilt, then `App::refresh_windows` schedules a
frame so text that fell back to a missing glyph is drawn again with the faces that arrived.
`App::on_fonts_changed` reports the change to the app, which is where a theme re-derives the
family it named from the installed set (gpui-component does this). A platform that loads its
fonts up front has no receiver and none of this runs.

`TextSystem::try_resolve_font` is the non-panicking form of `resolve_font`: it reports a font
stack that no installed family covers instead of panicking. A theme probe needs that while the
system fonts are still on their way, because in that state nothing outside the app's own fonts
is installed and `resolve_font` would abort the process.

Drawing before the fonts arrive is the other half. The first window lays out text before the
system fonts are installed, and a stack it names may be covered by nothing yet: on the
reference machine a path input was set to `.SystemUIFont` before any system font existed, and
`TextSystem::resolve_font` panicked from `TextSystem::line_wrapper`. `resolve_font` now answers
with a font that is installed, after the requested family and every fallback in the stack fail:
the first family in `TextSystem::all_font_names` (the platform's own sorted, deduplicated list),
so the choice is deterministic for a given installed set. The requested weight and style are
tried first and the font's defaults after, so a family that only ships regular faces still
resolves. The substitution is reported once per family and font generation at debug level
(`unresolved_fonts_reported`).

Nothing about that answer survives `add_fonts`: it clears `font_ids_by_font`, including the
cached failures, so the requested family is asked again rather than shadowed by the
substitution, and it bumps the font generation, which discards every line layout
(`LineLayoutCache::clear_if_font_generation_changed`). The line wrapper pool is keyed by the id
`resolve_font` answers with rather than by the requested font, so a family gets a different
wrapper after the fonts arrive, with its own font id and its own measured character widths.
Only when no family at all is installed, which leaves nothing to draw text with, does the panic
remain, and it says so: "…, and no font is installed".

`try_resolve_font` deliberately keeps returning `None` for a stack the installed families do
not cover, so the theme probe can ask again: it answers whether the stack a caller named can be
honoured, not which face the text will be drawn with.

The fallback is covered by
`crates/bolt/src/typography.rs` tests (`an_unresolved_family_uses_an_installed_face`,
`the_requested_family_wins_once_the_system_fonts_arrive`,
`the_default_fallback_stack_is_tried_before_an_installed_family`,
`try_resolve_font_reports_a_stack_no_installed_family_covers` and
`resolving_with_no_installed_font_still_fails_loudly`) through `gpui::TextSystem` and a
platform text system whose families arrive in queued batches; bolt is the crate that installs
the app's own faces at startup, and this crate's own suite cannot run here (see below).

Out of scope, as a follow-up: the SVG renderer keeps its own `SYSTEM_FONT_DB`
(`src/svg_renderer.rs`), built on first use, and the `usvg` text it shapes still resolves
through that database alone. Text inside an SVG therefore ignores the fonts installed after
startup; the same receiver would have to feed it.

The Linux side is the Linux platform crate (`src/linux/system_fonts.rs`). The app side has no automated test here for the same
reason as the patch above: this crate's own test suite needs assets that are not vendored, and
the Linux platform crate cannot take a dev-dependency on `gpui` with `test-support` because cargo
refuses to test a non-member package that has dev-dependencies.

### Replayed view accessibility

A view embedded with `cached(...)` that has not changed replays its previous prepaint and
paint ranges instead of rendering. Upstream reuses hitboxes, the dispatch tree, mouse
listeners and the scene that way, but the accessibility tree is rebuilt from scratch every
frame during prepaint, so a replayed view left no AccessKit nodes in it: its roles, labels,
states and `Click` actions disappeared from screen readers and from the automation bridge's
`AccessibilityFrame::accessibility_node`, while the observed `FrameNode`s (which already had
their own replay) were still there. A tree row replayed from the cache reported only `drag`,
and a fresh automation session could not click the sidebar chevron of an idle app.

The patch treats the accessibility record like the other per-frame ranges:

- `A11y` keeps the previous frame's record (`A11yPrevious`: finished nodes, bounds, focus
  handles, read-only marks, action listeners and the listener registration log) and takes it
  at `begin_frame` / `end_frame`. The copy of the finished nodes is made only while
  accessibility is active for the frame.
- `PrepaintStateIndex` gains `a11y_nodes_index`, the count of finished nodes, so a view's
  prepaint range names the nodes it recorded. `Window::reuse_prepaint` calls
  `A11y::reuse_nodes`, which copies those nodes into the current frame. A node whose parent
  is outside the range is attached, in order, to the node that is open at the replay, so the
  parent link and child order are rebuilt from the tree as it is now; node ids come from the
  element path and do not change. Bounds, focus handle and read-only mark travel with the
  node, and the node that held focus (or the active descendant) keeps it. A node whose id
  is already in the frame is dropped with its whole subtree and removed from its parent's
  child list, as a discarded fresh node is, so no node is listed twice and none is orphaned.
  The first node a replay carries over consumes the pending
  `with_accessibility_read_only` mark, as the first node of a fresh render does, and the
  view's cache key holds whether a mark was pending when it was drawn: a view embedded
  under a different read-only state renders again, so a replayed node never reports a
  stale read-only state. Debug builds assert that a replayed node or listener range lies
  inside the previous frame's record.
- Action listeners are registered during paint and cannot be cloned, so `PaintIndex` gains
  `a11y_listeners_index`, the length of the frame's listener log, and `Window::reuse_paint`
  moves the listeners that range registered out of the previous frame, in registration order.
- A view whose output was drawn while accessibility was inactive has no nodes to replay, so
  `view_cache_miss` renders it again (reported as `ViewRenderCause::ObservationChanged`) the
  first time accessibility is active. `ViewElementState::a11y_recorded` tracks it.

A view that renders again (its own notify, a moved bounds or transform, a refresh) records
its nodes anew, so no stale node survives, and a view that leaves the tree is no longer
replayed, so no orphan remains. Debug builds do not carry the per-node provenance
(`NodeDebugInfo`) of a replayed node into `debug_a11y_tree_json`.

Covered by `tests/replayed_view_accessibility.rs`, the one test target of this crate that
builds outside Zed's tree, because the library's own test targets need assets that are not
vendored: `cargo test --manifest-path vendor/gpui/Cargo.toml --features test-support
--test replayed_view_accessibility`. It needs the `[[test]]` table that `refresh.sh` appends
to the manifest.

### Why vendor

Depending on either fork would put `main` back on a personal git source for the whole
dependency graph — the same shape of coupling that #639 removed when it dropped the patched
blade fork. Vendoring instead keeps every consumer on the published crate and confines the
delta to this directory.

## Provenance

- Base: the official `gpui` 0.3.0 crate published on crates.io from
  [zed-industries/gpui](https://github.com/zed-industries/gpui) (`.cargo_vcs_info.json`:
  commit `531fd5df2f7fb9c6f8406f885c5254dfa5755ba9`, `path_in_vcs = crates/gpui`), trimmed of
  `examples/`, `docs/`, `test_fonts/`, `tests/` and their target tables. Archive SHA-256
  `92c8921628e3982138048a3f759d156040a440ca299c99977a8472e4c311035c`, equal to the `cksum` in
  the crates.io index. It replaces `gpui-pre` 0.3.16, a snapshot of Zed's `crates/gpui`
  (`zed@344bcda`); the crate and its sibling crates (`gpui-macros`, `gpui_util`,
  `gpui_scheduler`, ...) lost the `-pre` names.
- Patch 1: `element-transform.patch`, the diff of
  `0xErwin1/zed@978c6b45cb966f2d02bfc11cd8c1c4696b7c3fd8` (branch
  `feature/53306-gpui-transforms`) against Zed's `main` at its merge base — 14 commits over
  eight files (`src/path_builder.rs` is new in the delta), rebased onto gpui 0.3.0, 2384 diff lines.
- Patch 2: `frame-observer.patch`, the GPUI delta of
  `themixednuts/gpui-mcp@eb248ccf43847797b9067c47eeef1dd188dc03a6` (2026-10-09; `vendor/gpui`,
  licensed Apache-2.0 like the rest of this crate) against the Zed commit it snapshots,
  `zed@16c9aa7ea6d897a8044d9501cde1b295256722f2`, rebased onto this directory with patch 1
  already applied — nine files, 2191 diff lines (rebased onto 0.3.0). Refreshed on 2026-10-31 from `7b834c17`
  (2026-09-22, eight files, 1596 diff lines) together with `vendor/gpui-mcp`; the refresh
  added frame cost and view-cache observation, `request_frame` / `frame_pending`, the
  AccessKit `Focus` redirect in `focus_observed_element`, wrapper interaction provenance and
  redaction of text inside redacted elements, and touched `src/view.rs` for the first time.
  Patches 3 to 8 apply on top of it unchanged.
- Patch 3: `subscription-drop-log.patch`, written for DBFlux against this directory with
  patches 1 and 2 applied — three files, 172 diff lines. It has no upstream counterpart.
- Patch 4: `text-input-automation.patch`, written for DBFlux against this directory with
  patches 1 to 3 applied — one file, 105 diff lines. It has no upstream counterpart.
- Patch 5: `read-only-accessibility.patch`, written for DBFlux against this directory with
  patches 1 to 4 applied — three files, 108 diff lines. It has no upstream counterpart.
- Patch 6: `letter-spacing.patch`, written for DBFlux against this directory with
  patches 1 to 5 applied — five files, 302 diff lines. It has no upstream counterpart.
- Patch 7: `keyboard-dispatch.patch`, written for DBFlux against this directory with
  patches 1 to 6 applied — three files, 171 diff lines. It has no upstream counterpart.
- Patch 8: `external-drop-acceptance.patch`, written for DBFlux against this directory with
  patches 1 to 7 applied — two files, 145 diff lines. It has no upstream counterpart.
- Patch 9: `background-system-fonts.patch`, written for DBFlux against this directory with
  patches 1 to 8 applied — three files, 175 added and 5 removed lines. It has no upstream
  counterpart. `App::install_system_fonts` logs the batch it installed and the size of the
  family set the text system now shapes with: both probes that ride `App::on_fonts_changed`
  stay silent when they have nothing to correct, so without it a cold-start log cannot tell a
  finished install from one that never ran.
- Patch 10: `replayed-view-accessibility.patch`, written for DBFlux against this directory
  with patches 1 to 9 applied — three files (`src/window.rs`, `src/window/a11y.rs`,
  `src/view.rs`), 195 added and 5 removed lines. It has no upstream counterpart.
- `[workspace]` is appended to `Cargo.toml` so Cargo does not expect this crate in the
  parent workspace's member list.

The patches are applied in that order, and each one is written against the tree the
previous ones produce. They were regenerated against 0.3.0 when the base moved from gpui-pre 0.3.16, so
`refresh.sh 0.3.0` applies all eleven without a reject and reproduces `src/` exactly. All use
the same path layout (`a/crates/gpui/src/...`, applied with `-p3`). None of the ten was
dropped for 0.3.0: upstream has none of what they add (each one's symbols are absent from the published 0.3.0 source and the patches apply without a duplicate definition).

### Manual merges

A refresh to a newer base usually needs a human edit in these places, all in `src/window.rs`.
**Re-check them after every refresh**, then regenerate each patch from the merged tree so the
next refresh starts clean again.

1. The `use crate::{...}` import list. Upstream reorders it by rustfmt, so both patches
   reject their hunk there. Add `ElementTransform` (patch 1) and `FrameBuilder`,
   `FrameCheckpoint`, `FrameObserver`, `FrameParent` (patch 2) by hand.
2. The tuple destructured from each `DeferredDraw` in `Window::prepaint_deferred_draws`.
   Patch 1 adds `transform` and `content_mask` to it and patch 2 adds `observed_parent`;
   gpui-mcp's hunk was written against a tuple without the first two, so it was merged by
   hand when patch 2 was rebased. Patch 2 now carries the merged form and applies cleanly
   on top of patch 1, but if patch 1 changes that loop, patch 2 rejects there and needs the
   same merge again.
3. `Window::draw`, where patch 2 moves the AccessKit `end_frame` before painting so frame
   observers receive the tree, sends the platform update only when the platform
   accessibility flag was active for the whole frame, and times the draw for
   `FrameObserver::frame_drawn`. Upstream edits that block often (0.3.9 added draw-phase
   profiling around it, and `draw_duration` is computed outside the `profiler` block), so
   its hunks are ported by hand.
4. `prepaint_view` in `src/view.rs`, whose cache check patch 1 extends with the transform.
   Patch 2 replaces that check with `view_cache_miss`, so the transform comparison is merged
   into it by hand.
5. The activation-key branch of `Window::dispatch_key_event` (patch 7). It calls
   `finish_dispatch_key_event`, whose signature follows upstream: 0.3.9 added
   `recognized_keystroke` and `input_preference`, which the branch passes as the other
   early returns there do.
6. `Window::reuse_prepaint` and `Window::reuse_paint`, where patch 10 replays a cached
   view's AccessKit nodes and action listeners next to the hitboxes and scene ranges, and the
   `view_cache_miss` check in `src/view.rs`, which patch 10 extends with `a11y_recorded`.
   Upstream edits both reuse paths whenever it adds a new per-frame range.

### Port to 0.3.0

The move from gpui-pre 0.3.16 to gpui 0.3.0 left 6 rejected hunks in 5 patches (all other hunks
applied, some with offsets), and no patch was dropped. The hand ports, all of them import or
context drift rather than behaviour:

- `element-transform.patch`, `src/styled.rs`: `ElementTransform` joins the `use crate::{...}`
  list (upstream's list no longer starts with `self as gpui`).
- `element-transform.patch`, `src/window.rs`: `Window::paint_glyph` and `Window::paint_emoji`
  have no `compensate_glyph_sprite_bounds` code at the sprite bounds in 0.3.0, so the
  `local_bounds` computation is written in by hand, and the subpixel and emoji sprites go through
  `Window::insert_primitive` so they carry the transform. The monochrome sprite hunk applied.
- `frame-observer.patch`, `src/element.rs`: the `Element::frame_node` and
  `Element::frame_text` hooks are added after `write_a11y_info`, whose doc comment now links
  the web accessibility guide instead of `crate::_accessibility`. (`src/_accessibility.rs` and
  `src/_ownership_and_data_flow.rs` no longer exist upstream; nothing here depends on them.)
- `letter-spacing.patch`, `src/styled.rs`: `Pixels` joins the import list.
- `background-system-fonts.patch`: `borrow::Cow` joins `src/app.rs`'s imports and `mpsc` joins
  `src/platform.rs`'s `futures::channel` import.

The manifest filtering of `refresh.sh` needed no change: 0.3.0's published `Cargo.toml` has the
same `[[example]]` / `[[test]]` tables, `[package.metadata.cargo-shear]` block and feature list
as gpui-pre's, with `package =` renames pointing at the unprefixed crates. Its own
`[package.metadata.gpui-pre]` table is gone. The `tracing` machete exemption and the
`replayed_view_accessibility` `[[test]]` are still appended.

Verification of the port, in a scratch copy three levels deep with the placeholder assets
below: `cargo check --features test-support` and `cargo clippy --features test-support` are
clean, `cargo test --features test-support --test replayed_view_accessibility` passes 11 of 11,
and `cargo test --features test-support --lib` passes 574 and fails the same six asset tests
(`platform::image_tests::test_image_to_image_data_applies_exif_orientation` and five in
`svg_renderer::tests`). The randomized-tree property tests now run with their attribute intact.

### Port to 0.3.16 (from 0.3.9, kept for the record)

The move from 0.3.9 to 0.3.16 rejected 71 hunks and needed these semantic ports; a later
refresh that rejects in the same places should keep them:

- **`src/scene.rs` was reworked upstream** (deferred layers, `Scene::push_layer()` without
  bounds, native views, animated sprites, `PaintedPath` tiles). Patch 1 now works like this:
  `Scene::insert_transformed_primitive` applies the transform with `Primitive::transform`
  and then calls upstream's `try_insert_primitive`, so culling and layer bounds use the
  transformed geometry (`Primitive::clipped_bounds` already honours sprite transformations).
  A layer needs no transform of its own, so `push_transformed_layer` and the bounds of
  `Window::paint_layer` are gone; the transformed-layer unit test checks the painted quad.
  `scene::transform_bounds` is a thin wrapper over upstream's
  `TransformationMatrix::transform_bounds`.
- **Paths** are binned into device-pixel tiles inside `Window::paint_path`, so the scene
  cannot move them. `paint_path` moves the curves first with the new `Path::transformed`
  (`src/path_builder.rs`, which splits curves again where a rotation breaks monotonicity)
  and inserts the result with the unit transform.
- **Animated sprites** keep the transform they were painted under in
  `SpriteAnimation::parent_transform`; `advance_animations` composes it with each pose, so
  an animation inside a transformed element is not reset to the untransformed pose.
  `Scene::replay` inserts them through `insert_animation`, which does not transform twice.
  The window passes `current_transform()` to `Scene::insert_animated_sprite` when it paints an animated SVG.
- **`ViewElementCacheKey`** now also holds `opacity`, which upstream compares by bits;
  `view_cache_miss` takes it as a parameter next to the transform.
- **Pointer ownership** also covers upstream's new `BackGesture` and `Scroll` inputs.
- **`App::window_update_stack`** now holds `WindowUpdateEntry` values, so
  `warn_if_window_on_update_stack` (patch 3) matches on `entry.window_id`.
- **Letter spacing** is part of upstream's wrapped-line cache key next to `max_lines`, and
  the unwrapped layout is an `Arc<LineLayout>`, so `letter_spaced_layout` wraps its result
  in a new `Arc`. The `layout_wrapped_line` tests pass a zero spacing.
- **System fonts**: upstream caches font resolution as `CachedFont::{Direct, Fallback,
  Missing}`. The installed-family substitution of `resolve_font` is cached as `Fallback`
  under the requested font (cleared by `add_fonts`), and `try_resolve_font` and the
  substitution look families up through `installed_font_id`, which only accepts `Direct`
  entries, so a cached substitution never answers `try_resolve_font`.
  `fonts_changed_observers` is a `SingleSubscriberSet`, like its siblings.
- **`IntoElement`** is now implemented for every `Element` by upstream, so an element type
  that also writes `impl IntoElement for X` no longer compiles (E0119). The test target
  `tests/replayed_view_accessibility.rs` dropped its own impl; so must any wrapper in the
  app crates.
- **Toolchain**: `gpui-pre-macros` 0.3.16 (now `gpui-macros`) called `str::trim_prefix`, so the workspace needs
  rustc 1.100 or newer.
- clippy (`unnecessary_to_owned`) flags `to_vec` in `A11y::reuse_listeners`; it iterates
  `registered.iter().copied()` instead.

The library's own unit tests still do not build outside Zed's tree, but the ones the
patches added can be run from a throwaway copy of this directory placed three levels deep
(`x/y/gpui`), with empty placeholder files at `x/assets/fonts/ibm-plex-sans/IBMPlexSans-Regular.ttf`,
`x/assets/fonts/lilex/Lilex-Regular.ttf` and `examples/image/exif-orientation-rotate-180.jpg`,
and the `#[gpui::property_test]` attribute removed from `src/randomized_element_tree.rs`:
`cargo test --features test-support --lib` then passes everything except the six tests
that need those real assets (`platform::image_tests::*` and five in `svg_renderer::tests`).

### Deliberate deviations

The vendored delta is not byte-identical to the fork's branch in one deliberate place:
the `src/text_system/line.rs` hunk imports only `ScaledPixels` and `TransformationMatrix`,
dropping the `ShapedGlyph` and `ShapedRun` that upstream's current code no longer needs.
Without that trim the crate builds with an `unused_imports` warning, and a path dependency
is linted as first-party code, so `cargo clippy --workspace -- -D warnings` would fail.

Patch 2 leaves out three parts of gpui-mcp's GPUI delta:

- Its font-family fallback change in `src/text_system.rs`, which makes a fallback family
  keep the requested weight, style and OpenType features. It has nothing to do with
  automation and would change how text renders in every window of the app, so it does not
  ride along with a feature that is off by default. Nothing in the patch depends on it.
- Its whitespace-only cleanup of two doc comments in `src/_accessibility.rs`.
- Its view-scoped redraws in `src/elements/div.rs`: pressing and releasing an element with
  click or drag handlers, its active state, and showing a tooltip notify the view that
  painted the element instead of refreshing the window, and hiding a tooltip calls
  `request_frame`. Upstream calls it the one change that alters GPUI's behavior rather than
  adding to it. The bridge does not depend on it, and DBFlux keeps upstream gpui's redraws,
  so it stays out of a patch that only ships with the automation feature in mind.

The ported `view_cache_miss` also compares the view's `transform`, which patch 1 added to
the view cache key: a view drawn under a new element transform renders again, as it did
before the refresh, and reports `ViewRenderCause::LayoutChanged`.

The manifest also carries a `[package.metadata.cargo-machete]` exemption for `tracing`,
which the published crate does not declare: CI runs `cargo machete` over the whole
directory tree, so it analyses this crate too, and upstream only reaches `tracing` through
a cfg'd path the heuristic does not follow. Upstream records the same crate in its
`[package.metadata.cargo-shear]` list for the same reason. `refresh.sh` appends the block,
so a refresh reproduces it.

## Refreshing

```sh
vendor/gpui/refresh.sh 0.3.0   # new upstream version
```

The script downloads the published crate, rebuilds this directory from it and re-applies
`element-transform.patch`, `frame-observer.patch`, `subscription-drop-log.patch`,
`text-input-automation.patch`, `read-only-accessibility.patch`, `letter-spacing.patch`,
`keyboard-dispatch.patch`, `external-drop-acceptance.patch`,
`background-system-fonts.patch`, `replayed-view-accessibility.patch` and `clipboard-files.patch`. It leaves a
`<file>.<patch>.rej` file behind for any hunk that no longer applies, for example
`src/window.rs.frame-observer.rej`; resolve them by reading the rejected hunk and porting
it (see [Manual merges](#manual-merges)), then delete the `.rej`.

Afterwards, update the `[patch.crates-io]` version constraint in the root `Cargo.toml`
(`gpui = "=0.3.0"`, the platform crates and `gpui-component` as needed) and run:

```sh
cargo check -p gpui --manifest-path vendor/gpui/Cargo.toml   # patches still compile
cargo nextest run -p dbflux_schema_viz                               # layout is unchanged
cargo check --workspace
```

When one of the features lands in a published `gpui`, drop its patch from the list in
`refresh.sh` and from this file. When both have landed, delete this directory and the
`[patch.crates-io]` entry with it: neither the schema visualizer nor the automation bridge
needs a change.
