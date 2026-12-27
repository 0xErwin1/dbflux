//! The choice each key or certificate file has: send its content, or use the
//! file the machine already has.

use std::collections::HashSet;

use dbflux_components::controls::{InputEvent, InputState};
use dbflux_core::CarriedFileKind;
use dbflux_machine_link::{CarriedFileRef, is_machine_path};
use gpui::prelude::*;
use gpui::{Context, Entity, FocusHandle, ScrollAnchor, ScrollHandle, Subscription, Window};

use super::{CopyConnectionDialog, Load, Refusal, preview_of};

pub(super) struct FileControls {
    pub(super) kind: CarriedFileKind,
    pub(super) path: Entity<InputState>,
    /// The tab stop of the row's choice.
    pub(super) choice_focus: FocusHandle,
    pub(super) anchor: ScrollAnchor,
}

/// What to bring into view on the next frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ScrollTarget {
    Row(CarriedFileKind),
    RefusedBox,
}

pub(super) struct MachineFiles {
    pub(super) controls: Vec<FileControls>,
    pub(super) chosen: HashSet<CarriedFileKind>,
    /// The scroll position of the dialog body.
    pub(super) scroll: ScrollHandle,
    pub(super) box_anchor: ScrollAnchor,
    pub(super) pending_scroll: Option<ScrollTarget>,
    /// The machine the path fields' placeholders currently name.
    placeholder_machine: String,
}

impl MachineFiles {
    pub(super) fn new(
        window: &mut Window,
        cx: &mut Context<CopyConnectionDialog>,
    ) -> (Self, Vec<Subscription>) {
        let scroll = ScrollHandle::new();
        let mut subscriptions = Vec::new();
        let controls = CarriedFileKind::ALL
            .into_iter()
            .map(|kind| {
                let path = cx.new(|cx| InputState::new(window, cx));
                subscriptions.push(cx.subscribe(
                    &path,
                    |this, _, event: &InputEvent, cx| match event {
                        InputEvent::Change => this.apply_file_choices(cx),
                        InputEvent::PressEnter { .. } => this.copy(cx),
                        _ => {}
                    },
                ));
                FileControls {
                    kind,
                    path,
                    choice_focus: cx.focus_handle(),
                    anchor: ScrollAnchor::for_handle(scroll.clone()),
                }
            })
            .collect();
        let files = Self {
            controls,
            chosen: HashSet::new(),
            box_anchor: ScrollAnchor::for_handle(scroll.clone()),
            scroll,
            pending_scroll: None,
            placeholder_machine: String::new(),
        };
        (files, subscriptions)
    }

    /// Back to copying every file, for a newly opened connection.
    pub(super) fn reset(&mut self, window: &mut Window, cx: &mut Context<CopyConnectionDialog>) {
        self.chosen.clear();
        self.pending_scroll = None;
        self.scroll.set_offset(gpui::Point::default());
        for control in &self.controls {
            control
                .path
                .update(cx, |input, cx| input.set_value("", window, cx));
        }
    }

    pub(super) fn name_machine(
        &mut self,
        machine: &str,
        window: &mut Window,
        cx: &mut Context<CopyConnectionDialog>,
    ) {
        if self.placeholder_machine == machine {
            return;
        }
        self.placeholder_machine = machine.to_string();
        let placeholder = dbflux_i18n::t!("machines.copy.file.path_placeholder", machine = machine);
        for control in &self.controls {
            control.path.update(cx, |input, cx| {
                input.set_placeholder(placeholder.clone(), window, cx)
            });
        }
    }

    pub(super) fn control(&self, kind: CarriedFileKind) -> Option<&FileControls> {
        self.controls.iter().find(|control| control.kind == kind)
    }

    fn declared(&self, cx: &gpui::App) -> Vec<CarriedFileRef> {
        self.controls
            .iter()
            .filter(|control| self.chosen.contains(&control.kind))
            .map(|control| CarriedFileRef {
                kind: control.kind,
                path: control.path.read(cx).value().to_string(),
            })
            .collect()
    }
}

/// What a file's row says under its choice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RowState {
    Copied,
    CannotCopy(dbflux_machine_link::FileProblem),
    NoPath,
    NotAbsolute,
    Refused,
    MachineFile,
}

impl CopyConnectionDialog {
    pub(super) fn row_state(&self, kind: CarriedFileKind, cx: &gpui::App) -> RowState {
        if self.files.chosen.contains(&kind) {
            let path = self
                .files
                .control(kind)
                .map(|control| control.path.read(cx).value().to_string())
                .unwrap_or_default();
            if path.trim().is_empty() {
                return RowState::NoPath;
            }
            if !is_machine_path(&path) {
                return RowState::NotAbsolute;
            }
            return match self.refusal_for_selection() {
                Some(Refusal::File {
                    kind: Some(refused),
                    ..
                }) if *refused == kind => RowState::Refused,
                _ => RowState::MachineFile,
            };
        }
        let problem = match &self.load {
            Load::Ready(loaded) => loaded
                .source
                .file_problems
                .iter()
                .find(|entry| entry.kind == kind)
                .map(|entry| entry.problem.clone()),
            _ => None,
        };
        problem.map_or(RowState::Copied, RowState::CannotCopy)
    }

    pub(super) fn choose_file(
        &mut self,
        kind: CarriedFileKind,
        on_machine: bool,
        cx: &mut Context<Self>,
    ) {
        if self.sending || self.files.chosen.contains(&kind) == on_machine {
            return;
        }
        if on_machine {
            self.files.chosen.insert(kind);
        } else {
            self.files.chosen.remove(&kind);
        }
        self.apply_file_choices(cx);
        self.scroll_to_first_problem(cx);
    }

    /// Writes the choices into what the copy is built from, and drops what the
    /// machine said about the files before they changed.
    fn apply_file_choices(&mut self, cx: &mut Context<Self>) {
        let declared = self.files.declared(cx);
        let Load::Ready(loaded) = &mut self.load else {
            return;
        };
        if loaded.source.server_local_files == declared {
            return;
        }
        loaded.source.server_local_files = declared;
        loaded.preview = preview_of(&loaded.source, loaded.auth.as_ref());
        if matches!(self.refusal, Some((_, Refusal::File { .. }))) {
            self.refusal = None;
        }
        cx.notify();
    }

    /// Brings the first file that keeps the copy from being sent into view, so
    /// the reason the button is disabled can be read on a small screen.
    pub(super) fn scroll_to_first_problem(&mut self, cx: &mut Context<Self>) {
        let Load::Ready(loaded) = &self.load else {
            return;
        };
        if loaded.preview.can_copy() {
            return;
        }
        let problem = loaded.preview.files.iter().find(|file| {
            matches!(
                self.row_state(file.kind, cx),
                RowState::CannotCopy(_) | RowState::NoPath | RowState::NotAbsolute
            )
        });
        if let Some(file) = problem {
            self.files.pending_scroll = Some(ScrollTarget::Row(file.kind));
            cx.notify();
        }
    }

    pub(super) fn apply_pending_scroll(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let anchor = match self.files.pending_scroll.take() {
            Some(ScrollTarget::Row(kind)) => self
                .files
                .control(kind)
                .map(|control| control.anchor.clone()),
            Some(ScrollTarget::RefusedBox) => Some(self.files.box_anchor.clone()),
            None => None,
        };
        if let Some(anchor) = anchor {
            anchor.scroll_to(window, cx);
        }
    }
}
