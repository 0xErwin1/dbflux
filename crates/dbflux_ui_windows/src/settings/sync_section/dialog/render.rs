use dbflux_app::keymap::{Command, ContextId};
use dbflux_app::sync::worker::Reason;
use dbflux_components::composites::help;
use dbflux_components::controls::{Button, Checkbox, Input, InputIndentInline, InputOutdentInline};
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::{Modal, ModalVariant};
use dbflux_components::primitives::{
    BannerBlock, BannerVariant, Chamfer, ChamferRing, Icon, Text, TitleLook,
};
use dbflux_components::tokens::{ChamferCut, ChromeColors, ModalMetrics, Spacing, ui};
use dbflux_storage::SyncCollection;
use dbflux_ui_base::keymap::shortcut_label;
use dbflux_ui_base::sync::Words;
use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;
use gpui_component::input::{Textarea, TextareaState};

use super::screen::{AskForm, ChangeForm, CreateForm, RecoverForm, Retry, Screen};
use super::{DialogKind, FlowDialog};

/// Where the artboards put what went wrong.
enum Problem {
    Invite(String),
    Words(String),
    Server(String),
    Name(String),
    Banner(String),
}

/// The id of the field of an asked word.
const WORD_IDS: [&str; 3] = ["sync-word-0", "sync-word-1", "sync-word-2"];

/// The words are drawn in four columns of six.
const ROWS: usize = 6;

impl FlowDialog {
    fn problem(&self) -> Option<Problem> {
        let reason = self.reason.as_ref()?;
        let text = |key: &str| dbflux_i18n::t!(key);
        let lost = |creating: bool| {
            Problem::Banner(text(if creating {
                "sync.dialog.lost_keep_words"
            } else {
                "sync.dialog.lost"
            }))
        };

        let problem = match (reason, &self.screen) {
            // Those screens say it with their own banner or under their fields.
            (_, Screen::LoseKeys | Screen::Unconfirmed | Screen::Outcome(_)) => return None,
            (Reason::NeedsDetails | Reason::KeysNotHeld(_), _) => return None,
            (Reason::WrongWords(_), Screen::Ask(_)) => return None,
            (Reason::InviteInvalid, Screen::Create(_)) => {
                Problem::Invite(text("sync.dialog.invite_invalid"))
            }
            (
                Reason::ServerAddress,
                Screen::Create(_) | Screen::Recover(_) | Screen::Join { .. },
            ) => Problem::Server(text("sync.dialog.server_invalid")),
            (Reason::DeviceName, Screen::Create(_) | Screen::Recover(_) | Screen::Join { .. }) => {
                Problem::Name(text("sync.dialog.name_long"))
            }
            (Reason::WordCount(count), Screen::Recover(_) | Screen::Change(_)) => {
                Problem::Words(dbflux_i18n::t!("sync.dialog.word_count", n = count))
            }
            (
                Reason::BadCode | Reason::NoRequest | Reason::NotThisCode | Reason::Expired { .. },
                Screen::Code(_),
            ) => Problem::Invite(text("sync.dialog.no_request")),
            (Reason::UnknownWords(positions), Screen::Recover(_) | Screen::Change(_)) => {
                let first = positions.first().copied().unwrap_or_default();
                Problem::Words(dbflux_i18n::t!("sync.dialog.unknown_word", n = first))
            }
            (Reason::WordsRefused | Reason::OtherWords, Screen::Change(_)) => {
                Problem::Words(text("sync.dialog.not_present_words"))
            }
            (Reason::WordsRefused, Screen::Recover(_)) => {
                Problem::Banner(text("sync.dialog.words_refused"))
            }
            (Reason::OtherWords, Screen::Recover(_)) => {
                Problem::Banner(text("sync.dialog.other_words"))
            }
            // A creation that goes on has shown its words already.
            (Reason::Offline, Screen::Create(form)) if form.fixed => lost(true),
            (Reason::Offline, Screen::Create(_) | Screen::Change(_)) => {
                Problem::Banner(text("sync.dialog.unreachable"))
            }
            (Reason::Offline, Screen::Ask(_) | Screen::Waiting) => {
                lost(self.kind == DialogKind::Create)
            }
            (Reason::Offline, Screen::Recover(_)) => lost(false),
            (Reason::Offline, Screen::Revoke(_)) => {
                Problem::Banner(self.revoke_failed("sync.dialog.revoke_unreachable"))
            }
            (_, Screen::Review(_)) => Problem::Banner(self.general(reason)),
            (Reason::Offline, Screen::KindOff { delete: true }) => {
                Problem::Banner(self.still_on_server())
            }
            (Reason::Offline, Screen::TurnOff { .. }) => {
                Problem::Banner(text("sync.dialog.turn_off_unreachable"))
            }
            _ => Problem::Banner(self.general(reason)),
        };

        Some(problem)
    }

    /// A failure no artboard names: what the server answered, or what was not
    /// done.
    pub(super) fn general(&self, reason: &Reason) -> String {
        match reason {
            Reason::SpaceFull => return dbflux_i18n::t!("sync.state.space_full"),
            Reason::Backup(error) => {
                return dbflux_i18n::t!("sync.dialog.backup_failed", error = error);
            }
            _ => {}
        }
        if let Reason::Server(Some(status)) = reason {
            return dbflux_i18n::t!("sync.state.server_answered", status = status);
        }

        dbflux_i18n::t!(match self.kind {
            DialogKind::Create => "sync.dialog.failed_create",
            DialogKind::Recover => "sync.dialog.failed_recover",
            DialogKind::Change => "sync.dialog.failed_change",
            DialogKind::Join => "sync.dialog.failed_join",
            DialogKind::Approve => "sync.dialog.failed_approve",
            DialogKind::Revoke(_) => return self.revoke_failed("sync.dialog.failed_revoke"),
            DialogKind::TurnOff => "sync.dialog.failed_turn_off",
            DialogKind::FirstSync(_) => "sync.dialog.failed_first",
            DialogKind::KindOff(SyncCollection::SavedSqlQuery) => "sync.dialog.failed_stop_queries",
            DialogKind::KindOff(SyncCollection::Snippet) => "sync.dialog.failed_stop_snippets",
        })
    }

    /// A line about the device that is revoked, which may have no name here.
    fn revoke_failed(&self, key: &str) -> String {
        match &self.target {
            Some(device) => dbflux_i18n::t!(key, device = device),
            None => dbflux_i18n::t!(format!("{key}_unnamed").as_str()),
        }
    }

    /// Whether the main button offers the same again.
    fn offers_retry(&self) -> bool {
        matches!(self.problem(), Some(Problem::Banner(_)))
            && !matches!(self.reason, Some(Reason::WordsRefused | Reason::OtherWords))
    }

    fn title(&self) -> (String, AppIcon) {
        let change = self.kind == DialogKind::Change;
        let key = match &self.screen {
            Screen::JoinCode { .. } => "sync.dialog.code_title",
            Screen::Compare { .. } => "sync.dialog.compare_title",
            Screen::Added { .. } => "sync.dialog.added_title",
            Screen::Ended { .. } if self.kind == DialogKind::Join => "sync.dialog.failed_join",
            Screen::Ended { .. } => "sync.dialog.failed_approve",
            Screen::Words { .. } if change => "sync.dialog.new_words_title",
            Screen::Words { .. } => "sync.dialog.words_title",
            Screen::Ask(_) if change => "sync.dialog.check_new_title",
            Screen::Ask(_) => "sync.dialog.check_title",
            _ => match self.kind {
                DialogKind::Create => "sync.dialog.create_title",
                DialogKind::Recover => "sync.turn_on.recover",
                DialogKind::Change => "sync.dialog.change_title",
                DialogKind::Join => "sync.dialog.join_title",
                DialogKind::Approve => "sync.dialog.add_title",
                DialogKind::Revoke(_) => "sync.unfinished.revocation",
                DialogKind::TurnOff => "sync.dialog.turn_off_title",
                DialogKind::FirstSync(_) => "sync.dialog.review_title",
                DialogKind::KindOff(SyncCollection::SavedSqlQuery) => {
                    "sync.dialog.stop_title_queries"
                }
                DialogKind::KindOff(SyncCollection::Snippet) => "sync.dialog.stop_title_snippets",
            },
        };
        let icon = match &self.screen {
            Screen::Revoke(_) => AppIcon::Trash2,
            Screen::TurnOff { .. } | Screen::KindOff { .. } => AppIcon::CircleSlash,
            Screen::Review(_) => AppIcon::RefreshCcw,
            Screen::Ended { .. } => AppIcon::TriangleAlert,
            Screen::Compare { .. } => AppIcon::ShieldAlert,
            Screen::Added { .. } => AppIcon::CircleCheck,
            Screen::JoinCode { .. } => AppIcon::KeyRound,
            _ if self.kind == DialogKind::Join => AppIcon::RefreshCcw,
            _ if self.kind == DialogKind::Approve => AppIcon::Plus,
            Screen::Unconfirmed | Screen::Outcome(Words::Neither) => AppIcon::TriangleAlert,
            _ if self.kind == DialogKind::Create
                && matches!(self.screen, Screen::Create(_) | Screen::Waiting) =>
            {
                AppIcon::RefreshCcw
            }
            _ => AppIcon::KeyRound,
        };

        let title = match (&self.screen, &self.target) {
            (Screen::Revoke(_), Some(device)) => {
                dbflux_i18n::t!("sync.dialog.revoke_title", device = device)
            }
            _ => dbflux_i18n::t!(key),
        };

        (title, icon)
    }

    /// The main button: its label, its icon and what it says while busy.
    fn main_action(&self) -> (&'static str, Option<AppIcon>, &'static str) {
        let (label, icon) = match &self.screen {
            Screen::Create(_) | Screen::Change(_) | Screen::Words { .. } => {
                ("sync.action.continue", Some(AppIcon::ArrowRight))
            }
            Screen::Ask(_) if self.kind == DialogKind::Change => {
                ("sync.dialog.change_words", Some(AppIcon::Check))
            }
            Screen::Ask(_) => ("sync.turn_on.create_button", Some(AppIcon::Check)),
            Screen::Recover(_) => ("sync.turn_on.recover_button", Some(AppIcon::Check)),
            Screen::Waiting | Screen::Unconfirmed => {
                ("sync.dialog.try_again", Some(AppIcon::RefreshCcw))
            }
            Screen::LoseKeys => ("sync.dialog.change_anyway", None),
            Screen::Outcome(Words::Neither) => {
                ("sync.dialog.turn_off_here", Some(AppIcon::CircleSlash))
            }
            Screen::Outcome(_) => ("sync.action.close", Some(AppIcon::Check)),
            Screen::Join { .. } => ("sync.dialog.get_code", Some(AppIcon::ArrowRight)),
            Screen::Code(_) => ("sync.action.continue", Some(AppIcon::ArrowRight)),
            Screen::Added { .. } => ("sync.dialog.done", Some(AppIcon::Check)),
            Screen::Ended {
                retry: Retry::NewCode,
                ..
            } => ("sync.dialog.new_code", Some(AppIcon::RefreshCcw)),
            Screen::Ended { .. } => ("sync.dialog.try_again", Some(AppIcon::RefreshCcw)),
            Screen::Revoke(form) => {
                let label = if form.keys_lost {
                    "sync.dialog.revoke_anyway"
                } else if self.reason.is_some() {
                    "sync.dialog.try_again"
                } else {
                    "sync.dialog.revoke"
                };
                (label, Some(AppIcon::Trash2))
            }
            Screen::TurnOff { anyway, .. } => {
                let label = if *anyway {
                    "sync.dialog.turn_off_anyway"
                } else {
                    "sync.dialog.turn_off"
                };
                (label, Some(AppIcon::CircleSlash))
            }
            Screen::Review(_) if self.reason.is_some() => {
                ("sync.dialog.try_again", Some(AppIcon::RefreshCcw))
            }
            Screen::Review(_) => ("sync.dialog.backup_and_sync", Some(AppIcon::Check)),
            Screen::KindOff { delete } => match &self.reason {
                Some(reason) if *reason != Reason::SpaceFull => {
                    let icon = if *delete {
                        AppIcon::Trash2
                    } else {
                        AppIcon::CircleSlash
                    };
                    ("sync.dialog.try_again", Some(icon))
                }
                _ if *delete => ("sync.dialog.stop_delete", Some(AppIcon::Trash2)),
                _ => ("sync.dialog.stop", Some(AppIcon::CircleSlash)),
            },
            // Those have no main button.
            Screen::JoinCode { .. } | Screen::Compare { .. } => ("sync.dialog.match", None),
        };
        let busy = match &self.screen {
            Screen::Create(form) if !form.fixed => "sync.dialog.checking",
            Screen::Change(_) | Screen::Words { .. } => "sync.dialog.checking",
            Screen::Join { .. } => "sync.dialog.sending",
            // Until it is decided, the worker is only asking.
            Screen::Revoke(form) if form.decided => "sync.dialog.revoking",
            Screen::Revoke(_) => "sync.dialog.revoke",
            Screen::TurnOff { .. } => "sync.dialog.turning_off",
            Screen::Review(_) => "sync.status_bar.syncing",
            Screen::KindOff { delete: true } => "sync.dialog.deleting",
            Screen::KindOff { .. } => "sync.dialog.stop",
            Screen::Code(_) => "sync.dialog.checking",
            _ => match self.kind {
                DialogKind::Join | DialogKind::Approve => "sync.dialog.adding",
                DialogKind::Revoke(_) => "sync.dialog.revoking",
                DialogKind::TurnOff | DialogKind::KindOff(_) => "sync.dialog.turning_off",
                DialogKind::FirstSync(_) => "sync.status_bar.syncing",
                DialogKind::Create => "sync.dialog.creating",
                DialogKind::Recover => "sync.dialog.recovering",
                DialogKind::Change => "sync.dialog.changing",
            },
        };

        let removes = matches!(
            self.screen,
            Screen::Revoke(_) | Screen::TurnOff { .. } | Screen::KindOff { .. }
        );
        if self.offers_retry() && !removes {
            let icon = if matches!(self.screen, Screen::Recover(_)) {
                AppIcon::Check
            } else {
                AppIcon::RefreshCcw
            };
            return ("sync.dialog.try_again", Some(icon), busy);
        }

        (label, icon, busy)
    }

    fn cancel_label(&self) -> Option<&'static str> {
        let under_way = self.is_busy()
            && match &self.screen {
                Screen::Revoke(form) => form.decided,
                Screen::Ask(_)
                | Screen::Recover(_)
                | Screen::Unconfirmed
                | Screen::Waiting
                | Screen::TurnOff { .. }
                | Screen::KindOff { .. }
                | Screen::Review(_) => true,
                _ => false,
            };

        match &self.screen {
            Screen::Added { .. } => None,
            Screen::Ended { .. } if self.kind == DialogKind::Approve => Some("sync.action.close"),
            Screen::Outcome(Words::Neither) => Some("sync.action.close"),
            Screen::Outcome(_) => None,
            _ if under_way => Some("sync.action.close"),
            Screen::Unconfirmed | Screen::Review(_) => Some("sync.dialog.not_now"),
            _ => Some("modals.confirm.cancel"),
        }
    }

    fn footer(&self, cx: &mut Context<Self>) -> Div {
        if matches!(self.screen, Screen::Compare { .. }) {
            return self.question_footer(cx);
        }
        let (label, icon, busy) = self.main_action();
        let cancel = self.cancel_label().map(|key| {
            Button::new("sync-cancel", dbflux_i18n::t!(key))
                .focus_handle(&self.cancel_focus)
                .when_some(
                    shortcut_label(ContextId::Modal, Command::Cancel),
                    Button::kbd,
                )
                .on_click(cx.listener(|this, _, window, cx| this.dismiss(window, cx)))
        });
        let start_over = (self.kind == DialogKind::Recover
            && self.reason == Some(Reason::OtherWords))
        .then(|| {
            Button::new("sync-start-over", dbflux_i18n::t!("sync.dialog.start_over"))
                .on_click(cx.listener(|this, _, window, cx| this.start_over(window, cx)))
        });
        let id = match self.screen {
            Screen::Outcome(Words::Neither) => "sync-turn-off-here",
            _ => "sync-primary",
        };
        let main = Button::new(
            id,
            dbflux_i18n::t!(if self.is_busy() { busy } else { label }),
        )
        .map(|button| match self.screen {
            Screen::LoseKeys
            | Screen::Outcome(Words::Neither)
            | Screen::Revoke(_)
            | Screen::TurnOff { .. }
            | Screen::KindOff { .. } => button.danger(),
            _ => button.primary(),
        })
        .disabled(!self.can_act(cx))
        .when_some(
            if self.is_busy() {
                Some(AppIcon::Loader)
            } else {
                icon
            },
            Button::icon,
        )
        .on_click(cx.listener(|this, event: &ClickEvent, window, cx| {
            // The second click of a double click is no answer to what the
            // first one brought up.
            if event.click_count() <= 1 {
                this.act(window, cx);
            }
        }));

        div()
            .flex()
            .items_center()
            .gap(ModalMetrics::FOOTER_GAP)
            .children(start_over)
            .children(cancel)
            .children(
                (!matches!(
                    self.screen,
                    Screen::JoinCode { .. }
                        | Screen::Ended {
                            retry: Retry::None,
                            ..
                        }
                ))
                .then_some(main),
            )
    }

    fn body(&self, window: &Window, cx: &mut Context<Self>) -> Div {
        let problem = self.problem();
        // The server that was not reached keeps its field marked.
        let unreached = self.reason == Some(Reason::Offline);
        let (server, name) = match &problem {
            Some(Problem::Server(text)) => (Some(text.clone()), None),
            Some(Problem::Name(text)) => (None, Some(text.clone())),
            _ => (None, None),
        };
        let (invite, words) = match &problem {
            Some(Problem::Invite(text)) => (Some(text.clone()), None),
            Some(Problem::Words(text)) => (None, Some(text.clone())),
            _ => (None, None),
        };
        let body = div().flex().flex_col().gap(Spacing::MD);
        let body = match &self.screen {
            Screen::Join {
                server: input,
                name: device,
            } => body.children(self.join_fields(input, device, [server, name], cx)),
            Screen::Code(code) => body.child(self.code_field(code, invite, cx)),
            Screen::JoinCode {
                code,
                check,
                deadline,
                copied,
                ..
            } => body.children(self.join_code(code, check, *deadline, *copied, cx)),
            Screen::Compare { check, device } => {
                body.children(self.question(check, device.as_ref(), cx))
            }
            Screen::Added { check } => body.children(self.added(check, cx)),
            Screen::Revoke(form) => body.children(self.revoke_body(form, cx)),
            Screen::TurnOff { delete, .. } => body.children(self.turn_off_body(*delete, cx)),
            Screen::KindOff { delete } => body.children(self.kind_off_body(*delete, window, cx)),
            Screen::Review(form) => body.children(self.review_body(form, cx)),
            Screen::Ended { message, .. } => body.child(Self::danger(message.clone())),
            Screen::Create(form) => {
                body.children(self.create_fields(form, [server, invite, name], unreached, cx))
            }
            Screen::Recover(form) => {
                body.children(self.recover_fields(form, [server, words, name], window, cx))
            }
            Screen::Change(form) => body.children(self.change_fields(form, words, window, cx)),
            Screen::Words { words, copied } => body
                .child(self.copy_button(*copied, cx))
                .child(Self::word_grid(words.expose(), cx))
                .child(Self::warning(
                    "sync-words-warning",
                    "sync.dialog.shown_once",
                )),
            Screen::Ask(form) => body.children(Self::ask_fields(form, self.is_busy(), cx)),
            // What goes on has not said a step yet.
            Screen::Waiting if self.reason.is_none() => body.child(
                BannerBlock::new(BannerVariant::Info, dbflux_i18n::t!("sync.state.syncing"))
                    .title_look(TitleLook::Strong)
                    .id("sync-dialog-working")
                    .default_icon(AppIcon::Loader)
                    .with_accent(ChromeColors::tint(cx.theme())),
            ),
            Screen::Waiting => body,
            Screen::Unconfirmed => {
                body.child(Self::warning("sync-dialog-banner", "sync.dialog.keep_both"))
            }
            Screen::LoseKeys => {
                body.child(Self::danger(dbflux_i18n::t!("sync.dialog.keys_missing")))
            }
            Screen::Outcome(outcome) => {
                let key = match outcome {
                    Words::Neither => "sync.dialog.changed_elsewhere",
                    Words::Earlier => "sync.dialog.earlier_words",
                    Words::Old | Words::New => "sync.dialog.not_made",
                };
                body.child(Self::danger(dbflux_i18n::t!(key)))
            }
        };
        let banner = match problem {
            Some(Problem::Banner(text)) => Some(Self::danger(text)),
            _ => None,
        };

        body.children(banner)
    }

    pub(super) fn danger(text: String) -> AnyElement {
        BannerBlock::new(BannerVariant::Danger, text)
            .title_look(TitleLook::Accent)
            .id("sync-dialog-banner")
            .into_any_element()
    }

    pub(super) fn warning(id: &'static str, key: &str) -> AnyElement {
        BannerBlock::new(BannerVariant::Warning, dbflux_i18n::t!(key))
            .title_look(TitleLook::Accent)
            .id(id)
            .default_icon(AppIcon::ShieldAlert)
            .into_any_element()
    }

    /// A field whose value is read character by character.
    pub(super) fn mono(input: Input, cx: &App) -> Div {
        div()
            .font_family(dbflux_components::fonts::editor_family(cx))
            .child(input)
    }

    pub(super) fn label(key: &str, adornment: Option<AnyElement>, cx: &App) -> Div {
        div()
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .text_size(ModalMetrics::FIELD_LABEL_FONT)
            .text_color(cx.theme().muted_foreground)
            .child(dbflux_i18n::t!(key))
            .children(adornment)
    }

    pub(super) fn field(label: Div, control: impl IntoElement) -> AnyElement {
        div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::FIELD_GAP)
            .child(label)
            .child(control)
            .into_any_element()
    }

    fn create_fields(
        &self,
        form: &CreateForm,
        [server_error, invite_error, name_error]: [Option<String>; 3],
        unreached: bool,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        let server = form.server.as_ref().map(|server| {
            let input = Input::new(server)
                .id("sync-server")
                .error(server_error)
                .refused(unreached && !form.fixed)
                .ringed_errors()
                .caption_icon(AppIcon::CircleAlert)
                .aria_label(dbflux_i18n::t!("sync.dialog.server"))
                .disabled(form.fixed || self.is_busy())
                .prefix(Icon::new(AppIcon::Server).size(ui(14.0)));
            Self::field(Self::label("sync.dialog.server", None, cx), input)
        });
        let email = Input::new(&form.email)
            .id("sync-email")
            .aria_label(dbflux_i18n::t!("sync.dialog.email"))
            .disabled(self.is_busy());
        let invite_help = help(
            "sync-invite-help",
            self.invite_help.clone(),
            dbflux_i18n::t!("sync.dialog.invite_help_label"),
            dbflux_i18n::t!("sync.dialog.invite_help"),
        );
        let invite = Input::new(&form.invite)
            .id("sync-invite")
            .aria_label(dbflux_i18n::t!("sync.dialog.invite"))
            .secret(true)
            .disabled(self.is_busy())
            .error(invite_error)
            .ringed_errors()
            .caption_icon(AppIcon::CircleAlert);
        let name = form.name.as_ref().map(|name| {
            let input = Input::new(name)
                .id("sync-name")
                .error(name_error)
                .ringed_errors()
                .caption_icon(AppIcon::CircleAlert)
                .aria_label(dbflux_i18n::t!("sync.dialog.device_name"))
                .disabled(form.fixed || self.is_busy());
            Self::field(Self::label("sync.dialog.device_name", None, cx), input)
        });

        server
            .into_iter()
            .chain([
                Self::field(Self::label("sync.dialog.email", None, cx), email),
                Self::field(
                    Self::label(
                        "sync.dialog.invite",
                        Some(invite_help.into_any_element()),
                        cx,
                    ),
                    Self::mono(invite, cx),
                ),
            ])
            .chain(name)
            .collect()
    }

    fn recover_fields(
        &self,
        form: &RecoverForm,
        [server_error, words_error, name_error]: [Option<String>; 3],
        window: &Window,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        let fixed = self.alive || self.is_busy();
        let mut fields = Vec::new();

        if let Some([server, email, name]) = &form.account {
            for (input, id, key, icon, error) in [
                (
                    server,
                    "sync-server",
                    "sync.dialog.server",
                    true,
                    server_error,
                ),
                (email, "sync-email", "sync.dialog.email", false, None),
                (
                    name,
                    "sync-name",
                    "sync.dialog.device_name",
                    false,
                    name_error,
                ),
            ] {
                let input = Input::new(input)
                    .id(id)
                    .error(error)
                    .ringed_errors()
                    .caption_icon(AppIcon::CircleAlert)
                    .aria_label(dbflux_i18n::t!(key))
                    .disabled(fixed)
                    .when(icon, |input| {
                        input.prefix(Icon::new(AppIcon::Server).size(ui(14.0)))
                    });
                fields.push(Self::field(Self::label(key, None, cx), input));
            }
        }
        fields.push(Self::field(
            Self::label("sync.recovery.words", None, cx),
            Self::words_field(&form.words, words_error, self.is_busy(), window, cx),
        ));

        fields
    }

    fn change_fields(
        &self,
        form: &ChangeForm,
        words_error: Option<String>,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        let seen = Checkbox::new("sync-seen")
            .checked(form.seen)
            .disabled(self.is_busy())
            .label(dbflux_i18n::t!("sync.dialog.seen"))
            .on_click(cx.listener(|this, seen: &bool, _, cx| {
                if let Screen::Change(form) = &mut this.screen {
                    form.seen = *seen;
                    cx.notify();
                }
            }));
        let seen_help = help(
            "sync-seen-help",
            self.seen_help.clone(),
            dbflux_i18n::t!("sync.dialog.seen_help_label"),
            dbflux_i18n::t!("sync.dialog.seen_help"),
        );

        vec![
            Self::field(
                Self::label("sync.recovery.words", None, cx),
                Self::words_field(&form.words, words_error, self.is_busy(), window, cx),
            ),
            div()
                .flex()
                .items_center()
                .gap(Spacing::SM)
                .child(seen)
                .child(seen_help)
                .into_any_element(),
        ]
    }

    /// The multi-line field in the frame of the other fields. Tab leaves it.
    fn words_field(
        words: &Entity<TextareaState>,
        error: Option<String>,
        busy: bool,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> Div {
        let focused = words.read(cx).focus_handle(cx).contains_focused(window, cx);
        let theme = cx.theme();
        let border = if error.is_some() {
            theme.danger
        } else {
            theme.border
        };
        let tint = ChromeColors::tint(theme);
        let background = theme.background;
        let danger = theme.danger;

        let mut frame = Chamfer::new(ChamferCut::CONTROL)
            .fill(background)
            .border(border);
        if error.is_some() {
            frame = frame.ring(ChamferRing::outline(danger));
        } else if focused {
            frame = frame.ring(ChamferRing::focus(tint));
        }
        let area = div()
            .debug_selector(|| "sync-words-input".to_owned())
            .id("sync-words-input")
            .relative()
            .w_full()
            .font_family(dbflux_components::fonts::editor_family(cx))
            .capture_action(|_: &InputIndentInline, window, cx| {
                cx.stop_propagation();
                window.focus_next(cx);
            })
            .capture_action(|_: &InputOutdentInline, window, cx| {
                cx.stop_propagation();
                window.focus_prev(cx);
            })
            .child(frame)
            .child(
                Textarea::new(words)
                    .appearance(false)
                    .redacted(true)
                    .disabled(busy)
                    .aria_label(dbflux_i18n::t!("sync.recovery.words"))
                    .h(ui(88.0)),
            );
        let caption = error.map(|error| {
            div()
                .debug_selector(|| "sync-words-error".to_owned())
                .id("sync-words-error")
                .flex()
                .items_center()
                .gap(Spacing::XS)
                .child(Icon::new(AppIcon::CircleAlert).size(ui(13.0)).color(danger))
                .child(Text::body(error).danger())
        });

        div()
            .flex()
            .flex_col()
            .gap(Spacing::XXS)
            .child(area)
            .children(caption)
    }

    fn ask_fields(form: &AskForm, busy: bool, cx: &App) -> Vec<AnyElement> {
        form.positions
            .iter()
            .zip(&form.inputs)
            .zip(WORD_IDS)
            .map(|((position, input), id)| {
                let label = dbflux_i18n::t!("sync.dialog.word", n = position);
                let error = form
                    .wrong
                    .contains(position)
                    .then(|| dbflux_i18n::t!("sync.dialog.wrong_word", n = position));
                let input = Input::new(input)
                    .id(id)
                    .aria_label(label.clone())
                    .secret(true)
                    .disabled(busy)
                    .error(error)
                    .ringed_errors()
                    .caption_icon(AppIcon::CircleAlert);

                div()
                    .flex()
                    .flex_col()
                    .gap(ModalMetrics::FIELD_GAP)
                    .child(
                        div()
                            .text_size(ModalMetrics::FIELD_LABEL_FONT)
                            .text_color(cx.theme().muted_foreground)
                            .child(label),
                    )
                    .child(Self::mono(input, cx))
                    .into_any_element()
            })
            .collect()
    }

    fn copy_button(&self, copied: bool, cx: &mut Context<Self>) -> Div {
        let icon = if copied {
            AppIcon::Check
        } else {
            AppIcon::Copy
        };

        div().flex().justify_end().child(
            Button::new("sync-copy-words", dbflux_i18n::t!("sync.dialog.copy_all"))
                .secondary()
                .icon(icon)
                .icon_only()
                .on_click(cx.listener(|this, _, _, cx| this.copy(cx))),
        )
    }

    /// The words, column by column. Nothing that reads the window gets them.
    fn word_grid(words: &str, cx: &App) -> AnyElement {
        let theme = cx.theme();
        let words: Vec<&str> = words.split_whitespace().collect();
        let columns = words.chunks(ROWS).enumerate().map(|(column, words)| {
            let cells = words.iter().enumerate().map(|(row, word)| {
                div()
                    .relative()
                    .flex()
                    .items_center()
                    .gap(Spacing::SM)
                    .px(Spacing::SM)
                    .py(Spacing::XXS)
                    .child(
                        Chamfer::new(ChamferCut::CONTROL)
                            .fill(theme.background)
                            .border(theme.border),
                    )
                    .child(div().w(ui(18.0)).child(
                        Text::code((column * ROWS + row + 1).to_string()).muted_foreground(),
                    ))
                    .child(Text::code((*word).to_owned()))
            });

            div()
                .flex_1()
                .min_w_0()
                .flex()
                .flex_col()
                .gap(Spacing::XS)
                .children(cells)
        });

        div()
            .debug_selector(|| "sync-word-grid".to_owned())
            .id("sync-word-grid")
            .frame_redacted(true)
            .flex()
            .gap(Spacing::XS)
            .children(columns)
            .into_any_element()
    }

    fn title_extra(&self) -> Option<AnyElement> {
        matches!(self.screen, Screen::Words { .. }).then(|| {
            help(
                "sync-words-help",
                self.title_help.clone(),
                dbflux_i18n::t!("sync.dialog.words_help_label"),
                dbflux_i18n::t!("sync.dialog.words_help"),
            )
            .into_any_element()
        })
    }
}

impl Render for FlowDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if self.is_silent() {
            return div().into_any_element();
        }
        if std::mem::take(&mut self.focus_next) {
            let target = match self.screen {
                // What gives keys up is never where the keyboard starts.
                Screen::LoseKeys
                | Screen::Compare { .. }
                | Screen::Revoke(_)
                | Screen::TurnOff { .. }
                | Screen::KindOff { .. } => Some(self.cancel_focus.clone()),
                _ => self.screen.first_field(cx),
            };
            self.focus.focus(target.as_ref(), window, cx);
        }

        let (title, icon) = self.title();
        let danger = matches!(
            self.screen,
            Screen::Unconfirmed
                | Screen::Outcome(Words::Neither)
                | Screen::Ended { .. }
                | Screen::Revoke(_)
                | Screen::TurnOff { .. }
                | Screen::KindOff { .. }
        );
        // Enter runs the main action, but never one that gives something up.
        let confirms = !matches!(
            self.screen,
            Screen::LoseKeys
                | Screen::Outcome(Words::Neither)
                | Screen::JoinCode { .. }
                | Screen::Compare { .. }
                | Screen::Revoke(_)
                | Screen::TurnOff { .. }
                | Screen::KindOff { .. }
        );
        let close = cx.entity().downgrade();
        let confirm = cx.entity().downgrade();
        let can_act = self.can_act(cx);

        let mut modal = Modal::new(title)
            .id("sync-dialog")
            .icon(icon)
            .variant(if danger {
                ModalVariant::Danger
            } else {
                ModalVariant::Default
            })
            .width(ui(if matches!(self.screen, Screen::Review(_)) {
                800.0
            } else {
                600.0
            }))
            .block_scroll()
            .fit_body()
            .focus_handle(self.focus.handle())
            .body(self.body(window, cx))
            .footer(self.footer(cx))
            .on_close(move |window, cx| {
                if let Err(error) = close.update(cx, |this, cx| this.dismiss(window, cx)) {
                    log::debug!("sync: the dialog was gone: {error}");
                }
            });
        if let Some(extra) = self.title_extra() {
            modal = modal.header_extra(extra);
        }
        if !self.screen.is_first_form() {
            modal = modal.keep_on_backdrop_click();
        }
        if confirms {
            modal = modal
                .confirm_enabled(can_act)
                .on_confirm(move |window, cx| {
                    if let Err(error) = confirm.update(cx, |this, cx| this.act(window, cx)) {
                        log::debug!("sync: the dialog was gone: {error}");
                    }
                });
        }

        modal.into_any_element()
    }
}
