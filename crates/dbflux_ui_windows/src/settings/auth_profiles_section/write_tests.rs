// Explicit imports: a parent glob would collide with the sibling tests
// module and make `#[test]` resolve to `gpui::test`, whose expansion
// recurses without bound.
use super::AuthProfilesSection;
use crate::settings::SettingsSection as _;
use dbflux_core::auth::{
    AuthFormDef, AuthProfile, AuthSession, AuthSessionState, DynAuthProvider, ResolvedCredentials,
    UrlCallback,
};
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{
    DbError, FormFieldDef, FormFieldKind, FormSection, FormTab, SecretStore, auth_field_secret_ref,
};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use dbflux_ui_base::{AppStateEntity, UserErrorReported};
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

const PROVIDER_ID: &str = "test-secret-provider";

/// A provider whose form has one plain field and one secret field.
struct SecretFieldProvider {
    form: AuthFormDef,
}

impl SecretFieldProvider {
    fn new() -> Self {
        let field = |id: &str, kind: FormFieldKind| FormFieldDef {
            id: id.to_string(),
            label: id.to_string(),
            kind,
            placeholder: String::new(),
            required: false,
            default_value: String::new(),
            enabled_when_checked: None,
            enabled_when_unchecked: None,
            enabled_when_field_equals: None,
            disabled_when_field_set: None,
            help: None,
        };

        Self {
            form: AuthFormDef {
                tabs: vec![FormTab {
                    id: "main".to_string(),
                    label: "Main".to_string(),
                    sections: vec![FormSection {
                        title: "Main".to_string(),
                        icon: None,
                        fields: vec![
                            field("region", FormFieldKind::Text),
                            field("token", FormFieldKind::Password),
                        ],
                    }],
                }],
            },
        }
    }
}

impl DynAuthProvider for SecretFieldProvider {
    fn provider_id(&self) -> &str {
        PROVIDER_ID
    }

    fn display_name(&self) -> &str {
        "Test provider"
    }

    fn form_def(&self) -> &AuthFormDef {
        &self.form
    }

    fn validate_session<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _profile: &'life1 AuthProfile,
    ) -> Pin<Box<dyn Future<Output = Result<AuthSessionState, DbError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async { Ok(AuthSessionState::LoginRequired) })
    }

    fn login<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _profile: &'life1 AuthProfile,
        _url_callback: UrlCallback,
    ) -> Pin<Box<dyn Future<Output = Result<AuthSession, DbError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async { Err(DbError::IoError(std::io::Error::other("no login"))) })
    }

    fn resolve_credentials<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _profile: &'life1 AuthProfile,
    ) -> Pin<Box<dyn Future<Output = Result<ResolvedCredentials, DbError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async { Ok(ResolvedCredentials::default()) })
    }
}

#[derive(Default)]
struct KeyringState {
    values: Mutex<HashMap<String, String>>,
    refuse_writes: AtomicBool,
}

impl KeyringState {
    /// The stored values; a poisoned lock still holds usable values.
    fn guard(&self) -> std::sync::MutexGuard<'_, HashMap<String, String>> {
        self.values
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

struct FakeKeyring(Arc<KeyringState>);

impl SecretStore for FakeKeyring {
    fn is_available(&self) -> bool {
        true
    }

    fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        Ok(self
            .0
            .guard()
            .get(secret_ref)
            .map(|value| SecretString::from(value.clone())))
    }

    fn set(&self, secret_ref: &str, value: &SecretString) -> Result<(), DbError> {
        if self.0.refuse_writes.load(Ordering::SeqCst) {
            return Err(DbError::IoError(std::io::Error::other("keyring locked")));
        }
        self.0
            .guard()
            .insert(secret_ref.to_string(), value.expose_secret().to_string());
        Ok(())
    }

    fn delete(&self, secret_ref: &str) -> Result<(), DbError> {
        self.0.guard().remove(secret_ref);
        Ok(())
    }
}

struct SectionView {
    section: Entity<AuthProfilesSection>,
}

impl gpui::Render for SectionView {
    fn render(
        &mut self,
        _window: &mut gpui::Window,
        _cx: &mut gpui::Context<Self>,
    ) -> impl gpui::IntoElement {
        gpui::div().child(self.section.clone())
    }
}

use gpui::ParentElement as _;

struct Harness {
    app_state: Entity<AppStateEntity>,
    section: Entity<AuthProfilesSection>,
    keyring: Arc<KeyringState>,
    reported: Rc<RefCell<Vec<Uuid>>>,
}

fn open(cx: &mut TestAppContext) -> (Harness, &mut VisualTestContext) {
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });

    let app_state: Entity<AppStateEntity> = cx.update(|cx| {
        cx.new(|_| {
            let runtime = StorageRuntime::in_memory().expect("in-memory storage");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });
    let keyring = Arc::new(KeyringState::default());
    let reported: Rc<RefCell<Vec<Uuid>>> = Rc::default();
    cx.update(|cx| {
        cx.set_global(dbflux_ui_base::AppStateGlobal {
            entity: app_state.clone(),
        });
        app_state.update(cx, |state, _| {
            *state.secret_store().write().expect("secret store lock") =
                Box::new(FakeKeyring(keyring.clone()));
            state.register_auth_provider(Arc::new(SecretFieldProvider::new()));
        });
        dbflux_ui_base::access_writer::persist_access_writes_in_background(&app_state, cx);

        let reported = reported.clone();
        cx.subscribe(&app_state, move |_, event: &UserErrorReported, _| {
            reported.borrow_mut().push(event.correlation_id);
        })
        .detach();
    });

    let slot = Rc::new(RefCell::new(None));
    let app_for_view = app_state.clone();
    let slot_for_view = slot.clone();
    let (_view, window) = cx.add_window_view(move |window, cx| {
        let section = cx.new(|cx| AuthProfilesSection::new(app_for_view.clone(), window, cx));
        slot_for_view.borrow_mut().replace(section.clone());
        SectionView { section }
    });
    window.run_until_parked();

    let section = slot.borrow().clone().expect("section built");
    (
        Harness {
            app_state,
            section,
            keyring,
            reported,
        },
        window,
    )
}

impl Harness {
    /// Fills the form as a user would and presses Save.
    fn save(&self, name: &str, token: &str, window: &mut VisualTestContext) {
        window.update(|window, cx| {
            self.section.update(cx, |section, cx| {
                section.selected_provider_id = Some(PROVIDER_ID.to_string());
                section.rebuild_form_inputs(window, cx);
                section
                    .input_name
                    .update(cx, |input, cx| input.set_value(name, window, cx));
                if let Some(input) = section.form_inputs.get("token") {
                    input.update(cx, |input, cx| input.set_value(token, window, cx));
                }
                section.save_profile(window, cx);
            });
        });
    }

    fn reported_texts(&self, window: &mut VisualTestContext) -> Vec<String> {
        window.update(|_, cx| {
            let state = self.app_state.read(cx);
            self.reported
                .borrow()
                .iter()
                .filter_map(|id| state.notifications.error(*id))
                .map(|notification| notification.summary.clone())
                .collect()
        })
    }

    fn stored_profiles(&self, window: &mut VisualTestContext) -> Vec<AuthProfile> {
        let path = window.update(|_, cx| {
            self.app_state
                .read(cx)
                .storage_runtime()
                .dbflux_db_path()
                .to_path_buf()
        });
        let reader = StorageRuntime::for_path(path).expect("reopen database");

        dbflux_app::config_loader::load_config(&reader)
            .expect("load configuration")
            .auth_profiles
    }

    fn listed_profiles(&self, window: &mut VisualTestContext) -> Vec<AuthProfile> {
        window.update(|_, cx| self.app_state.read(cx).list_auth_profiles())
    }

    fn keyring_holds(&self, id: Uuid, value: &str) -> bool {
        self.keyring
            .values
            .lock()
            .expect("keyring values")
            .get(&auth_field_secret_ref(&id, "token"))
            .is_some_and(|stored| stored == value)
    }
}

fn secret_failed_text() -> String {
    dbflux_i18n::t!("settings.auth_profiles.error.secret_store_failed").to_string()
}

/// The list, the selection and the form are settled when the save returns;
/// the row and the secret arrive when the executor runs, and no secret
/// warning is shown when the keyring took it.
#[gpui::test]
fn saving_a_profile_settles_the_section_before_the_write_lands(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    harness.save("corp", "fake-secret", window);

    let listed = harness.listed_profiles(window);
    assert_eq!(listed.len(), 1, "the list holds the profile at once");
    let id = listed[0].id;
    assert_eq!(
        window.update(|_, cx| harness.section.read(cx).selected_profile_id),
        Some(id),
        "the saved profile is selected"
    );
    assert!(harness.stored_profiles(window).is_empty(), "no row yet");
    assert!(!harness.keyring_holds(id, "fake-secret"), "no secret yet");
    assert!(
        !window.update(|_, cx| harness.section.read(cx).is_dirty(cx)),
        "switching away right after the save does not prompt"
    );

    window.run_until_parked();

    assert_eq!(harness.stored_profiles(window).len(), 1);
    assert!(harness.keyring_holds(id, "fake-secret"));
    assert!(harness.reported_texts(window).is_empty());
    assert!(!window.update(|_, cx| harness.section.read(cx).is_dirty(cx)));
    assert_eq!(
        harness.listed_profiles(window).len(),
        1,
        "a section rebuilt now reads the same list"
    );
}

/// The secret warning arrives when the write completes, with the text the
/// section used before, and only when the keyring refused the secret.
#[gpui::test]
fn the_secret_warning_arrives_when_the_keyring_refuses_the_write(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    harness.keyring.refuse_writes.store(true, Ordering::SeqCst);

    harness.save("corp", "fake-secret", window);

    assert!(
        harness.reported_texts(window).is_empty(),
        "nothing is reported before the write completes"
    );

    window.run_until_parked();

    assert_eq!(harness.reported_texts(window), vec![secret_failed_text()]);
    assert_eq!(
        harness.stored_profiles(window).len(),
        1,
        "the row is stored; only the secret was lost"
    );
}

/// A failed row write is reported once, as a failed save, and the section does
/// not add the secret warning on top of it.
#[gpui::test]
fn a_failed_row_write_is_reported_once_without_the_secret_warning(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let path = window.update(|_, cx| {
        harness
            .app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf()
    });
    dbflux_storage::test_support::execute_batch_at(
        &path,
        "CREATE TRIGGER refuse_auth BEFORE INSERT ON cfg_auth_profiles \
         BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    )
    .expect("install trigger");

    harness.save("corp", "fake-secret", window);
    window.run_until_parked();

    let texts = harness.reported_texts(window);
    assert_eq!(texts.len(), 1, "reported once");
    assert!(texts[0].starts_with("Failed to save the auth profile"));
    assert_ne!(texts[0], secret_failed_text());
    assert!(harness.stored_profiles(window).is_empty());
    assert_eq!(
        harness.listed_profiles(window).len(),
        1,
        "the list keeps it"
    );
}
