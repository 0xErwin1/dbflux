#![windows_subsystem = "windows"]
#![recursion_limit = "256"]

#[cfg(unix)]
mod shell_path;

use dbflux_audit::AuditService;
use dbflux_cli::{Cli, Dispatch, Parser};
use dbflux_core::ShutdownPhase;
use dbflux_core::observability::actions::{SYSTEM_SHUTDOWN, SYSTEM_STARTUP, SYSTEM_STARTUP_FAILED};
use dbflux_core::observability::tracing_bridge::{
    BridgeConfig, BridgeHandle, FmtWriter, ShutdownError,
};
use dbflux_core::observability::{EventCategory, EventOutcome, EventRecord, EventSeverity};
use dbflux_driver_ipc::shutdown_managed_hosts;
use dbflux_ipc::{
    init_process_auth_tokens, send_focus_request, shutdown_managed_auth_provider_hosts,
    shutdown_managed_secret_provider_hosts, socket_name,
};
use dbflux_ui::AppStateEntity;
use dbflux_ui::assets::Assets;
use dbflux_ui::ipc_server::IpcServer;
use dbflux_ui::keymap::Command;
use dbflux_ui::platform;
use dbflux_ui::ui::views::workspace::{
    DocumentFlushOutcome, QuitConfirmed, Workspace, await_document_flush,
};
use dbflux_ui_base::keymap::RunCommand;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error_async};
use dbflux_ui_base::window_state::{self, WindowGeometry};
use gpui::*;
use gpui_component::Root;
use interprocess::local_socket::{
    Listener as IpcListener, ListenerNonblockingMode, ListenerOptions,
};
use log::info;
use std::io::Write;
use std::path::PathBuf;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Global holder for the audit service, used by the panic hook.
static AUDIT_SERVICE_FOR_PANIC: Mutex<Option<AuditService>> = Mutex::new(None);

/// Global holder for the tracing bridge handle.
///
/// Kept here so the shutdown sequence can call `BridgeHandle::shutdown()` even
/// though `BridgeHandle` is created in `run_gui` before the GPUI closure runs.
static BRIDGE_HANDLE: Mutex<Option<BridgeHandle>> = Mutex::new(None);

/// Weak handle to the workspace, captured where the main window is created so
/// the shutdown sequence can flush pending document edits. Weak so shutdown can
/// never keep the view alive.
static WORKSPACE_FOR_SHUTDOWN: Mutex<Option<WeakEntity<Workspace>>> = Mutex::new(None);

/// Handle to the main window, captured where it is created so the shutdown
/// sequence can save its geometry.
static MAIN_WINDOW_FOR_SHUTDOWN: Mutex<Option<WindowHandle<Root>>> = Mutex::new(None);

/// Geometry the main window last reported, recorded from a window callback.
///
/// A window callback runs with the window taken out of `App`, so its handle
/// cannot be used to read the bounds again from inside one. Recording them
/// where the window is in hand is what lets the shutdown write them later.
static MAIN_WINDOW_GEOMETRY: Mutex<Option<WindowGeometry>> = Mutex::new(None);

/// Previous panic hook, chained after our hook.
#[allow(clippy::type_complexity)]
static PREV_PANIC_HOOK: Mutex<Option<Box<dyn Fn(&std::panic::PanicHookInfo) + Send + Sync>>> =
    Mutex::new(None);

const TASK_CANCEL_TIMEOUT: Duration = Duration::from_millis(2000);
const CONNECTION_CLOSE_TIMEOUT: Duration = Duration::from_millis(3000);
/// Bounds the document-flush phase. It runs before anything cancels tasks, and a
/// write that never lands can only delay shutdown by this much.
const DOCUMENT_FLUSH_TIMEOUT: Duration = Duration::from_millis(2000);
const TOTAL_SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(10000);
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Cadence for observing `SHUTDOWN_SIGNAL_RECEIVED`. Deliberately coarser than
/// `POLL_INTERVAL`: this timer lives for the whole process lifetime, so it is
/// traded against idle wakeups. The added latency is imperceptible to a user
/// pressing Ctrl+C.
#[cfg(unix)]
const SIGNAL_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Set by `handle_shutdown_signal` when SIGINT or SIGTERM arrives; polled on
/// the GPUI foreground thread so the same graceful-shutdown path used by
/// window close also runs for terminal signals.
#[cfg(unix)]
static SHUTDOWN_SIGNAL_RECEIVED: AtomicBool = AtomicBool::new(false);

/// Signal handler for SIGINT and SIGTERM.
///
/// This runs in an async-signal-unsafe context (arbitrary interrupted code,
/// possibly mid-allocation or mid-lock), so it must only perform
/// async-signal-safe operations. Setting an `AtomicBool` is safe; anything
/// else (logging, allocating, taking locks) is not. The actual shutdown work
/// happens later, on the GPUI foreground thread, once the flag is observed.
#[cfg(unix)]
extern "C" fn handle_shutdown_signal(_signum: std::ffi::c_int) {
    SHUTDOWN_SIGNAL_RECEIVED.store(true, Ordering::SeqCst);
}

/// Registers `handle_shutdown_signal` for SIGINT and SIGTERM via `sigaction`.
///
/// `SA_RESTART` is required: without it, installing these handlers would make
/// blocking syscalls elsewhere in the process (IPC accept/read, driver I/O)
/// fail with `EINTR` on every delivery.
#[cfg(unix)]
#[expect(
    unsafe_code,
    reason = "libc signal FFI uses an all-zero-valid C `sigaction` value, \
              initializes its mask through a valid pointer, and passes a valid \
              action plus the permitted null old-action pointer; only \
              `sigaction` failures are checked by the existing code"
)]
fn install_shutdown_signal_handlers() {
    let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
    action.sa_sigaction = handle_shutdown_signal as *const () as usize;
    action.sa_flags = libc::SA_RESTART;
    unsafe {
        libc::sigemptyset(&mut action.sa_mask);
    }

    for (signum, name) in [(libc::SIGINT, "SIGINT"), (libc::SIGTERM, "SIGTERM")] {
        let result = unsafe { libc::sigaction(signum, &action, std::ptr::null_mut()) };

        if result != 0 {
            log::warn!(
                "Failed to install {name} handler, graceful shutdown on {name} unavailable: {}",
                std::io::Error::last_os_error()
            );
        }
    }
}

#[cfg(not(unix))]
fn install_shutdown_signal_handlers() {}

/// Installs a chained best-effort panic hook that:
/// 1. Attempts to record the panic via AuditService::record_panic_report_best_effort
/// 2. Falls back to stderr logging if the service is unavailable or fails
/// 3. Always delegates to the previously installed panic hook
fn install_panic_hook() {
    let prev = std::panic::take_hook();
    *PREV_PANIC_HOOK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Box::new(prev));

    std::panic::set_hook(Box::new(|panic_info: &std::panic::PanicHookInfo| {
        let audit_guard = AUDIT_SERVICE_FOR_PANIC
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        if let Some(audit_service) = audit_guard.clone() {
            let panic_location = panic_info
                .location()
                .map(|loc| format!("{}:{}:{}", loc.file(), loc.line(), loc.column()))
                .unwrap_or_else(|| "unknown location".to_string());

            let panic_message = if let Some(s) = panic_info.payload().downcast_ref::<&str>() {
                s.to_string()
            } else if let Some(s) = panic_info.payload().downcast_ref::<String>() {
                s.clone()
            } else {
                "Unknown panic payload".to_string()
            };

            let current_thread = std::thread::current();

            let report = dbflux_audit::PanicReport {
                message: &panic_message,
                location: Some(&panic_location),
                thread: current_thread.name(),
            };

            match audit_service.record_panic_report_best_effort(&report) {
                Some(_) => {}
                None => {
                    #[expect(clippy::let_underscore_must_use, reason = "legacy discard; handle the Result with ?, log_err or report_error")]
                    let _ = std::io::stderr().write_all(
                        b"[dbflux_audit] panic hook: record_panic_report_best_effort returned None\n",
                    );
                }
            }
        } else {
            #[expect(
                clippy::let_underscore_must_use,
                reason = "legacy discard; handle the Result with ?, log_err or report_error"
            )]
            let _ = std::io::stderr()
                .write_all(b"[dbflux_audit] panic hook: audit service not available\n");
        }

        drop(audit_guard);

        let prev_guard = PREV_PANIC_HOOK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        if let Some(ref prev_hook) = *prev_guard {
            prev_hook(panic_info);
        }
    }));
}

/// Emits a system startup audit event via the provided audit service.
fn emit_system_startup(audit_service: &AuditService) {
    let now_ms = dbflux_core::chrono::Utc::now().timestamp_millis();
    let event = EventRecord::new(
        now_ms,
        EventSeverity::Info,
        EventCategory::System,
        EventOutcome::Success,
    )
    .with_typed_action(SYSTEM_STARTUP)
    .with_summary("DBFlux application started")
    .with_actor_id("system");

    if let Err(e) = audit_service.record(event) {
        log::warn!("Failed to record system_startup audit event: {}", e);
    }
}

/// Reports a storage error that stops startup on stderr, in a native error
/// dialog and in the audit log when it is still reachable, so the user
/// learns why the window never opened.
fn report_startup_failure(error: &dbflux_storage::error::StorageError) {
    let message = format!("DBFlux could not start: {error}");
    eprintln!("{message}\nCheck that the DBFlux data directory is accessible and not corrupted.");

    rfd::MessageDialog::new()
        .set_level(rfd::MessageLevel::Error)
        .set_title("DBFlux could not start")
        .set_description(&message)
        .set_buttons(rfd::MessageButtons::Ok)
        .show();

    // After the dialog: opening the audit store can block on a locked or
    // corrupted database, and the user must see the error first.
    record_startup_failure(&message);
}

/// Records the startup failure in the audit log. An audit store that cannot
/// be opened is reported on stderr and skipped, so it never replaces the
/// original error.
fn record_startup_failure(message: &str) {
    let audit_service = match dbflux_storage::paths::dbflux_db_path()
        .map_err(|error| error.to_string())
        .and_then(|path| AuditService::new_sqlite(path).map_err(|error| error.to_string()))
    {
        Ok(service) => service,
        Err(error) => {
            eprintln!("DBFlux: the startup failure was not written to the audit log: {error}");
            return;
        }
    };

    let event = EventRecord::new(
        dbflux_core::chrono::Utc::now().timestamp_millis(),
        EventSeverity::Error,
        EventCategory::System,
        EventOutcome::Failure,
    )
    .with_typed_action(SYSTEM_STARTUP_FAILED)
    .with_summary(message)
    .with_actor_id("system");

    if let Err(error) = audit_service.record(event) {
        eprintln!("DBFlux: the startup failure was not written to the audit log: {error}");
    }
}

/// Emits a system shutdown audit event via the provided audit service.
fn emit_system_shutdown(audit_service: &AuditService) {
    let now_ms = dbflux_core::chrono::Utc::now().timestamp_millis();
    let event = EventRecord::new(
        now_ms,
        EventSeverity::Info,
        EventCategory::System,
        EventOutcome::Success,
    )
    .with_typed_action(SYSTEM_SHUTDOWN)
    .with_summary("DBFlux application initiating shutdown")
    .with_actor_id("system");

    if let Err(e) = audit_service.record(event) {
        log::warn!("Failed to record system_shutdown audit event: {}", e);
    }
}

/// Installs a process-wide rustls crypto provider.
///
/// rustls 0.23 only auto-selects a provider when exactly one backend is
/// compiled in. Several are linked here (the AWS SDK enables `ring`, reqwest
/// and the TLS drivers enable `aws-lc-rs`), so any consumer that builds a
/// rustls client via the auto path — notably the `mysql` driver — would panic
/// with "Could not automatically determine the process-level CryptoProvider".
/// Installing one explicitly, before any handshake, resolves that for every
/// consumer that relies on the process default.
fn install_default_crypto_provider() {
    if rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .is_err()
    {
        log::debug!("rustls crypto provider was already installed");
    }
}

fn main() {
    // Before any thread exists: the Vulkan loader reads its driver variables while it
    // initialises, so the boot GPU's driver is selected by replacing this process with the same
    // `argv` and one extra variable (see `odd/tasks/gpui-cold-start.md`, S4).
    #[cfg(target_os = "linux")]
    gpui_linux::select_vulkan_driver();

    install_panic_hook();
    install_default_crypto_provider();

    match Cli::parse().run() {
        Dispatch::Exit(code) => std::process::exit(code),
        Dispatch::RunGui => run_gui(),
    }
}

/// Hands off to an instance that is already running: focuses it and exits, or
/// exits when it is running but does not answer. Runs before this process
/// publishes its own app-control token, because the probe authenticates with
/// the running instance's token and replacing it would lock clients out of
/// that instance.
fn exit_if_instance_running() {
    match send_focus_request() {
        Ok(()) => std::process::exit(0),
        Err(error) if error.kind() == std::io::ErrorKind::TimedOut => {
            eprintln!("A running DBFlux instance did not respond ({error}); not replacing it.");
            std::process::exit(1);
        }
        // The name is taken by something that is not provably this user's
        // DBFlux, so binding it would fail too, after the token was replaced.
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
            eprintln!("DBFlux cannot start: {error}");
            std::process::exit(1);
        }
        Err(_) => {}
    }
}

fn bind_ipc_socket() -> Result<IpcListener, ()> {
    let bind_name = socket_name().map_err(|e| {
        eprintln!("Failed to create socket name: {}", e);
    })?;

    ListenerOptions::new()
        .name(bind_name)
        .nonblocking(ListenerNonblockingMode::Accept)
        .try_overwrite(true)
        .create_sync()
        .map_err(|e| {
            eprintln!("Failed to bind IPC socket: {}", e);
        })
}

/// Runs the GPUI application: tracing, IPC listener, main window, shutdown
/// wiring. Process-global state lives in the module-level `Mutex<Option<_>>`
/// holders.
#[expect(
    clippy::unwrap_used,
    reason = "startup preserves the existing fail-fast behavior for poisoned \
              process-global locks; bridge initialization runs under its \
              guard, so panic-freedom is an assumption, not a mutex guarantee"
)]
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn run_gui() {
    // Runs first: it sets PATH, which is only sound before any other thread
    // exists, and the tracing bridge below may start one.
    #[cfg(unix)]
    let shell_path_import = shell_path::import_login_shell_path();

    let fmt_writer = if let Some(path) = std::env::var_os("DBFLUX_LOG_FILE").map(PathBuf::from) {
        FmtWriter::NonBlockingFile(path)
    } else {
        FmtWriter::Stderr
    };

    let bridge_config = BridgeConfig {
        include_audit_layer: true,
        fmt_writer,
        env_filter_default: "info,hyper=warn,tokio=warn",
        ..BridgeConfig::default()
    };

    match dbflux_core::observability::tracing_bridge::init_tracing(bridge_config) {
        Ok(handle) => {
            *BRIDGE_HANDLE.lock().unwrap() = Some(handle);
        }
        Err(err) => {
            eprintln!("Failed to initialize tracing: {err}");
        }
    }

    #[cfg(unix)]
    shell_path_import.log();

    exit_if_instance_running();

    let auth_token = match init_process_auth_tokens() {
        Ok(token) => token,
        Err(error) => {
            eprintln!("Failed to initialize IPC auth token: {}", error);
            std::process::exit(1);
        }
    };

    let listener = match bind_ipc_socket() {
        Ok(l) => l,
        Err(()) => std::process::exit(1),
    };

    info!("IPC socket bound successfully");

    let application = gpui_platform::application().with_assets(Assets);
    application.run(|cx: &mut App| {
        dbflux_ui::theme::init(cx);

        let app_state_inner = match AppStateEntity::new() {
            Ok(state) => state,
            Err(error) => {
                report_startup_failure(&error);
                cx.quit();
                return;
            }
        };
        let app_state = cx.new(|_cx| app_state_inner);

        let keymap_overrides = dbflux_app::keymap::load_keymap_overrides(
            app_state.read(cx).storage_runtime(),
            dbflux_ui_base::keymap::default_keymap(),
        );
        dbflux_ui_base::keymap::apply_keymap_overrides(keymap_overrides, cx);
        dbflux_ui_base::keymap::init_keymap(cx);

        // Wire the bridge into the audit service before cloning it out.
        // `attach_tracing_bridge` must be called on the owned `AppState`
        // because `AuditService.bridge_min_level` is not shared across clones.
        let persisted_min_level = app_state.read(cx).log_capture_min_level_setting();
        if let Some(handle) = BRIDGE_HANDLE.lock().unwrap().as_ref() {
            app_state.update(cx, |state, _| {
                state.attach_tracing_bridge(handle.min_level.clone(), handle.drop_counter.clone());
            });

            let seeded_level =
                dbflux_core::observability::EventSeverity::from_str_repr(&persisted_min_level)
                    .unwrap_or(dbflux_core::observability::EventSeverity::Info);
            handle.set_min_level(seeded_level);

            let audit_service_arc = Arc::new(app_state.read(cx).audit_service().clone());
            if let Err(err) = handle.install_sink(audit_service_arc) {
                log::warn!("Failed to install audit bridge sink: {err}");
            }
        }

        let audit_service = app_state.read(cx).audit_service().clone();
        *AUDIT_SERVICE_FOR_PANIC.lock().unwrap() = Some(audit_service.clone());

        emit_system_startup(&audit_service);

        // Only here: the headless modes never sync.
        let sync_asked = std::env::var_os(dbflux_ui_base::sync::ENABLE_VARIABLE);
        if dbflux_ui_base::sync::is_wanted(sync_asked.as_deref(), &app_state, cx) {
            let sync_keyring = Arc::new(dbflux_app::sync::keyring::SystemKeyring::new());
            dbflux_ui_base::sync::start(&app_state, sync_keyring, cx);
        }

        let general_settings = app_state.read(cx).general_settings().clone();
        let theme_setting = general_settings.theme;
        let style_setting = general_settings.style;

        let language = dbflux_i18n::resolve(
            Some(general_settings.language.as_str()),
            dbflux_i18n::detect_system_locale().as_deref(),
        );
        dbflux_i18n::set_locale(language);

        // Set up the density and font globals and apply the persisted
        // theme+style so radius tokens and fonts are correct from the very
        // first frame.
        let font_settings =
            dbflux_ui_base::app_state_entity::resolve_font_settings(&general_settings, cx);
        dbflux_ui::theme::init_with_settings(theme_setting, style_setting, font_settings, cx);
        cx.set_reduce_motion(general_settings.reduce_motion);
        dbflux_ui_base::app_state_entity::publish_key_hint_settings(&app_state, cx);

        let channel = dbflux_core::ReleaseChannel::current();

        // Names desktop notifications after this channel's build.
        cx.set_app_identity(channel.app_id(), channel.display_name());

        // Open the window where the user left it, pushed back inside the work
        // area of the displays attached now. With nothing saved this is the
        // first-run size, fitted the same way; leaving the placement to gpui
        // instead is what opened the window flush against the screen edges.
        let window_geometry = window_state::load(app_state.read(cx).storage_runtime());
        let placement = window_state::resolve_main_window_placement(window_geometry, cx);

        let mut main_window_options = WindowOptions {
            app_id: Some(channel.app_id().into()),
            titlebar: Some(TitlebarOptions {
                title: Some(channel.display_name().into()),
                ..Default::default()
            }),
            // Request client-side decorations on Linux to enable native Wayland support.
            // On other platforms this returns Server explicitly.
            window_decorations: platform::main_window_decoration_request(),
            window_bounds: placement.bounds,
            display_id: placement.display_id,
            ..Default::default()
        };
        // The main window stays a normal window: a floating one is an
        // `NSPanel` above everything else on macOS, which takes it out of
        // AeroSpace, Spaces and Stage Manager.
        platform::apply_main_window_options(&mut main_window_options, 800.0, 600.0);

        let app_state_for_open = app_state.clone();
        let window_task = cx.open_window(main_window_options, move |window, cx| {
            let workspace = cx.new(|cx| Workspace::new(app_state.clone(), window, cx));
            workspace.update(cx, |workspace, cx| workspace.start_update_flow(cx));

            // Publish a weak handle before the view is moved into `Root` so
            // both shutdown entry points (window close and SIGINT/SIGTERM)
            // can flush pending document edits.
            *WORKSPACE_FOR_SHUTDOWN
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(workspace.downgrade());

            // The answer that quits in the active-query or the
            // unsaved-changes prompt resumes the close it interrupted.
            let app_state_for_quit = app_state.clone();
            cx.subscribe(&workspace, move |_, _: &QuitConfirmed, cx| {
                initiate_graceful_shutdown(&app_state_for_quit, cx);
            })
            .detach();

            // The application menu bar. macOS draws it, and the menu it
            // shows for the application name is empty until one is
            // installed.
            dbflux_ui::app_menu::install(cx, app_state.clone());

            // The focused window is not always the workspace: the Settings
            // window is a window of its own and propagates the commands it
            // does not own. The application therefore answers the quit
            // command, whichever window asked, by asking the workspace —
            // and its running-query prompt — in the window that shows it.
            let main_window = window.window_handle();
            cx.on_action(move |action: &RunCommand, cx| {
                if action.command.as_ref() != Command::Quit.action_id().as_ref() {
                    cx.propagate();
                    return;
                }

                let Some(workspace) = WORKSPACE_FOR_SHUTDOWN
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clone()
                    .and_then(|workspace| workspace.upgrade())
                else {
                    return;
                };

                let outcome = main_window.update(cx, |_root, window, cx| {
                    // The question belongs to the window that shows it, so
                    // bring that one to the front of whoever asked.
                    window.activate_window();
                    workspace.update(cx, |workspace, cx| {
                        if workspace.request_quit(window, cx) {
                            cx.emit(QuitConfirmed);
                        }
                    });
                });

                if let Err(error) = outcome {
                    log::warn!("The quit request did not reach the main window: {error}");
                }
            });

            IpcServer::start_with_listener(
                listener,
                workspace.clone(),
                window.window_handle(),
                auth_token,
                #[cfg(feature = "telemetry")]
                app_state.downgrade(),
                cx,
            );
            info!("IPC server started");

            dbflux_ui_base::ui_automation::install(window, cx);

            // "Follow system" resolved against the app-level appearance
            // before any window existed; the window's own appearance is
            // the reliable source on Linux, so resolve once more here and
            // again whenever the OS switches between light and dark.
            if theme_setting == dbflux_core::ThemeSetting::System {
                dbflux_ui::theme::apply_theme(theme_setting, style_setting, Some(window), cx);
            }

            let app_state_for_appearance = app_state.clone();
            window
                .observe_window_appearance(move |window, cx| {
                    let settings = app_state_for_appearance.read(cx).general_settings();
                    let (current_theme, current_style) = (settings.theme, settings.style);

                    if current_theme == dbflux_core::ThemeSetting::System {
                        dbflux_ui::theme::apply_theme(
                            current_theme,
                            current_style,
                            Some(window),
                            cx,
                        );
                    }
                })
                .detach();

            cx.new(|cx| Root::new(workspace, window, cx))
        });

        cx.spawn(async move |cx| {
            let window_result = window_task.await;
            cx.update(|cx| finish_main_window_open(window_result, &app_state_for_open, cx));
        })
        .detach();
    });
}

/// Completes startup once the main window exists: publishes its handle for
/// shutdown, installs the close handler and starts the signal poller. A window
/// that failed to open ends the process.
fn finish_main_window_open(
    window_result: gpui::Result<WindowHandle<Root>>,
    app_state: &Entity<AppStateEntity>,
    cx: &mut App,
) {
    let window_handle = match window_result {
        Ok(handle) => handle,
        Err(error) => {
            log::error!("Failed to open main window: {error:#}");
            eprintln!(
                "DBFlux: failed to open the main window: {error:#}\n\
                 If this mentions GPU adapters, check that a Vulkan driver works on this \
                 system, for example with `vulkaninfo --summary`."
            );
            shutdown_all_managed_hosts();
            cx.quit();
            return;
        }
    };

    *MAIN_WINDOW_FOR_SHUTDOWN
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(window_handle);

    let app_state_for_close = app_state.clone();
    window_handle
        .update(cx, |_root, window, cx| {
            window.on_window_should_close(cx, move |window, cx| {
                // The window is in hand here and out of `App` until this
                // callback returns, so this is the one place the geometry
                // can be read on the way out.
                record_main_window_geometry(window);

                let already_shutting_down = app_state_for_close.read(cx).is_shutting_down();
                if already_shutting_down {
                    let phase = app_state_for_close.read(cx).shutdown_phase();
                    if matches!(phase, ShutdownPhase::Complete | ShutdownPhase::Failed) {
                        return true;
                    }
                    return false;
                }

                // A running query, then unsaved changes the quit cannot
                // save on its own, ask first; the shutdown then starts
                // from the answer that quits instead of from here.
                let workspace = WORKSPACE_FOR_SHUTDOWN
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .as_ref()
                    .and_then(|weak| weak.upgrade());

                if let Some(workspace) = workspace
                    && !workspace.update(cx, |workspace, cx| workspace.request_quit(window, cx))
                {
                    return false;
                }

                initiate_graceful_shutdown(&app_state_for_close, cx);

                false
            });
        })
        .unwrap_or_else(|error| {
            log::warn!("Failed to install window close handler: {:?}", error);
        });

    install_shutdown_signal_handlers();

    #[cfg(unix)]
    {
        let app_state_for_signal = app_state.clone();
        cx.spawn(async move |cx| {
            loop {
                cx.background_executor().timer(SIGNAL_POLL_INTERVAL).await;

                if !SHUTDOWN_SIGNAL_RECEIVED.load(Ordering::SeqCst) {
                    continue;
                }

                info!("Received shutdown signal from terminal");

                cx.update(|cx| {
                    initiate_graceful_shutdown(&app_state_for_signal, cx);
                });

                break;
            }
        })
        .detach();
    }
}

/// Records the geometry of the main window, to be written when it shuts down.
fn record_main_window_geometry(window: &Window) {
    *MAIN_WINDOW_GEOMETRY
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) =
        Some(WindowGeometry::from_window(window));
}

/// Saves the main window geometry for the next launch.
///
/// The geometry comes from the last window callback that could read it, which
/// is the close the user asked for. The handle is only read when no callback
/// ran, as on the SIGINT/SIGTERM path, and that read is only possible outside
/// a window update: while one is running the window is not in `App`.
fn save_main_window_geometry(app_state: &Entity<AppStateEntity>, cx: &mut App) {
    let recorded = MAIN_WINDOW_GEOMETRY
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take();

    let geometry = recorded.or_else(|| read_main_window_geometry(cx));

    let Some(geometry) = geometry else {
        return;
    };

    window_state::save(app_state.read(cx).storage_runtime(), geometry);
}

/// Reads the main window geometry from its handle, for the shutdown paths that
/// no window callback ran on.
fn read_main_window_geometry(cx: &mut App) -> Option<WindowGeometry> {
    let main_window = MAIN_WINDOW_FOR_SHUTDOWN
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .as_ref()
        .copied()?;

    let geometry = main_window.update(cx, |_root, window, _cx| WindowGeometry::from_window(window));

    match geometry {
        Ok(geometry) => Some(geometry),
        Err(error) => {
            log::warn!("Could not read the main window geometry to record it: {error}");
            None
        }
    }
}

/// Single entry point for graceful shutdown, reached from both window close
/// and OS signals (SIGINT/SIGTERM). Marks shutdown as begun, records the
/// audit event, and spawns the async shutdown sequence.
fn initiate_graceful_shutdown(app_state: &Entity<AppStateEntity>, cx: &mut App) {
    info!("Starting graceful shutdown...");
    let initiated_shutdown = app_state.update(cx, |state, _| state.begin_shutdown());

    if initiated_shutdown {
        save_main_window_geometry(app_state, cx);

        let audit_service = app_state.read(cx).audit_service().clone();
        emit_system_shutdown(&audit_service);

        let app_state_shutdown = app_state.clone();
        cx.spawn(async move |cx| {
            run_shutdown_sequence(app_state_shutdown, cx).await;
        })
        .detach();
    }
}

/// Flushes pending editor edits before any shutdown phase cancels the tasks the
/// writes run on.
///
/// Bounded by [`DOCUMENT_FLUSH_TIMEOUT`]: a write that never lands can delay
/// shutdown, but never hang it. A timeout is reported and the sequence continues
/// with whatever did land.
async fn flush_document_edits(cx: &mut AsyncApp) {
    let workspace = WORKSPACE_FOR_SHUTDOWN
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .as_ref()
        .and_then(|weak| weak.upgrade());

    let Some(workspace) = workspace else {
        info!("No workspace available, skipping document flush");
        return;
    };

    info!("Shutdown phase: Flushing document edits...");

    let outcome = await_document_flush(cx, DOCUMENT_FLUSH_TIMEOUT, POLL_INTERVAL, |app_cx| {
        app_cx.update(|cx| {
            workspace.update(cx, |workspace, cx| {
                workspace.flush_pending_document_edits(cx)
            })
        })
    })
    .await;

    // What the flush observed is not the same as what landed: a refused write
    // empties its queue, so a drained flush says nothing about the edits having
    // reached their files. A quit is too late for a toast, which is why a
    // failure goes through the error seam and leaves an audit row behind.
    match outcome {
        DocumentFlushOutcome::Drained => {
            info!("Document flush finished: no writes outstanding");
        }
        DocumentFlushOutcome::TimedOut => {
            log::warn!(
                "Document flush timed out after {:?}; some edits may not have reached their files",
                DOCUMENT_FLUSH_TIMEOUT
            );
            report_error_async(
                UserFacingError::new(
                    ErrorKind::Storage,
                    dbflux_i18n::t!("diagnostics.shutdown_flush_timed_out"),
                ),
                cx,
            );
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
async fn run_shutdown_sequence(app_state: Entity<AppStateEntity>, cx: &mut AsyncApp) {
    let start = Instant::now();

    // Flush pending editor edits first, before cancelling tasks: the final
    // writes must not race a shutdown that cancels the work they run on.
    flush_document_edits(cx).await;

    info!("Shutdown phase: Stopping sync...");
    cx.update(dbflux_ui_base::sync::stop).await;

    info!("Shutdown phase: Cancelling tasks...");
    cx.update(|cx| {
        app_state.update(cx, |state, _| {
            state.cancel_all_tasks();
        });
    });

    let task_deadline = Instant::now() + TASK_CANCEL_TIMEOUT;
    loop {
        if start.elapsed() > TOTAL_SHUTDOWN_TIMEOUT {
            log::error!("Shutdown exceeded total timeout, forcing quit");
            shutdown_all_managed_hosts();
            cx.update(|cx| cx.quit());
            return;
        }

        let still_running = cx.update(|cx| app_state.read(cx).has_running_tasks());

        if !still_running {
            info!("All tasks finished");
            break;
        }

        if Instant::now() > task_deadline {
            log::warn!("Task cancellation timed out, proceeding with running tasks");
            break;
        }

        cx.background_executor().timer(POLL_INTERVAL).await;
    }

    info!("Shutdown phase: Closing connections...");
    // A teardown can block on an unreachable host until the kernel gives up
    // retransmitting (about 15 minutes on Linux), so the handles are polled
    // against the deadlines instead of joined; a thread still running when
    // they pass is abandoned and ends with the process.
    let mut teardown_handles =
        cx.update(|cx| app_state.update(cx, |state, _| state.close_all_connections()));

    let conn_deadline = Instant::now() + CONNECTION_CLOSE_TIMEOUT;
    loop {
        if start.elapsed() > TOTAL_SHUTDOWN_TIMEOUT {
            log::error!("Shutdown exceeded total timeout, forcing quit");
            shutdown_all_managed_hosts();
            cx.update(|cx| cx.quit());
            return;
        }

        let (finished, pending): (Vec<_>, Vec<_>) = teardown_handles
            .into_iter()
            .partition(|teardown| teardown.is_finished());
        teardown_handles = pending;
        for teardown in finished {
            match teardown.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    log::error!("Connection cleanup failed during shutdown: {}", error)
                }
                Err(_) => log::error!("Connection cleanup thread panicked during shutdown"),
            }
        }

        if teardown_handles.is_empty() {
            info!("All connections closed");
            break;
        }

        if Instant::now() > conn_deadline {
            log::warn!(
                "Connection close timed out, proceeding with {} connection(s) still closing",
                teardown_handles.len()
            );
            break;
        }

        cx.background_executor().timer(POLL_INTERVAL).await;
    }

    info!("Shutdown phase: Flushing logs...");
    cx.update(|cx| {
        app_state.update(cx, |state, _| {
            state.shutdown().advance_phase(
                ShutdownPhase::ClosingConnections,
                ShutdownPhase::FlushingLogs,
            );
        });
    });

    #[expect(
        clippy::unwrap_used,
        reason = "preserve the existing panic-on-poison shutdown policy; the \
                  if-let guard remains held through bridge shutdown and \
                  diagnostics, so this is not a guarantee that the critical \
                  section cannot unwind"
    )]
    if let Some(handle) = BRIDGE_HANDLE.lock().unwrap().take() {
        match handle.shutdown() {
            Ok(()) => {}
            Err(ShutdownError::DrainTimeout {
                remaining_in_flight,
            }) => {
                eprintln!(
                    "dbflux: audit bridge shutdown timed out, dropped {} in-flight events",
                    remaining_in_flight
                );
            }
            Err(ShutdownError::JoinPanic) => {
                eprintln!("dbflux: audit bridge drain thread panicked during shutdown");
            }
        }
    }

    cx.background_executor()
        .timer(Duration::from_millis(100))
        .await;

    info!("Shutdown complete in {:?}", start.elapsed());
    cx.update(|cx| {
        app_state.update(cx, |state, _| {
            state.complete_shutdown();
        });
    });

    shutdown_all_managed_hosts();

    cx.update(|cx| {
        cx.quit();
    });
}

/// Every GUI exit path, forced or orderly, goes through here, so a new managed host kind is
/// stopped on all of them. `dbflux mcp` does not use it and leaves its hosts running.
fn shutdown_all_managed_hosts() {
    let stopped = shutdown_managed_hosts();
    if stopped > 0 {
        info!("Stopped {} managed RPC host process(es)", stopped);
    }

    let auth_stopped = shutdown_managed_auth_provider_hosts();
    if auth_stopped > 0 {
        info!(
            "Stopped {} managed auth-provider host process(es)",
            auth_stopped
        );
    }

    let secret_stopped = shutdown_managed_secret_provider_hosts();
    if secret_stopped > 0 {
        info!(
            "Stopped {} managed secret-provider host process(es)",
            secret_stopped
        );
    }
}
