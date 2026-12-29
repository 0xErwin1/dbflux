//! Removing what a machine keeps, by the actions that remove it locally.

use super::*;

fn verified_tls(mut profile: ConnectionProfile) -> ConnectionProfile {
    if let DbConfig::Postgres { ssl_mode, .. } = &mut profile.config {
        *ssl_mode = Some("verify-full".to_string());
    }
    profile
}

fn by_uri() -> ConnectionProfile {
    let mut profile = postgres();
    if let DbConfig::Postgres { use_uri, uri, .. } = &mut profile.config {
        *use_uri = true;
        *uri = Some(String::new());
    }
    profile
}

fn open_stored(
    cx: &mut TestAppContext,
    profile: &ConnectionProfile,
    stored_names: &[&str],
) -> (Rig, WindowHandle<ConnectionManagerWindow>) {
    let answers = answers(profile, stored_names);
    let rig = rig(cx, scripted(answers, ALL_CAPABILITIES.to_vec()));
    let window = open_edit(cx, &rig);
    (rig, window)
}

fn press(cx: &mut TestAppContext, window: WindowHandle<ConnectionManagerWindow>, stop: FormFocus) {
    window
        .update(cx, |manager, window, cx| {
            assert!(!manager.is_left_out(stop));
            manager.form_focus = stop;
            manager.activate_focused_field(window, cx);
        })
        .expect("press");
}

fn saved_update(
    cx: &mut TestAppContext,
    rig: &Rig,
    window: WindowHandle<ConnectionManagerWindow>,
) -> ProfileUpdate {
    save(cx, window);
    wait_closed(cx, window);
    updates(&rig.machine).remove(0)
}

fn tested(rig: &Rig) -> ProfileUpdate {
    rig.machine
        .requests()
        .into_iter()
        .find_map(|op| match op {
            OperatorOp::TestProfile { settings, .. } => Some(*settings),
            _ => None,
        })
        .expect("a test")
}

fn type_into(
    cx: &mut TestAppContext,
    window: WindowHandle<ConnectionManagerWindow>,
    field: &'static str,
    value: &'static str,
) {
    window
        .update(cx, |manager, window, cx| {
            let input = match field {
                "password" => &manager.form.input_password,
                other => &manager.form.driver_inputs[other],
            };
            input.update(cx, |input, cx| input.set_value(value, window, cx));
        })
        .expect("type");
}

#[gpui::test]
fn unchecking_save_removes_the_stored_password_and_tunnel_secret(cx: &mut TestAppContext) {
    let (rig, window) = open_stored(cx, &tunneled(), &["password", "ssh_secret"]);
    type_into(cx, window, "password", "typed");
    press(cx, window, FormFocus::PasswordSave);
    press(cx, window, FormFocus::SshSaveSecret);

    let update = saved_update(cx, &rig, window);

    assert_eq!(update.cleared, ["password", "ssh_secret"]);
    assert!(sent(&update).is_empty(), "nothing unsaved is stored there");
}

#[gpui::test]
fn a_test_with_save_unchecked_still_connects_with_the_stored_value(cx: &mut TestAppContext) {
    let (rig, window) = open_stored(cx, &postgres(), &["password"]);
    press(cx, window, FormFocus::PasswordSave);

    start_test(cx, window);
    test_finished(cx, window);

    assert!(tested(&rig).cleared.is_empty());
}

#[gpui::test]
fn a_new_connection_with_save_unchecked_sends_no_password(cx: &mut TestAppContext) {
    let answers = answers(&postgres(), &[]);
    let rig = rig(cx, scripted(answers, ALL_CAPABILITIES.to_vec()));
    let (app_state, target) = (rig.app_state.clone(), rig.target.clone());
    let window = open_window(cx, move |window, cx| {
        let drivers = ["postgres".to_string()];
        let mut manager =
            ConnectionManagerWindow::new_on_machine(app_state, target, &drivers, window, cx);
        manager.select_driver("postgres", window, cx);
        manager
    });
    for (field, value) in [("host", "db.new"), ("database", "shop"), ("user", "app")] {
        type_into(cx, window, field, value);
    }
    type_into(cx, window, "password", "typed");
    window
        .update(cx, |manager, window, cx| {
            manager
                .form
                .input_name
                .update(cx, |input, cx| input.set_value("shop-new", window, cx));
        })
        .expect("name it");
    press(cx, window, FormFocus::PasswordSave);

    save(cx, window);
    wait_closed(cx, window);

    let secrets = rig.machine.requests().into_iter().find_map(|op| match op {
        OperatorOp::CopyProfile { secrets, .. } => Some(secrets),
        _ => None,
    });
    assert_eq!(secrets.map(|secrets| secrets.len()), Some(0));
}

#[gpui::test]
fn a_generated_password_leaves_the_typed_one_here(cx: &mut TestAppContext) {
    let (rig, window) = open_stored(cx, &verified_tls(postgres()), &["password"]);
    type_into(cx, window, "password", "typed");
    window
        .update(cx, |manager, _, _| {
            manager
                .form
                .checkbox_states
                .insert("rds_iam".to_string(), true);
        })
        .expect("enable IAM");

    let update = saved_update(cx, &rig, window);

    assert!(sent(&update).is_empty());
}

#[gpui::test]
fn clearing_a_stored_tls_file_removes_it(cx: &mut TestAppContext) {
    let (rig, window) = open_stored(
        cx,
        &verified_tls(postgres()),
        &["tls_root_ca", "tls_client_cert"],
    );
    window
        .update(cx, |manager, window, cx| {
            assert!(manager.stored_placeholder("tls_root_ca").is_some());
            manager.clear_ssl_cert(SslCertSlot::CaCert, window, cx);
            assert_eq!(manager.stored_placeholder("tls_root_ca"), None);
        })
        .expect("clear");

    let update = saved_update(cx, &rig, window);

    assert_eq!(update.cleared, ["tls_root_ca"]);
}

#[gpui::test]
fn a_stored_uri_left_empty_is_kept_and_a_new_one_replaces_it(cx: &mut TestAppContext) {
    let (rig, window) = open_stored(cx, &by_uri(), &["uri"]);
    let update = saved_update(cx, &rig, window);
    assert_eq!(update.profile["config"]["Postgres"]["uri"], "");
    assert!(update.cleared.is_empty());

    let window = open_edit(cx, &rig);
    type_into(cx, window, "uri", "postgresql://app@db.two:5432/shop");
    save(cx, window);
    wait_closed(cx, window);

    let update = updates(&rig.machine).remove(1);
    assert_eq!(
        update.profile["config"]["Postgres"]["uri"],
        "postgresql://app@db.two:5432/shop"
    );
    assert!(update.cleared.is_empty());
}

#[gpui::test]
fn leaving_uri_mode_removes_the_stored_uri(cx: &mut TestAppContext) {
    let (rig, window) = open_stored(cx, &by_uri(), &["uri"]);
    window
        .update(cx, |manager, window, cx| {
            manager.set_uri_mode(false, window, cx)
        })
        .expect("switch to fields");
    for (field, value) in [("host", "db.new"), ("database", "shop"), ("user", "app")] {
        type_into(cx, window, field, value);
    }

    let update = saved_update(cx, &rig, window);

    assert_eq!(update.profile["config"]["Postgres"]["use_uri"], false);
    assert_eq!(update.cleared, ["uri"]);
}
