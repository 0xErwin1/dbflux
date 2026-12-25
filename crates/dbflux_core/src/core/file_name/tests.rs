use super::{safe_file_name, safe_launch_file_name};

#[test]
fn ordinary_names_are_unchanged() {
    for name in [
        "q1.pdf",
        "public.users.csv",
        "Report (final) - Alice's copy.pdf",
        ".env",
        "año 2026 résumé.txt",
        "console.log",
        "COM10.txt",
        "a&b;c.txt",
    ] {
        assert_eq!(safe_file_name(name, "object"), name);
    }
}

#[test]
fn separators_of_both_platforms_and_colons_are_replaced() {
    assert_eq!(safe_file_name("../../x", "object"), ".._.._x");
    assert_eq!(safe_file_name("..\\..\\x", "object"), ".._.._x");
    assert_eq!(safe_file_name("/home/u/x", "object"), "_home_u_x");
    assert_eq!(safe_file_name("C:x.txt", "object"), "C_x.txt");
}

#[test]
fn control_characters_are_replaced() {
    assert_eq!(safe_file_name("a\0b\nc\u{7f}.txt", "object"), "a_b_c_.txt");
}

#[test]
fn empty_and_dot_names_use_the_fallback() {
    for name in ["", ".", "..", "...", "   "] {
        assert_eq!(safe_file_name(name, "object"), "object", "{name:?}");
    }
}

#[test]
fn trailing_dots_and_spaces_are_dropped() {
    assert_eq!(safe_file_name("report.bat. . ", "object"), "report.bat");
}

#[test]
fn windows_device_names_are_prefixed() {
    for name in [
        "CON",
        "nul.txt",
        "Com1.csv",
        "LPT9",
        "aux .log",
        "COM\u{b9}",
    ] {
        assert_eq!(safe_file_name(name, "object"), format!("_{name}"));
    }
}

#[test]
fn a_launch_name_has_no_shell_metacharacters() {
    assert_eq!(
        safe_launch_file_name("a&calc.exe&.txt", "object"),
        "a_calc.exe_.txt"
    );
    assert_eq!(
        safe_launch_file_name("a|b<c>d^e%f!g\"h`i$j;k", "object"),
        "a_b_c_d_e_f_g_h_i_j_k"
    );
    assert_eq!(
        safe_launch_file_name("report (1).pdf", "object"),
        "report (1).pdf"
    );
}
