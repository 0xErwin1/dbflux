use std::time::Duration;

use mysql::Opts;

use super::bounded;

const LIMIT: Duration = Duration::from_secs(30);

fn bounded_uri(query: &str) -> Opts {
    let opts = Opts::from_url(&format!("mysql://app@127.0.0.1:3306/app{query}")).expect("URI");
    bounded(opts, LIMIT)
}

#[test]
fn options_without_settings_get_the_default_limits() {
    let opts = bounded_uri("");

    assert_eq!(opts.get_tcp_connect_timeout(), Some(LIMIT));
    assert_eq!(opts.get_tcp_keepalive_time_ms(), Some(60_000));
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        assert_eq!(opts.get_tcp_keepalive_probe_interval_secs(), Some(15));
        assert_eq!(opts.get_tcp_keepalive_probe_count(), Some(4));
    }
    #[cfg(target_os = "linux")]
    assert_eq!(opts.get_tcp_user_timeout_ms(), Some(120_000));
    #[cfg(unix)]
    assert_eq!(opts.get_read_timeout(), Some(&LIMIT));
}

#[test]
fn uri_settings_win_over_the_default_limits() {
    let probes = if cfg!(any(target_os = "linux", target_os = "macos")) {
        "&tcp_keepalive_probe_interval_secs=3&tcp_keepalive_probe_count=2"
    } else {
        ""
    };
    let user_timeout = if cfg!(target_os = "linux") {
        "&tcp_user_timeout_ms=6000"
    } else {
        ""
    };
    let query =
        format!("?tcp_connect_timeout_ms=1000&tcp_keepalive_time_ms=5000{probes}{user_timeout}");

    let opts = bounded_uri(&query);

    assert_eq!(opts.get_tcp_connect_timeout(), Some(Duration::from_secs(1)));
    assert_eq!(opts.get_tcp_keepalive_time_ms(), Some(5000));
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        assert_eq!(opts.get_tcp_keepalive_probe_interval_secs(), Some(3));
        assert_eq!(opts.get_tcp_keepalive_probe_count(), Some(2));
    }
    #[cfg(target_os = "linux")]
    assert_eq!(opts.get_tcp_user_timeout_ms(), Some(6000));
}
