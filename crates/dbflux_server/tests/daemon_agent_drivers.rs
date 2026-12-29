//! An agent reaching SQL Server, InfluxDB, CloudWatch Logs, S3 and AWS Secrets
//! Manager through the daemon's MCP tools, against fake endpoints on this
//! machine.

#![cfg(all(
    unix,
    feature = "mssql",
    feature = "influxdb",
    feature = "cloudwatch",
    feature = "s3",
    feature = "aws_secrets"
))]
#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "the fixture aborts when the fake endpoint or a profile cannot be set up"
)]

mod support;

use std::io::Read;
use std::net::TcpListener;
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

use dbflux_core::{
    ConnectionMcpGovernance, ConnectionMcpPolicyBinding, ConnectionProfile, DbConfig,
};
use rmcp::model::CallToolRequestParams;
use serde_json::json;
use support::{AGENT_CLIENT_ID, DaemonProcess, client_info, current_uid, seed_trusted_client};

/// A listener that reports the first bytes of each connection, then closes it.
fn endpoint() -> (u16, Receiver<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind the fake endpoint");
    let port = listener.local_addr().expect("its address").port();
    let (sender, requests) = channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let _bounded = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let mut chunk = [0u8; 4096];
            if stream.read(&mut chunk).is_ok_and(|read| read > 0) && sender.send(()).is_err() {
                return;
            }
        }
    });
    (port, requests)
}

/// A profile of `driver` at `port`, which the test's agent may read.
fn profile(driver: &str, port: u16) -> ConnectionProfile {
    let url = format!("http://127.0.0.1:{port}");
    let region = "us-east-1".to_string();
    let config = match driver {
        "mssql" => {
            let mut config = DbConfig::default_sqlserver();
            if let DbConfig::SqlServer { host, port: on, .. } = &mut config {
                *host = "127.0.0.1".to_string();
                *on = port;
            }
            config
        }
        "influxdb" => {
            let mut config = DbConfig::default_influxdb();
            if let DbConfig::InfluxDB { url: at, .. } = &mut config {
                *at = url;
            }
            config
        }
        "cloudwatch" => DbConfig::CloudWatchLogs {
            region,
            profile: None,
            endpoint: Some(url),
        },
        "s3" => DbConfig::S3 {
            region,
            profile: None,
            access_key_id: None,
            endpoint: Some(url),
            path_style: true,
        },
        "aws_secrets" => DbConfig::AwsSecrets {
            region,
            profile: None,
            access_key_id: None,
            endpoint: Some(url),
        },
        other => panic!("no profile for {other}"),
    };
    let mut profile = ConnectionProfile::new(driver, config);
    profile.save_password = false;
    profile.mcp_governance = Some(ConnectionMcpGovernance {
        enabled: true,
        policy_bindings: vec![ConnectionMcpPolicyBinding {
            actor_id: AGENT_CLIENT_ID.to_string(),
            role_ids: vec!["builtin/read-only".to_string()],
            policy_ids: Vec::new(),
        }],
    });
    profile
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_connects_to_each_driver_and_reads_its_schema() {
    let drivers = ["mssql", "influxdb", "cloudwatch", "s3", "aws_secrets"].map(|driver| {
        let (port, requests) = endpoint();
        (driver, profile(driver, port), requests)
    });
    let environment = [
        ("AWS_ACCESS_KEY_ID", "AKIAFAKEFAKEFAKE"),
        ("AWS_SECRET_ACCESS_KEY", "fake-secret-value"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ]
    .map(|(name, value)| (name.to_string(), value.to_string()));
    let daemon = DaemonProcess::start_serving(
        &[(current_uid(), AGENT_CLIENT_ID)],
        |runtime| {
            seed_trusted_client(runtime);
            for (_, profile, _) in &drivers {
                dbflux_app::config_loader::save_profile_at(runtime.dbflux_db_path(), profile)
                    .expect("seed the profile");
            }
        },
        &environment,
        "egress = \"relaxed\"\n",
    );
    let agent = daemon
        .connect(client_info("an-agent"))
        .await
        .expect("the MCP handshake");

    for (driver, profile, requests) in &drivers {
        let mut answers = Vec::new();
        for tool in ["connect", "list_tables"] {
            let arguments = json!({"connection_id": profile.id.to_string()});
            let arguments = arguments.as_object().expect("an object").clone();
            let answer = agent
                .peer()
                .call_tool(CallToolRequestParams::new(tool).with_arguments(arguments))
                .await;
            answers.push(format!("{tool}: {answer:?}"));
        }

        assert!(
            requests.recv_timeout(Duration::from_secs(20)).is_ok(),
            "{driver} reaches the fake endpoint: {answers:#?}"
        );
    }

    agent.cancel().await.ok();
}
