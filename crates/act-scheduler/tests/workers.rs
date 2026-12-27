//! Integration tests for durable worker credentials and admin endpoints.

use act_protocol::{PROTOCOL_VERSION, WorkerRegistrationResponse};
use act_scheduler::{Scheduler, SchedulerClient, SchedulerConfig};
use reqwest::StatusCode;

fn config(state_dir: &std::path::Path) -> SchedulerConfig {
    let mut config = SchedulerConfig::new("127.0.0.1:0", "enroll-secret");
    config.state_dir = Some(state_dir.to_owned());
    config.poll_timeout_ms = 50;
    config
}

async fn register(http: &reqwest::Client, base_url: &str, worker_id: &str) -> reqwest::Response {
    http.post(format!("{base_url}/api/v1/workers/register"))
        .bearer_auth("enroll-secret")
        .json(&serde_json::json!({
            "protocol_version": PROTOCOL_VERSION,
            "worker_id": worker_id,
            "version": "test",
            "hostname": "host",
            "os": "linux",
            "arch": "x86_64",
            "labels": ["linux"],
            "platforms": [],
            "capacity": 1,
        }))
        .send()
        .await
        .expect("register request")
}

async fn heartbeat(
    http: &reqwest::Client,
    base_url: &str,
    worker_id: &str,
    token: &str,
) -> reqwest::Response {
    http.post(format!("{base_url}/api/v1/workers/{worker_id}/heartbeat"))
        .bearer_auth(token)
        .json(&serde_json::json!({ "protocol_version": PROTOCOL_VERSION }))
        .send()
        .await
        .expect("heartbeat request")
}

#[tokio::test]
async fn worker_credentials_persist_rotate_and_revoke() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state_dir = dir.path().join("state");
    let http = reqwest::Client::new();

    let scheduler = Scheduler::start(config(&state_dir))
        .await
        .expect("start scheduler");
    let base_url = scheduler.base_url().to_owned();
    let client = SchedulerClient::new(&base_url, "enroll-secret").expect("admin client");

    let registered = register(&http, &base_url, "w1").await;
    assert_eq!(registered.status(), StatusCode::OK);
    let registered: WorkerRegistrationResponse = registered.json().await.expect("register body");
    let token1 = registered.worker_token;
    assert!(!token1.is_empty());

    let listed = client.list_workers().await.expect("list workers");
    assert_eq!(listed.workers.len(), 1);
    assert_eq!(listed.workers[0].worker_id, "w1");
    assert!(!listed.workers[0].revoked);
    assert_eq!(listed.workers[0].token_generation, 1);
    assert_eq!(listed.workers[0].active_leases, 0);

    assert_eq!(
        heartbeat(&http, &base_url, "w1", &token1).await.status(),
        StatusCode::OK
    );

    let rotation = client
        .rotate_worker_token("w1")
        .await
        .expect("rotate token");
    let token2 = rotation.worker_token;
    assert_ne!(token1, token2);
    let old = heartbeat(&http, &base_url, "w1", &token1).await;
    assert_eq!(old.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        old.text().await.expect("old token body"),
        r#"{"error":"unknown worker token"}"#
    );
    assert_eq!(
        heartbeat(&http, &base_url, "w1", &token2).await.status(),
        StatusCode::OK
    );
    let listed = client.list_workers().await.expect("list after rotate");
    assert_eq!(listed.workers[0].token_generation, 2);

    let revoked = client.revoke_worker("w1").await.expect("revoke");
    assert!(revoked.revoked);
    assert_eq!(
        heartbeat(&http, &base_url, "w1", &token2).await.status(),
        StatusCode::UNAUTHORIZED
    );
    let re_register = register(&http, &base_url, "w1").await;
    assert_eq!(re_register.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        re_register.text().await.expect("re-register body"),
        r#"{"error":"worker is revoked"}"#
    );
    assert!(matches!(
        client
            .rotate_worker_token("w1")
            .await
            .expect_err("revoked worker cannot rotate"),
        act_scheduler::SchedulerClientError::Rejected {
            status: 403,
            ref message,
        } if message == "worker is revoked"
    ));
    let missing = client
        .rotate_worker_token("missing")
        .await
        .expect_err("missing worker");
    assert!(matches!(
        missing,
        act_scheduler::SchedulerClientError::Rejected {
            status: 404,
            ref message,
        } if message == "worker not found"
    ));

    scheduler.shutdown().await;

    let restarted = Scheduler::start(config(&state_dir))
        .await
        .expect("restart scheduler");
    let base_url = restarted.base_url().to_owned();
    let client = SchedulerClient::new(&base_url, "enroll-secret").expect("admin client");
    let listed = client.list_workers().await.expect("list after restart");
    assert_eq!(listed.workers.len(), 1);
    assert!(listed.workers[0].revoked);
    assert_eq!(listed.workers[0].token_generation, 2);
    let re_register = register(&http, &base_url, "w1").await;
    assert_eq!(re_register.status(), StatusCode::FORBIDDEN);
    let heartbeat_after_restart = heartbeat(&http, &base_url, "w1", &token2).await;
    assert_eq!(heartbeat_after_restart.status(), StatusCode::UNAUTHORIZED);

    let raw = std::fs::read_to_string(state_dir.join("state.json")).expect("read state");
    assert!(!raw.contains(&token1));
    assert!(!raw.contains(&token2));

    restarted.shutdown().await;
}
