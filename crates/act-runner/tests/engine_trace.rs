//! Structured runner engine trace coverage.

use std::collections::BTreeMap;
use std::fs;
use std::sync::{Arc, Mutex};

use act_core::logging::{EventSink, LogEvent, LogLevel};
use act_runner::{Config, Runner};
use act_workflow::WorkflowPlanner;
use act_workflow::parse_workflow;
use serde_json::Value;

#[cfg(windows)]
const TEST_SHELL: &str = "cmd";
#[cfg(not(windows))]
const TEST_SHELL: &str = "sh";

#[derive(Default)]
struct RecordingSink {
    events: Mutex<Vec<LogEvent>>,
}

impl RecordingSink {
    fn events(&self) -> Vec<LogEvent> {
        self.events.lock().expect("lock").clone()
    }
}

impl EventSink for RecordingSink {
    fn emit(&self, event: &LogEvent) {
        self.events.lock().expect("lock").push(event.clone());
    }
}

fn write_file(path: &std::path::Path, content: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create parent");
    }
    fs::write(path, content).expect("write file");
}

fn workflow_yaml() -> String {
    format!(
        r#"
name: trace
on: push
env:
  WF_ENV: workflow
jobs:
  build:
    runs-on: ubuntu-latest
    permissions:
      contents: read
    strategy:
      fail-fast: false
      max-parallel: 1
      matrix:
        flavor: [a, b]
    name: run-${{{{ matrix.flavor }}}}
    if: ${{{{ true }}}}
    env:
      JOB_ENV: job
    steps:
      - id: cmd
        if: ${{{{ true }}}}
        shell: {shell}
        env:
          STEP_SECRET: ${{{{ secrets.TOP_SECRET }}}}
        run: |
          echo ::add-mask::masked-value-123
          echo ::set-output name=out::ok
          echo hello
      - id: skip
        if: false
        shell: {shell}
        run: echo skipped
      - id: local
        uses: ./local-action
      - id: remote
        uses: org/action-repo@main
  never:
    runs-on: ubuntu-latest
    if: false
    steps:
      - shell: {shell}
        run: echo never
  call:
    uses: ./.github/workflows/reusable.yml
"#,
        shell = TEST_SHELL
    )
}

fn composite_action() -> String {
    format!(
        r#"
name: composite
description: composite fixture
runs:
  using: composite
  steps:
    - shell: {shell}
      run: echo composite
"#,
        shell = TEST_SHELL
    )
}

fn reusable_workflow() -> String {
    format!(
        r#"
name: reusable
on: workflow_call
jobs:
  nested:
    runs-on: ubuntu-latest
    steps:
      - id: nested-step
        shell: {shell}
        run: echo nested
"#,
        shell = TEST_SHELL
    )
}

fn engine_name(event: &LogEvent) -> Option<&str> {
    event
        .extra
        .get("event")
        .and_then(Value::as_str)
        .filter(|name| name.starts_with("engine_"))
}

#[tokio::test]
async fn runner_emits_exhaustive_engine_trace_without_secret_values() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("work");
    let source = dir.path().join("source");
    let cache = dir.path().join("cache");
    write_file(&root.join("local-action/action.yml"), &composite_action());
    write_file(&source.join("action.yml"), &composite_action());
    write_file(
        &root.join(".github/workflows/reusable.yml"),
        &reusable_workflow(),
    );

    let yaml = workflow_yaml();
    let workflow = parse_workflow(&yaml, false).expect("workflow");
    let planner = WorkflowPlanner::new(vec![workflow]);
    let (mut plan, error) = planner.plan_event("push");
    assert!(error.is_none(), "{error:?}");

    let sink = Arc::new(RecordingSink::default());
    let mut config = Config {
        workdir: root.to_string_lossy().into_owned(),
        event_name: "push".to_owned(),
        github_instance: "github.com".to_owned(),
        platforms: BTreeMap::from([("ubuntu-latest".to_owned(), "-self-hosted".to_owned())]),
        log_output: true,
        no_cache_server: true,
        action_cache_dir: cache.to_string_lossy().into_owned(),
        action_offline_mode: true,
        token: "super-secret-token".to_owned(),
        secrets: BTreeMap::from([("TOP_SECRET".to_owned(), "top-secret-value".to_owned())]),
        process_env: std::env::vars().collect(),
        ..Config::default()
    };
    config.local_repositories.insert(
        "org/action-repo@main".to_owned(),
        source.to_string_lossy().into_owned(),
    );

    let runner = Runner::new(config).expect("runner");
    runner
        .run_plan(&mut plan, sink.clone())
        .await
        .expect("trace workflow runs");

    let events = sink.events();
    let engine_events: Vec<&LogEvent> = events
        .iter()
        .filter(|event| engine_name(event).is_some())
        .collect();
    let names: Vec<&str> = engine_events
        .iter()
        .filter_map(|event| engine_name(event))
        .collect();

    for required in [
        "engine_plan_start",
        "engine_plan_complete",
        "engine_matrix_evaluated",
        "engine_matrix_member",
        "engine_expression_evaluated",
        "engine_expression_interpolated",
        "engine_condition_evaluated",
        "engine_job_condition",
        "engine_job_skipped",
        "engine_job_policy",
        "engine_job_mode",
        "engine_job_context",
        "engine_job_start",
        "engine_job_complete",
        "engine_context_env",
        "engine_step_condition",
        "engine_step_skipped",
        "engine_step_env",
        "engine_step_start",
        "engine_step_complete",
        "engine_command",
        "engine_action_resolve",
        "engine_action_cache",
        "engine_action_resolved",
        "engine_action_stage",
        "engine_action_execute",
        "engine_reusable_resolve",
        "engine_reusable_execute",
    ] {
        assert!(
            names.contains(&required),
            "missing {required}; captured names: {names:?}"
        );
    }

    assert!(
        engine_events
            .iter()
            .all(|event| event.level == LogLevel::Debug),
        "engine trace events must be Debug-gated"
    );

    let policy = engine_events
        .iter()
        .find(|event| engine_name(event) == Some("engine_job_policy"))
        .expect("policy event");
    assert_eq!(
        policy.extra.get("tokenSuppressionReason"),
        Some(&Value::String("opaque-permissions".to_owned()))
    );
    assert_eq!(policy.extra.get("tokenExposed"), Some(&Value::Bool(false)));

    let command = engine_events
        .iter()
        .find(|event| engine_name(event) == Some("engine_command"))
        .expect("command event");
    assert_eq!(
        command.extra.get("command"),
        Some(&Value::String("add-mask".to_owned()))
    );
    assert!(
        !command
            .extra
            .values()
            .any(|value| value.to_string().contains("masked-value-123")),
        "engine_command must not include raw command arguments"
    );

    let job_context = engine_events
        .iter()
        .find(|event| engine_name(event) == Some("engine_job_context"))
        .expect("job context event");
    let secret_keys = job_context
        .extra
        .get("secretKeys")
        .and_then(Value::as_array)
        .expect("secretKeys array");
    assert!(
        secret_keys
            .iter()
            .any(|value| value.as_str() == Some("TOP_SECRET")),
        "{secret_keys:?}"
    );

    for event in &engine_events {
        let extra = serde_json::to_string(&event.extra).unwrap_or_default();
        let serialized = format!("{} {}", event.message, extra);
        assert!(
            !serialized.contains("super-secret-token"),
            "token leaked in {event:?}"
        );
        assert!(
            !serialized.contains("top-secret-value"),
            "secret value leaked in {event:?}"
        );
    }
}
