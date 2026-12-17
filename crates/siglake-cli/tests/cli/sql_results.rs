//! A row cap and a scan breaker share HTTP 413, but only the former has rows.
use std::process::Output;
use std::time::Duration;

use axum::{http::StatusCode, routing::post, Json, Router};
use serde_json::{json, Value};

async fn sql(status: StatusCode, body: Value, flags: &[&str]) -> Output {
    let app = Router::new().route(
        "/api/v1/sql",
        post(move || async move { (status, Json(body)) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_siglake"));
    cmd.env_remove("SIGLAKE_TOKEN")
        .env("SIGLAKE_OTEL_DISABLED", "true")
        .env("NO_PROXY", "127.0.0.1")
        .arg("--data-dir")
        .arg(dir.path())
        .args(["sql", "--endpoint", &endpoint, "SELECT n FROM events"])
        .args(flags);
    let output = tokio::time::timeout(Duration::from_secs(30), cmd.output())
        .await
        .unwrap()
        .unwrap();
    server.abort();
    output
}

#[tokio::test]
async fn row_cap_renders_partial_results_but_keeps_the_failure_status() {
    let body = json!({"columns": ["n"], "rows": [{"n": 42}], "row_count": 1,
                      "truncated": true, "max_rows": 1});
    let table = sql(StatusCode::PAYLOAD_TOO_LARGE, body.clone(), &["--quiet"]).await;
    assert!(!table.status.success());
    assert!(String::from_utf8_lossy(&table.stdout)
        .lines()
        .any(|line| line == "42"));
    assert!(String::from_utf8_lossy(&table.stderr).contains("truncated"));

    let raw = sql(
        StatusCode::PAYLOAD_TOO_LARGE,
        body.clone(),
        &["--format", "json"],
    )
    .await;
    assert!(!raw.status.success());
    assert_eq!(serde_json::from_slice::<Value>(&raw.stdout).unwrap(), body);
}

#[tokio::test]
async fn scan_breakers_and_malformed_413s_never_print_a_table() {
    for body in [
        json!({"code": 413, "error": "mid-flight breaker", "stats": {}}),
        json!({"columns": ["n"], "rows": [], "row_count": 1, "truncated": true}),
        json!({"columns": [], "rows": [], "row_count": 0, "truncated": false}),
    ] {
        let result = sql(StatusCode::PAYLOAD_TOO_LARGE, body, &[]).await;
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        assert!(String::from_utf8_lossy(&result.stderr).contains("413"));
    }
}

#[tokio::test]
async fn approximate_counts_are_labelled_even_without_the_stats_footer() {
    let body = json!({"columns": ["n"], "rows": [{"n": 42}], "row_count": 1,
        "approximation": {"reason": "sketch", "error_upper_bound": 3,
                          "not_counted": 17, "counters": 8}});
    let result = sql(StatusCode::OK, body, &["--quiet"]).await;
    assert!(result.status.success());
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(stderr.contains("approximate"));
    assert!(stderr.contains("error_upper_bound=3"));
    assert!(stderr.contains("not_counted=17"));
}
