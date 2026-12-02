/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

use std::collections::HashMap;

use beam_runner_dataflow::{
    ClientError, DataflowApiClient, HttpDataflowClient, JOB_STATE_CANCELLED, JOB_STATE_DONE,
    JOB_STATE_DRAINED, JOB_STATE_FAILED, JOB_STATE_PENDING, JOB_STATE_QUEUED, JOB_STATE_RUNNING,
    JOB_STATE_UNKNOWN, JOB_STATE_UPDATED, JobMessageItem, JobMetricsResponse, JobState,
    MAX_REQUEST_ATTEMPTS, MessageCursor,
};
use beam_runner_dataflow::{
    DataflowEnvironment, DataflowJob, DataflowRunner, SdkOptionsPayload, SdkPipelineOptions,
    UserAgent, Version,
};
use serde_json::json;
use wiremock::matchers::{
    body_partial_json, header, method, path, query_param, query_param_is_missing,
};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[test]
fn test_job_state_predicates() {
    assert!(JobState::parse(JOB_STATE_DONE).is_terminal());
    assert!(JobState::parse(JOB_STATE_FAILED).is_terminal());
    assert!(JobState::parse(JOB_STATE_CANCELLED).is_terminal());
    assert!(JobState::parse(JOB_STATE_UPDATED).is_terminal());
    assert!(JobState::parse(JOB_STATE_DRAINED).is_terminal());

    assert!(!JobState::parse(JOB_STATE_RUNNING).is_terminal());
    assert!(!JobState::parse(JOB_STATE_PENDING).is_terminal());
    assert!(!JobState::parse(JOB_STATE_QUEUED).is_terminal());
    assert!(!JobState::parse(JOB_STATE_UNKNOWN).is_terminal());

    assert!(JobState::parse(JOB_STATE_DONE).is_successful());
    assert!(JobState::parse(JOB_STATE_DRAINED).is_successful());
    assert!(!JobState::parse(JOB_STATE_FAILED).is_successful());
    assert!(!JobState::parse(JOB_STATE_CANCELLED).is_successful());
    assert!(!JobState::parse(JOB_STATE_RUNNING).is_successful());
}

#[tokio::test]
async fn test_http_dataflow_client_live_mock_server() {
    const JOBS: &str = "/v1b3/projects/test-proj/locations/us-central1/jobs";
    const AUTH: &str = "Bearer mock-token-xyz";

    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path(JOBS))
        .and(header("authorization", AUTH))
        .and(header("content-type", "application/json"))
        .and(body_partial_json(
            json!({"projectId": "test-proj", "name": "http-job"}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "job-http-1", "name": "http-job", "currentState": "JOB_STATE_RUNNING"
        })))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path(format!("{JOBS}/job-http-1")))
        .and(header("authorization", AUTH))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "job-http-1", "name": "http-job", "currentState": "JOB_STATE_DONE"
        })))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path(format!("{JOBS}/job-http-1/messages")))
        .and(query_param("startTime", "2026-09-23T00:00:00Z"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobMessages": [{"id": "msg-1", "messageText": "message from http mock"}]
        })))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path(format!("{JOBS}/job-http-1/messages")))
        .and(query_param_is_missing("startTime"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobMessages": [{"id": "msg-2", "messageText": "message without start time"}]
        })))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path(format!("{JOBS}/not-found")))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({"error": "Job not found"})))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path(format!("{JOBS}/invalid-json")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw("not-a-valid-json-response", "application/json"),
        )
        .expect(1)
        .mount(&server)
        .await;

    let client = HttpDataflowClient::new()
        .with_endpoint(server.uri())
        .with_token("mock-token-xyz");

    let debug_str = format!("{client:?}");
    assert!(debug_str.contains("HttpDataflowClient"));
    assert!(debug_str.contains("has_custom_token: true"));

    let job = DataflowJob {
        project_id: "test-proj".to_string(),
        name: "http-job".to_string(),
        job_type: "JOB_TYPE_BATCH".to_string(),
        steps: Vec::new(),
        labels: HashMap::new(),
        environment: DataflowEnvironment {
            user_agent: UserAgent {
                name: "test".to_string(),
                version: "1.0".to_string(),
            },
            version: Version {
                job_type: "FNAPI_BATCH".to_string(),
                major: "6".to_string(),
            },
            temp_storage_prefix: "gs://test/temp".to_string(),
            experiments: vec!["use_runner_v2".to_string()],
            service_account_email: None,
            service_options: Vec::new(),
            sdk_pipeline_options: SdkPipelineOptions {
                options: SdkOptionsPayload {
                    pipeline_url: "gs://test/staging/model".to_string(),
                    pipeline_proto_hash: "hash".to_string(),
                    region: "us-central1".to_string(),
                    temp_location: "gs://test/temp".to_string(),
                    experiments: vec!["use_runner_v2".to_string()],
                    additional_options: HashMap::new(),
                },
                display_data: Vec::new(),
            },
            worker_pools: Vec::new(),
        },
        client_request_id: None,
    };

    let created = client
        .create_job("test-proj", "us-central1", &job)
        .await
        .unwrap();
    assert_eq!(created.id, "job-http-1");
    assert_eq!(created.current_state, "JOB_STATE_RUNNING");

    let fetched = client
        .get_job("test-proj", "us-central1", "job-http-1")
        .await
        .unwrap();
    assert_eq!(fetched.id, "job-http-1");
    assert_eq!(fetched.current_state, "JOB_STATE_DONE");

    let msgs = client
        .list_messages(
            "test-proj",
            "us-central1",
            "job-http-1",
            Some("2026-09-23T00:00:00Z"),
            None,
        )
        .await
        .unwrap();
    assert_eq!(msgs.job_messages.len(), 1);
    assert_eq!(
        msgs.job_messages[0].message_text.as_deref(),
        Some("message from http mock")
    );

    let msgs_no_time = client
        .list_messages("test-proj", "us-central1", "job-http-1", None, None)
        .await
        .unwrap();
    assert_eq!(msgs_no_time.job_messages.len(), 1);
    assert_eq!(
        msgs_no_time.job_messages[0].message_text.as_deref(),
        Some("message without start time")
    );

    let err_404 = client
        .get_job("test-proj", "us-central1", "not-found")
        .await
        .unwrap_err();
    match err_404 {
        ClientError::Api { status, .. } => assert_eq!(status, 404),
        other => panic!("expected ClientError::Api, got {other:?}"),
    }

    let err_json = client
        .get_job("test-proj", "us-central1", "invalid-json")
        .await
        .unwrap_err();
    assert!(
        matches!(err_json, ClientError::Json(_)),
        "expected ClientError::Json, got {err_json:?}"
    );

    let default_client = HttpDataflowClient::default();
    let debug_default = format!("{default_client:?}");
    assert!(debug_default.contains("HttpDataflowClient"));
}

/// A runner with `--dataflow_endpoint` uses the Application Default Credentials there.
#[tokio::test]
async fn a_custom_endpoint_keeps_the_default_credentials() {
    let client = DataflowRunner::new()
        .resolve_dataflow_client(Some("http://localhost:1/"))
        .await;

    let debug = format!("{client:?}");
    assert!(
        debug.contains("endpoint: \"http://localhost:1\""),
        "{debug}"
    );
    assert!(debug.contains("has_credentials: true"), "{debug}");
}

#[tokio::test]
async fn list_messages_sends_the_page_token_and_returns_the_next_one() {
    const MESSAGES: &str = "/v1b3/projects/p/locations/r/jobs/j/messages";
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(MESSAGES))
        .and(query_param("startTime", "2026-09-23T00:00:00Z"))
        .and(query_param("pageToken", "tok/+= 1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobMessages": [{"id": "msg-3", "messageText": "second page"}],
            "nextPageToken": "third"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let client = HttpDataflowClient::new()
        .with_endpoint(server.uri())
        .with_token("token");

    let page = client
        .list_messages(
            "p",
            "r",
            "j",
            Some("2026-09-23T00:00:00Z"),
            Some("tok/+= 1"),
        )
        .await
        .unwrap();

    assert_eq!(
        page.job_messages[0].message_text.as_deref(),
        Some("second page")
    );
    assert_eq!(page.next_page_token.as_deref(), Some("third"));
}

fn message(id: Option<&str>, time: Option<&str>, text: &str) -> JobMessageItem {
    JobMessageItem {
        id: id.map(str::to_string),
        time: time.map(str::to_string),
        message_text: Some(text.to_string()),
        message_importance: None,
    }
}

fn texts(messages: &[JobMessageItem]) -> Vec<&str> {
    messages
        .iter()
        .filter_map(|m| m.message_text.as_deref())
        .collect()
}

#[test]
fn test_message_cursor_skips_messages_repeated_by_inclusive_start_time() {
    let mut cursor = MessageCursor::default();
    let first = cursor.advance(vec![
        message(Some("1"), Some("t1"), "a"),
        message(Some("2"), Some("t2"), "b"),
    ]);
    assert_eq!(texts(&first), ["a", "b"]);
    assert_eq!(cursor.start_time(), Some("t2"));

    // The API returns the message at t2 again, since startTime=t2 is inclusive.
    let second = cursor.advance(vec![
        message(Some("2"), Some("t2"), "b"),
        message(Some("3"), Some("t3"), "c"),
    ]);
    assert_eq!(texts(&second), ["c"]);
    assert_eq!(cursor.start_time(), Some("t3"));

    let third = cursor.advance(vec![message(Some("3"), Some("t3"), "c")]);
    assert!(third.is_empty());
    assert_eq!(cursor.start_time(), Some("t3"));
}

#[test]
fn test_message_cursor_keeps_new_messages_sharing_the_boundary_time() {
    let mut cursor = MessageCursor::default();
    let _ = cursor.advance(vec![message(Some("1"), Some("t1"), "a")]);
    let new = cursor.advance(vec![
        message(Some("1"), Some("t1"), "a"),
        message(Some("2"), Some("t1"), "b"),
    ]);
    assert_eq!(texts(&new), ["b"]);

    // Both ids at t1 are now remembered.
    let again = cursor.advance(vec![
        message(Some("1"), Some("t1"), "a"),
        message(Some("2"), Some("t1"), "b"),
    ]);
    assert!(again.is_empty());
}

#[test]
fn test_message_cursor_treats_unidentified_messages_as_new() {
    let mut cursor = MessageCursor::default();
    let _ = cursor.advance(vec![message(None, Some("t1"), "a")]);
    let again = cursor.advance(vec![message(None, Some("t1"), "a")]);
    assert_eq!(texts(&again), ["a"]);
}

#[test]
fn test_message_cursor_ignores_untimed_messages_for_position() {
    let mut cursor = MessageCursor::default();
    let new = cursor.advance(vec![
        message(Some("1"), Some("t1"), "a"),
        message(Some("2"), None, "b"),
    ]);
    assert_eq!(texts(&new), ["a", "b"]);
    assert_eq!(cursor.start_time(), Some("t1"));
}

#[test]
fn test_message_cursor_advances_monotonically_and_dedups_out_of_order_messages() {
    let mut cursor = MessageCursor::default();
    let first = cursor.advance(vec![
        message(Some("2"), Some("2026-09-23T00:00:05.000Z"), "later"),
        message(Some("1"), Some("2026-09-23T00:00:02.000Z"), "earlier"),
    ]);
    assert_eq!(texts(&first), ["later", "earlier"]);
    assert_eq!(cursor.start_time(), Some("2026-09-23T00:00:05.000Z"));

    // Out-of-order messages from the earlier timestamp do not repeat on the next poll.
    let second = cursor.advance(vec![
        message(Some("1"), Some("2026-09-23T00:00:02.000Z"), "earlier"),
        message(Some("2"), Some("2026-09-23T00:00:05.000Z"), "later"),
        message(Some("3"), Some("2026-09-23T00:00:05.2Z"), "newest"),
    ]);
    assert_eq!(texts(&second), ["newest"]);
    assert_eq!(cursor.start_time(), Some("2026-09-23T00:00:05.2Z"));

    // A later lexical string with an earlier UTC instant does not move `start_time`.
    let third = cursor.advance(vec![message(
        Some("4"),
        Some("2026-09-23T02:00:04+02:00"),
        "offset-earlier",
    )]);
    assert_eq!(texts(&third), ["offset-earlier"]);
    assert_eq!(cursor.start_time(), Some("2026-09-23T00:00:05.2Z"));
}

#[test]
fn test_message_cursor_bounds_seen_ids() {
    let batch: Vec<JobMessageItem> = (0..1100)
        .map(|i| {
            let id = i.to_string();
            message(Some(&id), Some("2026-09-23T00:00:00Z"), "m")
        })
        .collect();
    let mut cursor = MessageCursor::default();
    let seen = cursor.advance(batch);
    assert_eq!(seen.len(), 1100);

    // Recent IDs remain suppressed while evicted oldest IDs are no longer held.
    let after = cursor.advance(vec![
        message(Some("1099"), Some("2026-09-23T00:00:00Z"), "recent"),
        message(Some("0"), Some("2026-09-23T00:00:00Z"), "oldest"),
    ]);
    assert_eq!(texts(&after), ["oldest"]);
}

/// A user metric update named `name`, reported in `context`, carrying one of `scalar` or
/// `distribution`.
fn metric_update(
    name: &str,
    context: &[(&str, &str)],
    scalar: Option<serde_json::Value>,
    distribution: Option<serde_json::Value>,
) -> beam_runner_dataflow::MetricUpdateItem {
    beam_runner_dataflow::MetricUpdateItem {
        name: Some(beam_runner_dataflow::MetricStructuredName {
            origin: Some("user".to_string()),
            name: name.to_string(),
            context: context
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
        }),
        scalar,
        distribution,
        gauge: None,
        set: None,
        bounded_trie: None,
        update_time: None,
    }
}

/// A user counter update named `name`, reported in `context`, with value `value`.
fn scalar_metric(
    name: &str,
    context: &[(&str, &str)],
    value: i64,
) -> beam_runner_dataflow::MetricUpdateItem {
    metric_update(name, context, Some(serde_json::json!(value)), None)
}

#[test]
fn test_job_metrics_response_to_metric_results() {
    let response = JobMetricsResponse {
        metrics: vec![
            scalar_metric(
                "PAssertSuccess/PAssert",
                &[
                    ("namespace", "PAssert"),
                    ("step", "PAssert/Check"),
                    ("tentative", "true"),
                ],
                1,
            ),
            scalar_metric(
                "PAssertSuccess/PAssert",
                &[("namespace", "PAssert"), ("step", "PAssert/Check")],
                1,
            ),
            metric_update(
                "my_dist",
                &[("namespace", "custom"), ("step", "DoFnStep")],
                None,
                Some(json!({
                    "count": 5,
                    "sum": 150,
                    "min": 10,
                    "max": 50
                })),
            ),
        ],
        metric_time: None,
    };

    let metric_results = response.to_metric_results();
    assert_eq!(
        metric_results.counter("PAssert", "PAssertSuccess/PAssert"),
        Some(1)
    );
    let dist = metric_results.distribution("custom", "my_dist").unwrap();
    assert_eq!(dist.count, 5);
    assert_eq!(dist.sum, 150);
    assert_eq!(dist.min, 10);
    assert_eq!(dist.max, 50);
}

const RETRY_JOBS: &str = "/v1b3/projects/p/locations/r/jobs";

/// A job response with `id` in the running state.
fn running_job(id: &str) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .set_body_json(json!({"id": id, "name": "n", "currentState": "JOB_STATE_RUNNING"}))
}

#[tokio::test]
async fn a_busy_api_gets_the_request_again() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(format!("{RETRY_JOBS}/j")))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .with_priority(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("{RETRY_JOBS}/j")))
        .respond_with(running_job("j"))
        .expect(1)
        .mount(&server)
        .await;

    let client = HttpDataflowClient::new()
        .with_endpoint(server.uri())
        .without_credentials();
    let job = client.get_job("p", "r", "j").await.unwrap();
    assert_eq!(job.current_state, "JOB_STATE_RUNNING");
}

#[tokio::test]
async fn a_state_change_accepts_an_answer_without_the_job() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(format!("{RETRY_JOBS}/j")))
        .and(body_partial_json(
            json!({"requestedState": "JOB_STATE_DRAINED"}),
        ))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"currentState": "JOB_STATE_RUNNING"})),
        )
        .expect(1)
        .mount(&server)
        .await;

    let client = HttpDataflowClient::new()
        .with_endpoint(server.uri())
        .without_credentials();
    client
        .update_job("p", "r", "j", JobState::Drained)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_retried_create_sends_the_same_request_id() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(RETRY_JOBS))
        .respond_with(ResponseTemplate::new(500))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(RETRY_JOBS))
        .respond_with(running_job("created"))
        .mount(&server)
        .await;

    let client = HttpDataflowClient::new()
        .with_endpoint(server.uri())
        .without_credentials();
    let job: DataflowJob = serde_json::from_value(json!({
        "projectId": "p", "name": "n", "type": "JOB_TYPE_BATCH", "steps": [],
        "clientRequestId": "request-1",
        "environment": {
            "userAgent": {"name": "t", "version": "1"},
            "version": {"job_type": "FNAPI_BATCH", "major": "6"},
            "tempStoragePrefix": "gs://b/t", "experiments": [],
            "sdkPipelineOptions": {"options": {
                "pipelineUrl": "gs://b/m", "pipelineProtoHash": "h", "region": "r",
                "tempLocation": "gs://b/t", "experiments": []
            }},
            "workerPools": []
        }
    }))
    .unwrap();
    assert_eq!(
        client.create_job("p", "r", &job).await.unwrap().id,
        "created"
    );

    let requests = server.received_requests().await.unwrap();
    let ids: Vec<serde_json::Value> = requests
        .iter()
        .map(|request| request.body_json::<serde_json::Value>().unwrap()["clientRequestId"].clone())
        .collect();
    assert_eq!(ids, [json!("request-1"), json!("request-1")]);
}

#[tokio::test]
async fn a_client_error_is_not_sent_again() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(403))
        .expect(1)
        .mount(&server)
        .await;

    let client = HttpDataflowClient::new()
        .with_endpoint(server.uri())
        .without_credentials();
    let error = client.get_job("p", "r", "j").await.unwrap_err();
    assert!(
        matches!(error, ClientError::Api { status: 403, .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_request_stops_after_the_last_attempt() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(503))
        .expect(u64::from(MAX_REQUEST_ATTEMPTS))
        .mount(&server)
        .await;

    let client = HttpDataflowClient::new()
        .with_endpoint(server.uri())
        .without_credentials();
    let error = client.get_job("p", "r", "j").await.unwrap_err();
    assert!(
        matches!(error, ClientError::Api { status: 503, .. }),
        "{error:?}"
    );
}
