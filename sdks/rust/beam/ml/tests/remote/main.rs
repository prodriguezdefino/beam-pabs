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

//! Integration tests for [`RemoteModelHandler`] and [`GeminiAdapter`] using `wiremock` and Prism runner.

use std::sync::Arc;
use std::time::{Duration, Instant};

use beam::coders::VarIntCoder;
use beam::internals::{MetricsContainer, MetricsScope, process_wide_container};
use beam::metrics::{
    HistogramValue, LABEL_METHOD, LABEL_PTRANSFORM, LABEL_RESOURCE, LABEL_SERVICE, LABEL_STATUS,
    MetricResults, RETRY_WAIT_COUNTER_NAME, THROTTLE_TIME_COUNTER_NAME, THROTTLE_TIME_NAMESPACE,
    URN_API_REQUEST_COUNT, URN_API_REQUEST_LATENCIES,
};
use beam::options::Secret;
use beam::prelude::*;
use beam_ml::METRICS;
use beam_ml::remote::{
    GeminiAdapter, GeminiEndpoint, GenerationConfig, LLMResponse, PromptRequest, RemoteAuth,
    RemoteConfig, RemoteInferenceError, RemoteModelHandler, ThinkingConfig,
};
use beam_ml::{BatchBounds, ModelHandler, PredictionResult, RunInference};
use beam_testing::{TestPipeline, passert};
use wiremock::matchers::{body_json, body_partial_json, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const MODEL: &str = "gemini-2.5-flash";
const GENERATE_PATH: &str = "/generateContent";

fn text_response(parts: &serde_json::Value, total_tokens: usize) -> serde_json::Value {
    serde_json::json!({
        "candidates": [
            {
                "content": { "parts": parts, "role": "model" },
                "finishReason": "STOP"
            }
        ],
        "usageMetadata": { "totalTokenCount": total_tokens }
    })
}

fn prompt(request_id: &str, prompt: &str) -> PromptRequest {
    PromptRequest {
        request_id: request_id.to_string(),
        prompt: prompt.to_string(),
    }
}

fn user_turn(prompt: &str) -> serde_json::Value {
    serde_json::json!({ "contents": [ { "role": "user", "parts": [ { "text": prompt } ] } ] })
}

fn mock_adapter(server: &MockServer) -> GeminiAdapter {
    GeminiAdapter::new(
        MODEL,
        &GeminiEndpoint::Url(format!("{}{GENERATE_PATH}", server.uri())),
    )
}

fn fast_config() -> RemoteConfig {
    RemoteConfig::default()
        .with_auth(RemoteAuth::None)
        .with_timeout(Duration::from_secs(5))
        .with_initial_retry_backoff(Duration::from_millis(20))
}

/// Runs `batch` as one `run_inference` call, outside a pipeline, so the batch composition
/// is exact.
fn run_batch(
    handler: &RemoteModelHandler<PromptRequest, LLMResponse, GeminiAdapter>,
    batch: &[PromptRequest],
) -> Result<Vec<LLMResponse>> {
    let model = handler.load_model()?;
    let batch = batch.to_vec();
    handler.run_inference(&batch, &model, None)
}

#[test]
fn test_gemini_endpoint_urls() {
    let cases = [
        (
            GeminiEndpoint::VertexAi {
                project: "my-project".into(),
                location: "us-central1".into(),
            },
            "https://us-central1-aiplatform.googleapis.com/v1/projects/my-project/locations/\
             us-central1/publishers/google/models/gemini-2.5-flash:generateContent",
        ),
        (
            GeminiEndpoint::VertexAi {
                project: "my-project".into(),
                location: "global".into(),
            },
            "https://aiplatform.googleapis.com/v1/projects/my-project/locations/global/\
             publishers/google/models/gemini-2.5-flash:generateContent",
        ),
        (
            GeminiEndpoint::DeveloperApi,
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:\
             generateContent",
        ),
        (
            GeminiEndpoint::Url("http://localhost:1/x".into()),
            "http://localhost:1/x",
        ),
    ];
    for (endpoint, expected) in cases {
        assert_eq!(
            endpoint.generate_content_url(MODEL),
            expected,
            "{endpoint:?}"
        );
    }
}

#[test]
fn test_retryable_errors() {
    let cases = [
        (
            RemoteInferenceError::RateLimitExceeded {
                retry_after_ms: None,
            },
            true,
        ),
        (RemoteInferenceError::Timeout("t".into()), true),
        (RemoteInferenceError::Network("n".into()), true),
        (
            RemoteInferenceError::Http {
                status: 503,
                message: String::new(),
            },
            true,
        ),
        (
            RemoteInferenceError::Http {
                status: 400,
                message: String::new(),
            },
            false,
        ),
        (RemoteInferenceError::Adapter("a".into()), false),
        (RemoteInferenceError::Serialization("s".into()), false),
    ];
    for (error, retryable) in cases {
        assert_eq!(error.is_retryable(), retryable, "{error:?}");
    }
}

#[tokio::test]
async fn test_remote_gemini_inference_success() {
    let mock_server = MockServer::start().await;

    let response_json = text_response(
        &serde_json::json!([
            { "text": "Apache Beam is an advanced unified data processing framework." }
        ]),
        42,
    );

    // The key is referenced as a file secret and must reach the endpoint resolved.
    let key_file =
        std::env::temp_dir().join(format!("beam_remote_test_key_{}", std::process::id()));
    std::fs::write(&key_file, "test-gemini-key\n").expect("key file is writable");
    let api_key: Secret = format!("file:{}", key_file.display())
        .parse()
        .expect("valid secret reference");

    Mock::given(method("POST"))
        .and(path("/v1beta/models/gemini-2.5-flash:generateContent"))
        .and(header("x-goog-api-key", "test-gemini-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(response_json))
        .expect(2)
        .mount(&mock_server)
        .await;

    let config = RemoteConfig::default()
        .with_auth(RemoteAuth::ApiKey(api_key))
        .with_timeout(Duration::from_secs(5))
        .with_initial_retry_backoff(Duration::from_millis(20));
    let adapter = GeminiAdapter::new(
        MODEL,
        &GeminiEndpoint::Url(format!(
            "{}/v1beta/models/gemini-2.5-flash:generateContent",
            mock_server.uri()
        )),
    );
    let handler = RemoteModelHandler::new(config, adapter);

    let p = TestPipeline::new();
    let requests = vec![
        prompt("req_1", "What is Apache Beam?"),
        prompt("req_2", "Explain Rust SDK."),
    ];

    let inputs = p.apply("Inputs", Create::new(requests));
    let predictions = inputs.apply("GeminiInference", RunInference::new(handler));

    passert::that("AssertPredictions", &predictions)
        .has_count(2)
        .satisfies(|results: &[PredictionResult<PromptRequest, LLMResponse>]| {
            if results.len() != 2 {
                return Err(format!("Expected 2 predictions, got {}", results.len()).into());
            }

            for res in results {
                if res.output.token_count != 42 {
                    return Err(
                        format!("Expected 42 tokens, got {}", res.output.token_count).into(),
                    );
                }
                if !res.output.response_text.contains("Apache Beam") {
                    return Err(
                        format!("Unexpected response text: {}", res.output.response_text).into(),
                    );
                }
            }
            Ok(())
        });

    p.run().await.expect("pipeline should succeed");
}

#[tokio::test]
async fn test_remote_gemini_inference_retry_on_rate_limit() {
    let mock_server = MockServer::start().await;

    let success_json = text_response(
        &serde_json::json!([{ "text": "Success after backoff retry." }]),
        10,
    );

    // First request returns 429 Too Many Requests
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(ResponseTemplate::new(429))
        .up_to_n_times(1)
        .mount(&mock_server)
        .await;

    // The next request succeeds
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(success_json))
        .mount(&mock_server)
        .await;

    let config = fast_config().with_max_retries(3);
    let handler = RemoteModelHandler::new(config, mock_adapter(&mock_server));

    let p = TestPipeline::new();
    let requests = vec![prompt("retry_req", "Will this retry?")];

    let inputs = p.apply("Inputs", Create::new(requests));
    let predictions = inputs.apply("GeminiRetryInference", RunInference::new(handler));

    passert::that("AssertPredictions", &predictions)
        .has_count(1)
        .satisfies(|results: &[PredictionResult<PromptRequest, LLMResponse>]| {
            let first = results.first().ok_or("Empty results")?;
            if first.output.response_text != "Success after backoff retry." {
                return Err(format!("Unexpected text: {}", first.output.response_text).into());
            }
            Ok(())
        });

    p.run().await.expect("pipeline should succeed with retry");
}

/// A throttled request is retried alone: the other requests of its batch are sent once.
#[tokio::test(flavor = "multi_thread")]
async fn test_retry_resends_only_the_failed_request() {
    let mock_server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .and(body_partial_json(user_turn("throttled")))
        .respond_with(ResponseTemplate::new(429))
        .up_to_n_times(2)
        .expect(2)
        .with_priority(1)
        .mount(&mock_server)
        .await;

    let texts = ["throttled", "steady_a", "steady_b"];
    for text in texts {
        Mock::given(method("POST"))
            .and(path(GENERATE_PATH))
            .and(body_partial_json(user_turn(text)))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(text_response(&serde_json::json!([{ "text": text }]), 1)),
            )
            .expect(1)
            .with_priority(2)
            .mount(&mock_server)
            .await;
    }

    let handler = RemoteModelHandler::new(
        fast_config().with_max_retries(3),
        mock_adapter(&mock_server),
    );
    let batch: Vec<_> = texts.iter().map(|text| prompt(text, text)).collect();

    let responses = run_batch(&handler, &batch).expect("every request eventually succeeds");
    let answers: Vec<_> = responses.iter().map(|r| r.response_text.as_str()).collect();
    assert_eq!(answers, texts);
    mock_server.verify().await;
}

/// A request that stays throttled fails the batch once its own retries run out.
#[tokio::test(flavor = "multi_thread")]
async fn test_retries_exhausted_per_request() {
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(ResponseTemplate::new(503).set_body_string("overloaded"))
        .expect(3)
        .mount(&mock_server)
        .await;

    let handler = RemoteModelHandler::new(
        fast_config().with_max_retries(2),
        mock_adapter(&mock_server),
    );
    let err = run_batch(&handler, &[prompt("r", "down")]).expect_err("server stays down");
    assert!(err.to_string().contains("503"), "{err}");
    mock_server.verify().await;
}

/// Every request of a batch takes its own concurrency permit.
#[tokio::test(flavor = "multi_thread")]
async fn test_concurrency_permit_per_request() {
    const DELAY: Duration = Duration::from_millis(300);
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(DELAY)
                .set_body_json(text_response(&serde_json::json!([{ "text": "ok" }]), 1)),
        )
        .mount(&mock_server)
        .await;

    let batch: Vec<_> = (0..3).map(|i| prompt(&i.to_string(), "p")).collect();
    let cases = [(1, DELAY * 3, None), (3, DELAY, Some(DELAY * 2))];
    for (permits, at_least, below) in cases {
        let handler = RemoteModelHandler::new(
            fast_config().with_max_concurrent_requests(permits),
            mock_adapter(&mock_server),
        );
        let start = Instant::now();
        run_batch(&handler, &batch).expect("batch succeeds");
        let elapsed = start.elapsed();
        assert!(
            elapsed >= at_least,
            "{permits} permits: {elapsed:?} < {at_least:?}"
        );
        if let Some(below) = below {
            assert!(
                elapsed < below,
                "{permits} permits: {elapsed:?} >= {below:?}"
            );
        }
    }
}

/// The response text joins every non-thought text part of the first candidate.
#[tokio::test(flavor = "multi_thread")]
async fn test_response_parts_are_joined() {
    let mock_server = MockServer::start().await;
    let parts = serde_json::json!([
        { "text": "internal reasoning", "thought": true },
        { "text": "Hello, " },
        { "inlineData": { "mimeType": "image/png", "data": "" } },
        { "text": "world." }
    ]);
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(text_response(&parts, 7)))
        .mount(&mock_server)
        .await;

    let handler = RemoteModelHandler::new(fast_config(), mock_adapter(&mock_server));
    let responses = run_batch(&handler, &[prompt("r", "greet")]).expect("request succeeds");
    assert_eq!(
        responses,
        [LLMResponse {
            request_id: "r".into(),
            response_text: "Hello, world.".into(),
            token_count: 7,
        }]
    );
}

/// A response without text is an error, not an empty prediction.
#[tokio::test(flavor = "multi_thread")]
async fn test_response_without_text_fails() {
    let mock_server = MockServer::start().await;
    let body = serde_json::json!({
        "candidates": [ { "content": { "role": "model" }, "finishReason": "MAX_TOKENS" } ]
    });
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .expect(1)
        .mount(&mock_server)
        .await;

    let handler = RemoteModelHandler::new(fast_config(), mock_adapter(&mock_server));
    let err = run_batch(&handler, &[prompt("r", "p")]).expect_err("no text");
    assert!(err.to_string().contains("MAX_TOKENS"), "{err}");
    mock_server.verify().await;
}

/// The request is the prompt as one user turn plus the configured `generationConfig`,
/// which is left out when nothing is set.
#[tokio::test(flavor = "multi_thread")]
async fn test_request_body_shape() {
    let parity = GenerationConfig {
        temperature: Some(0.0),
        max_output_tokens: Some(256),
        thinking_config: Some(ThinkingConfig { thinking_budget: 0 }),
    };
    let cases = [
        (GenerationConfig::default(), user_turn("Say hi")),
        (
            parity,
            serde_json::json!({
                "contents": [ { "role": "user", "parts": [ { "text": "Say hi" } ] } ],
                "generationConfig": {
                    "temperature": 0.0,
                    "maxOutputTokens": 256,
                    "thinkingConfig": { "thinkingBudget": 0 }
                }
            }),
        ),
    ];

    for (generation_config, expected_body) in cases {
        let mock_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(GENERATE_PATH))
            .and(body_json(&expected_body))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(text_response(&serde_json::json!([{ "text": "hi" }]), 3)),
            )
            .expect(1)
            .mount(&mock_server)
            .await;

        let adapter = mock_adapter(&mock_server).with_generation_config(generation_config);
        let handler = RemoteModelHandler::new(fast_config().with_max_retries(0), adapter);
        run_batch(&handler, &[prompt("r", "Say hi")]).expect("body matches");
        mock_server.verify().await;
    }
}

#[tokio::test]
async fn test_remote_gemini_dead_letter_queue_on_permanent_error() {
    let mock_server = MockServer::start().await;

    let error_json = serde_json::json!({
        "error": {
            "code": 400,
            "message": "Invalid prompt syntax or safety block.",
            "status": "INVALID_ARGUMENT"
        }
    });

    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(ResponseTemplate::new(400).set_body_json(error_json))
        .mount(&mock_server)
        .await;

    let config = fast_config()
        .with_max_retries(1)
        .with_batch_bounds(BatchBounds::new(1, 1));
    let handler = RemoteModelHandler::new(config, mock_adapter(&mock_server));

    let p = TestPipeline::new();
    let requests = vec![prompt("bad_req", "Blocked content")];

    let inputs = p.apply("Inputs", Create::new(requests));
    let multi_output = inputs.apply(
        "GeminiDlqInference",
        RunInference::new(handler).with_failures(),
    );

    let main_output = multi_output.output;
    let dlq_output = multi_output.failures;

    // Main output should be empty because request failed
    passert::that("AssertMainOutput", &main_output).empty();

    // DLQ output should contain the failed request and error message
    passert::that("AssertDlqOutput", &dlq_output)
        .has_count(1)
        .satisfies(|failures: &[Failure<PromptRequest>]| {
            let fail = failures.first().ok_or("Empty DLQ")?;
            if fail.input.request_id != "bad_req" {
                return Err(format!("Unexpected request ID: {}", fail.input.request_id).into());
            }
            if !fail.error.contains("Invalid prompt syntax") {
                return Err(format!("Unexpected error message: {}", fail.error).into());
            }
            Ok(())
        });

    p.run().await.expect("pipeline with DLQ should succeed");
}

/// Runs `batch` on its own thread, failing the test if it does not finish within `limit`.
fn run_batch_within(
    handler: &RemoteModelHandler<PromptRequest, LLMResponse, GeminiAdapter>,
    batch: Vec<PromptRequest>,
    limit: Duration,
) -> std::result::Result<Vec<LLMResponse>, String> {
    let handler = handler.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(run_batch(&handler, &batch).map_err(|e| e.to_string()));
    });
    rx.recv_timeout(limit)
        .expect("run_inference did not finish in time")
}

fn file_secret(name: &str, value: &str) -> Secret {
    let path = std::env::temp_dir().join(format!("beam_remote_{name}_{}", std::process::id()));
    std::fs::write(&path, value).expect("secret file is writable");
    format!("file:{}", path.display())
        .parse()
        .expect("valid secret reference")
}

#[test]
fn test_remote_config_defaults() {
    let config = RemoteConfig::default();
    assert_eq!(config.auth, RemoteAuth::ApplicationDefault);
    assert_eq!(config.timeout, Duration::from_secs(60));
    assert_eq!(config.max_retries, 5);
    assert_eq!(config.initial_retry_backoff, Duration::from_secs(5));
    assert_eq!(config.max_retry_backoff, Duration::from_secs(60));
    assert_eq!(config.max_concurrent_requests, 64);
    assert_eq!(
        config.batch_bounds,
        BatchBounds::new(1, 16).with_duration(Duration::from_millis(50))
    );
}

#[test]
fn test_remote_config_builders() {
    let bounds = BatchBounds::new(2, 3).with_duration(Duration::from_millis(9));
    let config = RemoteConfig::default()
        .with_auth(RemoteAuth::None)
        .with_timeout(Duration::from_millis(1234))
        .with_max_retries(7)
        .with_initial_retry_backoff(Duration::from_millis(11))
        .with_max_retry_backoff(Duration::from_millis(13))
        .with_max_concurrent_requests(5)
        .with_batch_bounds(bounds);
    assert_eq!(config.auth, RemoteAuth::None);
    assert_eq!(config.timeout, Duration::from_millis(1234));
    assert_eq!(config.max_retries, 7);
    assert_eq!(config.initial_retry_backoff, Duration::from_millis(11));
    assert_eq!(config.max_retry_backoff, Duration::from_millis(13));
    assert_eq!(config.max_concurrent_requests, 5);
    assert_eq!(config.batch_bounds, bounds);
}

/// A limit of 0 requests gives no permit to a request, so the model does not load.
#[test]
fn test_zero_concurrent_requests_fails_load_model() {
    let handler: RemoteModelHandler<PromptRequest, LLMResponse, GeminiAdapter> =
        RemoteModelHandler::new(
            fast_config().with_max_concurrent_requests(0),
            GeminiAdapter::new(MODEL, &GeminiEndpoint::DeveloperApi),
        );
    let error = handler.load_model().err().expect("the limit is not valid");
    assert!(
        error.to_string().contains("max_concurrent_requests"),
        "{error}"
    );
}

#[test]
fn test_handler_reports_config_bounds_and_model_id() {
    let bounds = BatchBounds::new(4, 8);
    let handler: RemoteModelHandler<PromptRequest, LLMResponse, GeminiAdapter> =
        RemoteModelHandler::new(
            RemoteConfig::default().with_batch_bounds(bounds),
            GeminiAdapter::new(MODEL, &GeminiEndpoint::DeveloperApi),
        );
    assert_eq!(handler.get_batch_bounds(), bounds);
    assert_eq!(
        handler.model_id().as_deref(),
        Some(
            GeminiEndpoint::DeveloperApi
                .generate_content_url(MODEL)
                .as_str()
        )
    );
    let named = handler.with_model_id("gemini-prod");
    assert_eq!(named.model_id(), Some("gemini-prod".to_string()));
}

#[test]
fn test_retry_after() {
    let cases = [
        (
            RemoteInferenceError::RateLimitExceeded {
                retry_after_ms: Some(1500),
            },
            Some(Duration::from_millis(1500)),
        ),
        (
            RemoteInferenceError::RateLimitExceeded {
                retry_after_ms: None,
            },
            None,
        ),
        (RemoteInferenceError::Timeout("t".into()), None),
    ];
    for (error, expected) in cases {
        assert_eq!(error.retry_after(), expected, "{error:?}");
    }
}

fn runner_thread() -> std::thread::ThreadId {
    beam_ml::remote::block_on_remote(async { Ok(std::thread::current().id()) })
        .expect("block_on_remote")
}

/// Outside any runtime the future is driven on the calling thread.
#[test]
fn test_block_on_remote_without_runtime_runs_inline() {
    assert_eq!(runner_thread(), std::thread::current().id());
}

/// Concurrent tasks on a multi-thread runtime complete `block_on_remote` without panicking.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_block_on_remote_succeeds_in_multi_thread_runtime() {
    let handles: Vec<_> = (0..8usize)
        .map(|i| {
            tokio::spawn(async move {
                beam_ml::remote::block_on_remote(async move {
                    tokio::task::yield_now().await;
                    Ok(i * 2)
                })
                .expect("block_on_remote")
            })
        })
        .collect();
    let mut results = Vec::with_capacity(handles.len());
    for handle in handles {
        results.push(handle.await.expect("join"));
    }
    assert_eq!(results, vec![0, 2, 4, 6, 8, 10, 12, 14]);
}

/// On a current-thread runtime the future runs inline and preserves the outer wakeup.
#[tokio::test(flavor = "current_thread")]
async fn test_block_on_remote_current_thread_runs_inline() {
    let inner = beam_ml::remote::block_on_remote(async {
        tokio::time::sleep(Duration::from_millis(5)).await;
        Ok(std::thread::current().id())
    })
    .expect("block_on_remote");
    assert_eq!(inner, std::thread::current().id());
    tokio::time::sleep(Duration::from_millis(5)).await;
}

/// Backoff doubles per retry and the attempt counter bounds the retries. Each wait is at
/// least half its backoff.
#[tokio::test(flavor = "multi_thread")]
async fn test_backoff_doubles_between_retries() {
    const BACKOFF: Duration = Duration::from_millis(100);
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(ResponseTemplate::new(503))
        .expect(3)
        .mount(&mock_server)
        .await;

    let handler = RemoteModelHandler::new(
        fast_config()
            .with_max_retries(2)
            .with_initial_retry_backoff(BACKOFF),
        mock_adapter(&mock_server),
    );
    let start = Instant::now();
    let err = run_batch_within(&handler, vec![prompt("r", "p")], Duration::from_secs(10))
        .expect_err("server stays down");
    let elapsed = start.elapsed();
    assert!(err.contains("503"), "{err}");
    // Two waits of at least BACKOFF / 2 and BACKOFF.
    assert!(elapsed >= BACKOFF * 3 / 2, "{elapsed:?}");
    mock_server.verify().await;
}

/// Non-retryable errors are returned on the first attempt even with retries left.
#[tokio::test(flavor = "multi_thread")]
async fn test_non_retryable_error_is_not_retried() {
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(ResponseTemplate::new(400).set_body_string("bad request"))
        .expect(1)
        .mount(&mock_server)
        .await;

    let handler = RemoteModelHandler::new(
        fast_config().with_max_retries(3),
        mock_adapter(&mock_server),
    );
    let err = run_batch_within(&handler, vec![prompt("r", "p")], Duration::from_secs(5))
        .expect_err("400 is permanent");
    assert!(err.contains("400") && err.contains("bad request"), "{err}");
    mock_server.verify().await;
}

/// A numeric `Retry-After` is converted from seconds to milliseconds; other forms are ignored.
#[tokio::test(flavor = "multi_thread")]
async fn test_retry_after_header_is_parsed() {
    let cases = [
        ("2", "Some(2000)"),
        (" 3 ", "Some(3000)"),
        ("Wed, 21 Oct 2015 07:28:00 GMT", "None"),
    ];
    for (header_value, expected) in cases {
        let mock_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(GENERATE_PATH))
            .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", header_value))
            .expect(1)
            .mount(&mock_server)
            .await;

        let handler = RemoteModelHandler::new(
            fast_config().with_max_retries(0),
            mock_adapter(&mock_server),
        );
        let err = run_batch_within(&handler, vec![prompt("r", "p")], Duration::from_secs(5))
            .expect_err("429 without retries fails");
        assert!(
            err.contains("429") && err.contains(&format!("Retry after {expected} ms")),
            "{header_value}: {err}"
        );
        mock_server.verify().await;
    }
}

/// A 429 without `Retry-After` reports no server delay.
#[tokio::test(flavor = "multi_thread")]
async fn test_rate_limit_without_retry_after() {
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(ResponseTemplate::new(429))
        .mount(&mock_server)
        .await;
    let handler = RemoteModelHandler::new(
        fast_config().with_max_retries(0),
        mock_adapter(&mock_server),
    );
    let err = run_batch_within(&handler, vec![prompt("r", "p")], Duration::from_secs(5))
        .expect_err("429 without retries fails");
    assert!(err.contains("Retry after None ms"), "{err}");
}

/// A 200 carrying an `error` object is surfaced with its message.
#[tokio::test(flavor = "multi_thread")]
async fn test_error_body_with_success_status_fails() {
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "error": { "message": "quota" } })),
        )
        .mount(&mock_server)
        .await;
    let handler = RemoteModelHandler::new(fast_config(), mock_adapter(&mock_server));
    let err = run_batch_within(&handler, vec![prompt("r", "p")], Duration::from_secs(5))
        .expect_err("error body");
    assert!(err.contains("200") && err.contains("quota"), "{err}");
}

/// Bearer token auth sends the resolved secret in `Authorization`.
#[tokio::test(flavor = "multi_thread")]
async fn test_bearer_token_auth() {
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .and(header("authorization", "Bearer tok-123"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(text_response(&serde_json::json!([{ "text": "ok" }]), 2)),
        )
        .expect(1)
        .mount(&mock_server)
        .await;
    let config = fast_config()
        .with_max_retries(0)
        .with_auth(RemoteAuth::BearerToken(file_secret("bearer", "tok-123\n")));
    let handler = RemoteModelHandler::new(config, mock_adapter(&mock_server));
    let responses = run_batch_within(&handler, vec![prompt("r", "p")], Duration::from_secs(5))
        .expect("authenticated request succeeds");
    assert_eq!(responses[0].response_text, "ok");
    assert_eq!(responses[0].token_count, 2);
    mock_server.verify().await;
}

#[test]
fn test_prompt_request_coder() {
    use beam::coders::{Coder, Context, DefaultCoder, URN_KV};
    let coder = PromptRequest::coder();
    assert_eq!(coder.urn(), URN_KV);
    let value = prompt("id-1", "hello");
    for context in [Context::Nested, Context::WholeStream] {
        let mut buf = Vec::new();
        coder.encode(&value, &mut buf, context).expect("encode");
        assert!(!buf.is_empty());
        let decoded = coder.decode(&mut buf.as_slice(), context).expect("decode");
        assert_eq!(decoded, value);
    }
}

#[test]
fn test_llm_response_coder() {
    use beam::coders::{Coder, Context, DefaultCoder, URN_KV};
    let coder = LLMResponse::coder();
    assert_eq!(coder.urn(), URN_KV);
    let value = LLMResponse {
        request_id: "id-2".into(),
        response_text: "answer".into(),
        token_count: 99,
    };
    for context in [Context::Nested, Context::WholeStream] {
        let mut buf = Vec::new();
        coder.encode(&value, &mut buf, context).expect("encode");
        assert!(!buf.is_empty());
        let decoded = coder.decode(&mut buf.as_slice(), context).expect("decode");
        assert_eq!(decoded, value);
    }
    let mut buf = Vec::new();
    value.encode_element(&mut buf).expect("encode_element");
    assert_eq!(
        LLMResponse::decode_element(&mut buf.as_slice()).expect("decode_element"),
        value
    );
}

/// The backoff stops growing at `max_retry_backoff`.
#[tokio::test(flavor = "multi_thread")]
async fn test_backoff_is_capped() {
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(ResponseTemplate::new(503))
        .expect(3)
        .mount(&mock_server)
        .await;

    let handler = RemoteModelHandler::new(
        fast_config()
            .with_max_retries(2)
            .with_initial_retry_backoff(Duration::from_secs(60))
            .with_max_retry_backoff(Duration::from_millis(20)),
        mock_adapter(&mock_server),
    );
    let err = run_batch_within(&handler, vec![prompt("r", "p")], Duration::from_secs(5))
        .expect_err("server stays down");
    assert!(err.contains("503"), "{err}");
    mock_server.verify().await;
}

/// Each request of a batch gets its own result: a failed request neither cancels nor
/// fails the others, and each request is sent once.
#[tokio::test(flavor = "multi_thread")]
async fn test_per_element_results() {
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .and(body_partial_json(user_turn("blocked")))
        .respond_with(ResponseTemplate::new(400).set_body_string("safety block"))
        .expect(1)
        .with_priority(1)
        .mount(&mock_server)
        .await;
    for text in ["first", "third"] {
        Mock::given(method("POST"))
            .and(path(GENERATE_PATH))
            .and(body_partial_json(user_turn(text)))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(text_response(&serde_json::json!([{ "text": text }]), 1)),
            )
            .expect(1)
            .with_priority(2)
            .mount(&mock_server)
            .await;
    }

    let handler = RemoteModelHandler::new(fast_config(), mock_adapter(&mock_server));
    let model = handler.load_model().expect("client");
    let batch = vec![
        prompt("1", "first"),
        prompt("2", "blocked"),
        prompt("3", "third"),
    ];
    let results = handler
        .run_inference_per_element(&batch, &model, None)
        .expect("the batch runs");
    let described: Vec<std::result::Result<String, String>> = results
        .into_iter()
        .map(|r| r.map(|out| out.response_text).map_err(|e| e.to_string()))
        .collect();
    assert_eq!(described[0], Ok("first".to_string()));
    assert!(
        described[1]
            .as_ref()
            .is_err_and(|e| e.contains("400") && e.contains("safety block")),
        "{:?}",
        described[1]
    );
    assert_eq!(described[2], Ok("third".to_string()));
    mock_server.verify().await;
}

/// Returns the API request count for `(resource, status, transform)` from the process-wide container.
fn api_request_count(
    resource: &str,
    status: &str,
    transform: &str,
) -> Option<(i64, String, String, String)> {
    process_wide_container()
        .to_monitoring_infos()
        .into_iter()
        .find(|info| {
            info.urn == URN_API_REQUEST_COUNT
                && info.labels.get(LABEL_RESOURCE).map(String::as_str) == Some(resource)
                && info.labels.get(LABEL_STATUS).map(String::as_str) == Some(status)
                && info.labels.get(LABEL_PTRANSFORM).map(String::as_str) == Some(transform)
        })
        .map(|info| {
            let count = VarIntCoder::decode_varint(&mut info.payload.as_slice())
                .expect("valid varint payload");
            let service = info.labels.get(LABEL_SERVICE).cloned().unwrap_or_default();
            let method = info.labels.get(LABEL_METHOD).cloned().unwrap_or_default();
            let transform = info
                .labels
                .get(LABEL_PTRANSFORM)
                .cloned()
                .unwrap_or_default();
            (count, service, method, transform)
        })
}

/// Returns the total latency sample count recorded for `(resource, transform)`.
fn api_request_latency_total(resource: &str, transform: &str) -> Option<i64> {
    process_wide_container()
        .to_monitoring_infos()
        .into_iter()
        .find(|info| {
            info.urn == URN_API_REQUEST_LATENCIES
                && info.labels.get(LABEL_RESOURCE).map(String::as_str) == Some(resource)
                && info.labels.get(LABEL_PTRANSFORM).map(String::as_str) == Some(transform)
        })
        .map(|info| {
            HistogramValue::decode_payload(&info.payload)
                .expect("valid histogram payload")
                .total()
        })
}

/// Bare HTTP 429 counts as throttling, not retry wait, and records `api_request` metrics.
#[tokio::test(flavor = "multi_thread")]
async fn test_rate_limit_records_throttling_and_api_request_metrics() {
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(ResponseTemplate::new(429))
        .up_to_n_times(1)
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(text_response(&serde_json::json!([{ "text": "ok" }]), 5)),
        )
        .expect(1)
        .mount(&mock_server)
        .await;

    let adapter = mock_adapter(&mock_server);
    let endpoint = adapter.endpoint_url.clone();
    let handler = RemoteModelHandler::new(
        fast_config()
            .with_max_retries(2)
            .with_initial_retry_backoff(Duration::from_millis(40)),
        adapter,
    );
    let container = Arc::new(MetricsContainer::new());
    let responses = {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("RemoteThrottled"));
        run_batch(&handler, &[prompt("r1", "hello")]).expect("retries after 429")
    };
    assert_eq!(responses[0].response_text, "ok");
    mock_server.verify().await;

    let metrics = MetricResults::from_container(&container);
    let throttled = metrics
        .counter_for_transform(
            "RemoteThrottled",
            THROTTLE_TIME_NAMESPACE,
            THROTTLE_TIME_COUNTER_NAME,
        )
        .unwrap_or(0);
    assert!(throttled >= 20, "throttling-msecs was {throttled}");
    assert_eq!(
        metrics.counter_for_transform("RemoteThrottled", METRICS, RETRY_WAIT_COUNTER_NAME),
        None
    );

    assert_eq!(
        api_request_count(&endpoint, "resource_exhausted", "RemoteThrottled"),
        Some((
            1,
            "RemoteInference".to_string(),
            "Predict".to_string(),
            "RemoteThrottled".to_string(),
        ))
    );
    assert_eq!(
        api_request_count(&endpoint, "ok", "RemoteThrottled"),
        Some((
            1,
            "RemoteInference".to_string(),
            "Predict".to_string(),
            "RemoteThrottled".to_string(),
        ))
    );
    assert_eq!(
        api_request_latency_total(&endpoint, "RemoteThrottled"),
        Some(2)
    );
}

/// Transient HTTP 503 counts in `retry_wait_msecs`, not throttling, and records `api_request`.
#[tokio::test(flavor = "multi_thread")]
async fn test_server_error_records_retry_wait_and_api_request_metrics() {
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(ResponseTemplate::new(503).set_body_string("overloaded"))
        .up_to_n_times(1)
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path(GENERATE_PATH))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(text_response(&serde_json::json!([{ "text": "ok" }]), 3)),
        )
        .expect(1)
        .mount(&mock_server)
        .await;

    let adapter = mock_adapter(&mock_server);
    let endpoint = adapter.endpoint_url.clone();
    let handler = RemoteModelHandler::new(
        fast_config()
            .with_max_retries(2)
            .with_initial_retry_backoff(Duration::from_millis(40)),
        adapter,
    );
    let container = Arc::new(MetricsContainer::new());
    let responses = {
        let _scope = MetricsScope::enter(Arc::clone(&container), Arc::from("RemoteServerErr"));
        run_batch(&handler, &[prompt("r2", "hello")]).expect("retries after 503")
    };
    assert_eq!(responses[0].response_text, "ok");
    mock_server.verify().await;

    let metrics = MetricResults::from_container(&container);
    let retry_wait = metrics
        .counter_for_transform("RemoteServerErr", METRICS, RETRY_WAIT_COUNTER_NAME)
        .unwrap_or(0);
    assert!(retry_wait >= 20, "retry_wait_msecs was {retry_wait}");
    assert_eq!(
        metrics.counter_for_transform(
            "RemoteServerErr",
            THROTTLE_TIME_NAMESPACE,
            THROTTLE_TIME_COUNTER_NAME,
        ),
        None
    );

    assert_eq!(
        api_request_count(&endpoint, "unavailable", "RemoteServerErr"),
        Some((
            1,
            "RemoteInference".to_string(),
            "Predict".to_string(),
            "RemoteServerErr".to_string(),
        ))
    );
    assert_eq!(
        api_request_count(&endpoint, "ok", "RemoteServerErr"),
        Some((
            1,
            "RemoteInference".to_string(),
            "Predict".to_string(),
            "RemoteServerErr".to_string(),
        ))
    );
    assert_eq!(
        api_request_latency_total(&endpoint, "RemoteServerErr"),
        Some(2)
    );
}
