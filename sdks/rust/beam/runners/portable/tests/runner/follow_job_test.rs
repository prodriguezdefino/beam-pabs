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

//! Tests of `follow_job` with in-memory message streams.

use beam::runners::{JobState, PipelineResult};
use beam_model::job_management::{
    JobMessage, JobMessagesResponse, JobStateEvent, job_message::MessageImportance,
    job_messages_response::Response, job_state,
};
use beam_runner_portable::{JobFollowMode, PortableRunnerError, follow_job, terminal_outcome};
use tonic::{Code, Status};

type Item = Result<JobMessagesResponse, Status>;
type Open = Result<Vec<Item>, Status>;

fn message(text: &str, importance: MessageImportance) -> Item {
    Ok(JobMessagesResponse {
        response: Some(Response::MessageResponse(JobMessage {
            message_text: text.to_string(),
            importance: importance as i32,
            ..Default::default()
        })),
    })
}

fn error(text: &str) -> Item {
    message(text, MessageImportance::JobMessageError)
}

fn state(state: job_state::Enum) -> Item {
    Ok(JobMessagesResponse {
        response: Some(Response::StateResponse(JobStateEvent {
            state: state as i32,
            timestamp: None,
        })),
    })
}

fn broken() -> Item {
    Err(Status::unknown(
        "h2 protocol error: stream closed because of a broken pipe",
    ))
}

async fn follow_with_state(
    mode: JobFollowMode,
    opens: Vec<Open>,
    eof_state: Result<job_state::Enum, Status>,
) -> (Result<PipelineResult, PortableRunnerError>, usize) {
    let mut opens = opens.into_iter();
    let mut count = 0;
    let outcome = follow_job(
        "job1",
        "portable",
        mode,
        || {
            count += 1;
            let next = opens
                .next()
                .unwrap_or_else(|| Err(Status::internal("the test has no more streams")));
            async move { next.map(tokio_stream::iter) }
        },
        || async move { eof_state.map(|s| s as i32) },
    )
    .await;
    (outcome, count)
}

async fn follow(opens: Vec<Open>) -> (Result<PipelineResult, PortableRunnerError>, usize) {
    follow_with_state(JobFollowMode::Attached, opens, Ok(job_state::Enum::Running)).await
}

async fn follow_detached(opens: Vec<Open>) -> Result<PipelineResult, PortableRunnerError> {
    follow_with_state(JobFollowMode::Detached, opens, Ok(job_state::Enum::Running))
        .await
        .0
}

#[tokio::test(start_paused = true)]
async fn a_broken_stream_opens_again_and_reports_the_failure_cause() {
    let (outcome, opens) = follow(vec![
        Ok(vec![state(job_state::Enum::Running), broken()]),
        Ok(vec![
            state(job_state::Enum::Running),
            message("a retained message", MessageImportance::JobMessageBasic),
            state(job_state::Enum::Failed),
            error("PAssert 'Contains' failed: expected to contain [2, 4]"),
        ]),
    ])
    .await;

    assert_eq!(opens, 2);
    assert!(
        matches!(&outcome, Err(PortableRunnerError::JobFailed(detail))
            if detail == "job1: PAssert 'Contains' failed: expected to contain [2, 4]"),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_break_between_the_failed_state_and_its_cause_keeps_the_cause() {
    let (outcome, _) = follow(vec![
        Ok(vec![state(job_state::Enum::Failed), broken()]),
        Ok(vec![state(job_state::Enum::Failed), error("the cause")]),
    ])
    .await;

    assert!(
        matches!(&outcome, Err(PortableRunnerError::JobFailed(detail)) if detail == "job1: the cause"),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_job_done_after_a_break_succeeds() {
    let (outcome, opens) = follow(vec![
        Ok(vec![broken()]),
        Ok(vec![state(job_state::Enum::Done)]),
    ])
    .await;

    assert_eq!(opens, 2);
    assert!(
        matches!(&outcome, Ok(result) if result.state == JobState::Done && result.job_id == "job1"),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stream_that_cannot_open_again_is_lost() {
    let (outcome, _) = follow(vec![
        Ok(vec![broken()]),
        Err(Status::unavailable("connection refused")),
    ])
    .await;

    assert!(
        matches!(&outcome, Err(PortableRunnerError::MessageStreamLost { job_id, breaks: 1, cause })
            if job_id == "job1" && cause.code() == Code::Unavailable),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stream_that_breaks_every_time_is_lost_after_three_reopens() {
    let (outcome, opens) = follow(vec![Ok(vec![broken()]); 5]).await;

    assert_eq!(opens, 4);
    assert!(
        matches!(&outcome, Err(PortableRunnerError::MessageStreamLost { breaks: 4, cause, .. })
            if cause.code() == Code::Unknown),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stream_that_ends_before_a_terminal_state_is_premature() {
    let (outcome, opens) = follow(vec![Ok(vec![state(job_state::Enum::Running)])]).await;

    assert_eq!(opens, 1);
    assert!(
        matches!(&outcome, Err(PortableRunnerError::PrematureStreamEnd)),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_reopen_failure_after_failed_state_still_reports_job_failed() {
    let (outcome, opens) = follow(vec![
        Ok(vec![
            error("boom"),
            state(job_state::Enum::Failed),
            broken(),
        ]),
        Err(Status::unavailable("server exited")),
    ])
    .await;

    assert_eq!(opens, 2);
    assert!(
        matches!(&outcome, Err(PortableRunnerError::JobFailed(detail)) if detail == "job1: boom"),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_first_open_that_fails_is_a_grpc_error() {
    let (outcome, opens) = follow(vec![Err(Status::not_found("job with id job1 not found"))]).await;

    assert_eq!(opens, 1);
    assert!(
        matches!(&outcome, Err(PortableRunnerError::Grpc(status)) if status.code() == Code::NotFound),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn detached_mode_returns_unknown_on_unspecified_after_running() {
    let outcome = follow_detached(vec![Ok(vec![
        state(job_state::Enum::Starting),
        state(job_state::Enum::Running),
        state(job_state::Enum::Unspecified),
    ])])
    .await;

    assert!(
        matches!(&outcome, Ok(result) if result.state == JobState::Unknown && result.job_id == "job1"),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn detached_mode_still_reports_submission_failures_and_attached_done() {
    let failed = follow_detached(vec![Ok(vec![
        state(job_state::Enum::Starting),
        state(job_state::Enum::Running),
        state(job_state::Enum::Failed),
        error("Flink cluster unreachable"),
    ])])
    .await;
    assert!(
        matches!(&failed, Err(PortableRunnerError::JobFailed(detail))
            if detail == "job1: Flink cluster unreachable"),
        "{failed:?}"
    );

    let done = follow_detached(vec![Ok(vec![
        state(job_state::Enum::Starting),
        state(job_state::Enum::Running),
        state(job_state::Enum::Done),
    ])])
    .await;
    assert!(
        matches!(&done, Ok(result) if result.state == JobState::Done),
        "{done:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn detached_mode_guards_leading_unspecified_and_post_failure_unspecified() {
    // Leading UNSPECIFIED before STARTING/RUNNING must not detach prematurely.
    let done = follow_detached(vec![Ok(vec![
        state(job_state::Enum::Unspecified),
        state(job_state::Enum::Starting),
        state(job_state::Enum::Running),
        state(job_state::Enum::Done),
    ])])
    .await;
    assert!(
        matches!(&done, Ok(result) if result.state == JobState::Done),
        "{done:?}"
    );

    // UNSPECIFIED after FAILED must not mask the failure as Ok(Unknown).
    let failed = follow_detached(vec![Ok(vec![
        state(job_state::Enum::Starting),
        state(job_state::Enum::Running),
        state(job_state::Enum::Failed),
        state(job_state::Enum::Unspecified),
        error("late cause"),
    ])])
    .await;
    assert!(
        matches!(&failed, Err(PortableRunnerError::JobFailed(detail))
            if detail == "job1: late cause"),
        "{failed:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn clean_eof_falls_back_to_get_state_and_keeps_replayed_error() {
    // Mimic Java InMemoryJobService closing the stream on STOPPED when already terminal.
    let (done, _) = follow_with_state(
        JobFollowMode::Attached,
        vec![Ok(vec![state(job_state::Enum::Stopped)])],
        Ok(job_state::Enum::Done),
    )
    .await;
    assert!(
        matches!(&done, Ok(result) if result.state == JobState::Done && result.job_id == "job1"),
        "{done:?}"
    );

    let (failed, _) = follow_with_state(
        JobFollowMode::Attached,
        vec![Ok(vec![
            error("Invalid flinkMaster"),
            state(job_state::Enum::Stopped),
        ])],
        Ok(job_state::Enum::Failed),
    )
    .await;
    assert!(
        matches!(&failed, Err(PortableRunnerError::JobFailed(detail))
            if detail == "job1: Invalid flinkMaster"),
        "{failed:?}"
    );

    let (grpc_err, _) = follow_with_state(
        JobFollowMode::Attached,
        vec![Ok(vec![state(job_state::Enum::Stopped)])],
        Err(Status::unavailable("job server gone")),
    )
    .await;
    assert!(
        matches!(&grpc_err, Err(PortableRunnerError::Grpc(status))
            if status.code() == Code::Unavailable),
        "{grpc_err:?}"
    );

    // Detached stream closing cleanly after active states with GetState=UNSPECIFIED detaches.
    let (detached_eof, _) = follow_with_state(
        JobFollowMode::Detached,
        vec![Ok(vec![
            state(job_state::Enum::Starting),
            state(job_state::Enum::Running),
        ])],
        Ok(job_state::Enum::Unspecified),
    )
    .await;
    assert!(
        matches!(&detached_eof, Ok(result) if result.state == JobState::Unknown && result.job_id == "job1"),
        "{detached_eof:?}"
    );

    // Detached clean EOF without any active state must still fail as PrematureStreamEnd.
    let (premature_eof, _) = follow_with_state(
        JobFollowMode::Detached,
        vec![Ok(vec![state(job_state::Enum::Stopped)])],
        Ok(job_state::Enum::Unspecified),
    )
    .await;
    assert!(
        matches!(&premature_eof, Err(PortableRunnerError::PrematureStreamEnd)),
        "{premature_eof:?}"
    );
}

#[test]
fn terminal_outcome_table() {
    for (proto_state, expected) in [
        (job_state::Enum::Done, JobState::Done),
        (job_state::Enum::Drained, JobState::Drained),
        (job_state::Enum::Updated, JobState::Updated),
    ] {
        let res = terminal_outcome(proto_state as i32, "job1", "ignored")
            .expect("terminal")
            .expect("success");
        assert_eq!(res.job_id, "job1");
        assert_eq!(res.state, expected);
    }

    let err = terminal_outcome(job_state::Enum::Failed as i32, "job1", "boom")
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(&err, PortableRunnerError::JobFailed(detail) if detail == "job1: boom"),
        "{err:?}"
    );
    let err = terminal_outcome(job_state::Enum::Failed as i32, "job1", "")
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(&err, PortableRunnerError::JobFailed(detail) if detail == "job1"),
        "{err:?}"
    );
    assert_eq!(err.to_string(), "Job 'job1' failed during execution");

    let err = terminal_outcome(job_state::Enum::Cancelled as i32, "job9", "msg")
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(&err, PortableRunnerError::JobCancelled(id) if id == "job9"),
        "{err:?}"
    );

    for state in [
        job_state::Enum::Unspecified,
        job_state::Enum::Stopped,
        job_state::Enum::Running,
        job_state::Enum::Starting,
        job_state::Enum::Cancelling,
        job_state::Enum::Draining,
        job_state::Enum::Updating,
    ] {
        assert!(
            terminal_outcome(state as i32, "j", "").is_none(),
            "{state:?} treated as terminal"
        );
    }
    assert!(terminal_outcome(9999, "j", "").is_none());
}
