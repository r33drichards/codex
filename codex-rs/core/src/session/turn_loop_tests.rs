use super::*;
use std::collections::VecDeque;

#[derive(Default)]
struct Script {
    samples: VecDeque<Step<(), ()>>,
    checkpoints: VecDeque<NextStep>,
    admissions: Vec<bool>,
    stopped: Vec<Option<String>>,
    reopen_once: bool,
    message: Option<String>,
}

impl TurnRuntime for Script {
    type Context = ();
    type Lineage = ();
    type Error = &'static str;

    async fn sample(&mut self, drain_input: bool) -> Result<Step<(), ()>, Self::Error> {
        self.admissions.push(drain_input);
        self.samples.pop_front().ok_or("unexpected model request")
    }

    async fn after_sample(
        &mut self,
        _: &mut (),
        continuation: &Continuation,
    ) -> Result<NextStep, Self::Error> {
        self.message.clone_from(&continuation.message);
        Ok(self.checkpoints.pop_front().unwrap_or(NextStep::Check {
            has_pending_input: false,
            resume_prompt: false,
        }))
    }

    async fn stop(&mut self, _: ()) -> Result<ControlFlow<Option<String>>, Self::Error> {
        self.stopped.push(self.message.clone());
        if std::mem::take(&mut self.reopen_once) {
            Ok(ControlFlow::Continue(()))
        } else {
            Ok(ControlFlow::Break(self.message.take()))
        }
    }
}

fn response(state: SamplingState) -> SamplingRequestResult<()> {
    SamplingRequestResult {
        lineage: None,
        needs_follow_up: state.needs_follow_up,
        worker_self_stop: false,
        mailbox_preempted: false,
        last_agent_message: state.last_agent_message,
    }
}

fn answer(text: &str) -> Step<(), ()> {
    let mut state = SamplingState::default();
    state.record_item(
        Some(AssistantText {
            text: text.into(),
            is_final_answer: true,
        }),
        false,
    );
    Step::Sampled(response(state), ())
}

#[tokio::test]
async fn retries_preserve_input_admission_until_the_next_accepted_sample() {
    let mut script = Script {
        samples: [
            Step::Retry { drain_input: true },
            answer("discarded"),
            answer("replaced"),
            answer("accepted"),
        ]
        .into(),
        checkpoints: [
            NextStep::Retry { drain_input: false },
            NextStep::Check {
                has_pending_input: false,
                resume_prompt: true,
            },
        ]
        .into(),
        ..Script::default()
    };
    assert_eq!(
        run_turn(&mut script, false).await,
        Ok(Some("accepted".into()))
    );
    assert_eq!(script.admissions, [false, true, false, true]);
    assert_eq!(script.stopped, [Some("accepted".into())]);
}

#[tokio::test]
async fn subsequent_text_and_completion_do_not_cancel_tool_or_provider_continuations() {
    let mut tool = SamplingState::default();
    tool.record_item(None, true);
    tool.record_item(
        Some(AssistantText {
            text: "progress".into(),
            is_final_answer: false,
        }),
        false,
    );
    tool.record_completion(Some(true));

    let mut provider = SamplingState::default();
    provider.record_completion(Some(false));

    let mut script = Script {
        samples: [
            Step::Sampled(response(tool), ()),
            Step::Sampled(response(provider), ()),
            answer("complete"),
        ]
        .into(),
        ..Script::default()
    };
    assert_eq!(
        run_turn(&mut script, false).await,
        Ok(Some("complete".into()))
    );
    assert_eq!(script.admissions, [false, true, true]);
    assert_eq!(script.stopped, [Some("complete".into())]);
}

#[tokio::test]
async fn worker_stop_keeps_final_answer_but_pending_mail_can_reopen_sampling() {
    let mut state = SamplingState::default();
    for (text, is_final_answer) in [("first", false), ("final", true), ("late", false)] {
        state.record_item(
            Some(AssistantText {
                text: text.into(),
                is_final_answer,
            }),
            false,
        );
    }
    let mut result = response(state);
    assert!(result.has_final_answer());
    result.mailbox_preempted = true;
    result.worker_self_stop = true;
    result.needs_follow_up = true;
    assert!(!result.has_final_answer());

    let mut resumed = Script {
        samples: [Step::Sampled(result, ()), answer("after mail")].into(),
        checkpoints: [NextStep::Check {
            has_pending_input: true,
            resume_prompt: false,
        }]
        .into(),
        ..Script::default()
    };
    assert_eq!(
        run_turn(&mut resumed, false).await,
        Ok(Some("after mail".into()))
    );
    assert_eq!(resumed.stopped, [Some("after mail".into())]);
}

#[tokio::test]
async fn self_stop_suppresses_progress_and_a_stop_hook_can_request_another_step() {
    let mut state = SamplingState::default();
    state.record_item(
        Some(AssistantText {
            text: "answer".into(),
            is_final_answer: true,
        }),
        false,
    );
    state.record_item(
        Some(AssistantText {
            text: "progress".into(),
            is_final_answer: false,
        }),
        true,
    );
    let mut result = response(state);
    result.worker_self_stop = true;
    let mut script = Script {
        samples: [Step::Sampled(result, ()), answer("revised")].into(),
        reopen_once: true,
        ..Script::default()
    };
    assert_eq!(
        run_turn(&mut script, false).await,
        Ok(Some("revised".into()))
    );
    assert_eq!(script.admissions, [false, true]);
    assert_eq!(
        script.stopped,
        [Some("answer".into()), Some("revised".into())]
    );
}
