//! Wasmer supplies the clock tick. Every other decision comes from the durable
//! schedule for an authenticated thread, including which occurrence to claim.
use crate::storage::{Store, directory, positive_id, read_record};
use crate::{mcp::Mcp, model::Provider, recurrence, thread::Thread, turn};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use codex_core::heartbeat_input;
use codex_hooks::Hooks;
use codex_protocol::ThreadId;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fs;
use std::path::PathBuf;
use tokio::time::{Duration, Instant, timeout_at};

// Leave room for dispatch, outcome publication and the HTTP response.
const JOB_SECONDS: i64 = 900;
const TICK_BUDGET: Duration = Duration::from_secs((JOB_SECONDS - 60) as u64);
const MAX_RUNS_PER_TICK: usize = 8;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Schedule {
    thread_id: ThreadId,
    instructions: String,
    rrule: String,
    #[serde(default = "minute")]
    start_at: i64,
    #[serde(default = "enabled")]
    enabled: bool,
}

fn enabled() -> bool {
    true
}

fn minute() -> i64 {
    Utc::now().timestamp().div_euclid(60) * 60
}

fn timestamp(seconds: i64) -> Result<String> {
    ensure!((0..=253402300799).contains(&seconds), "invalid UTC time");
    Ok(DateTime::from_timestamp(seconds, 0)
        .context("invalid timestamp")?
        .to_rfc3339_opts(SecondsFormat::Secs, true))
}

#[derive(Serialize, Deserialize, PartialEq, Debug)]
#[serde(rename_all = "camelCase")]
enum Status {
    Running,
    Completed,
    Deferred,
    Failed,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Run {
    due_at: i64,
    claimed_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    claim_until: Option<i64>,
    turn_id: String,
    status: Status,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

impl Run {
    fn finish(&mut self, outcome: Result<Result<()>, tokio::time::error::Elapsed>) -> Result<()> {
        let (status, reason) = match outcome {
            Ok(Ok(())) => (Status::Completed, None),
            Ok(Err(error)) if error.is::<crate::recovery::PendingRecovery>() => {
                (Status::Deferred, Some("pending-recovery"))
            }
            Ok(Err(_)) => (Status::Failed, Some("invoke-error")),
            Err(_) => (Status::Failed, Some("timeout")),
        };
        if let Some(reason) = reason {
            // Provider errors may contain credentials or prompt content.
            eprintln!(
                "heartbeat turn={} status={status:?} reason={reason}",
                self.turn_id
            );
        }
        let failed = status == Status::Failed;
        self.status = status;
        self.reason = reason.map(String::from);
        ensure!(!failed, "heartbeat failed");
        Ok(())
    }
}

#[derive(Default, Serialize, Deserialize)]
struct State {
    schedule: Option<Schedule>,
    // Keep the watermark even on deletion, so recreating a schedule cannot
    // execute the same occurrence twice after a tool has already run.
    last_run: Option<Run>,
}

impl State {
    fn busy(&self, now: i64) -> bool {
        self.last_run.as_ref().is_some_and(|run| {
            run.status == Status::Running
                && now
                    < run
                        .claim_until
                        .unwrap_or_else(|| run.claimed_at.saturating_add(JOB_SECONDS))
        })
    }

    fn due(&self, now: i64) -> Result<Option<i64>> {
        let Some(schedule) = self.schedule.as_ref().filter(|s| s.enabled) else {
            return Ok(None);
        };
        if self.busy(now) {
            return Ok(None);
        }
        let due = recurrence::latest(&schedule.rrule, schedule.start_at, now.div_euclid(60) * 60)?;
        Ok(due.filter(|due| self.last_run.as_ref().is_none_or(|run| *due > run.due_at)))
    }

    fn response(&self) -> Value {
        let mut heartbeat = json!(self.schedule);
        if self.schedule.is_some() {
            heartbeat["lastRun"] = json!(self.last_run);
        }
        json!({"heartbeat":heartbeat})
    }
}

/// The same atomic directory publication as thread storage orders concurrent
/// schedule edits, cancellations, run claims and outcomes across Edge instances.
struct Journal {
    path: PathBuf,
    revision: usize,
    state: State,
}

impl Journal {
    fn open(store: &Store, id: ThreadId) -> Result<Self> {
        let path = store.heartbeat_root().join(id.to_string());
        let mut revision = 0;
        if path.try_exists()? {
            directory(&path)?;
            for entry in fs::read_dir(&path)? {
                let name = entry?.file_name();
                revision = revision.max(positive_id(name.to_str().context("invalid revision")?)?);
            }
        }
        let state: State = if revision == 0 {
            State::default()
        } else {
            let bytes = read_record(&path.join(revision.to_string()), 32 * 1024)?;
            serde_json::from_slice(&bytes)?
        };
        ensure!(
            state.schedule.as_ref().is_none_or(|s| s.thread_id == id),
            "misplaced schedule"
        );
        Ok(Self {
            path,
            revision,
            state,
        })
    }

    /// A losing writer must reload before changing anything or calling tools.
    fn publish(&mut self, store: &Store) -> Result<bool> {
        if self.revision == 0 {
            fs::create_dir_all(&self.path)?;
            directory(&self.path)?;
        }
        let next = self.path.join((self.revision + 1).to_string());
        if let Err(err) = store.publish(&next, &serde_json::to_vec(&self.state)?) {
            if next.try_exists()? {
                return Ok(false);
            }
            return Err(err);
        }
        self.revision += 1;
        Ok(true)
    }
}

pub fn check_interactive(store: &Store, thread: &Thread) -> Result<()> {
    let journal = Journal::open(store, thread.core.id)?;
    if journal.revision != 0 {
        ensure!(
            !journal.state.busy(Utc::now().timestamp()),
            "heartbeat active"
        );
        thread.check_writable()?;
    }
    Ok(())
}

pub fn manage(store: &Store, id: ThreadId, method: &str, params: &Value) -> Result<Value> {
    let mut journal = Journal::open(store, id)?;
    if method != "heartbeat/set" {
        ensure!(params == &json!({"threadId":id}), "invalid parameters");
    }
    if method == "heartbeat/get" {
        return Ok(journal.state.response());
    }
    ensure!(
        !journal.state.busy(Utc::now().timestamp()),
        "run in progress"
    );
    journal.state.schedule = match method {
        "heartbeat/set" => {
            let schedule: Schedule = serde_json::from_value(params.clone())?;
            ensure!(
                schedule.thread_id == id && schedule.start_at % 60 == 0,
                "invalid start"
            );
            recurrence::validate(&schedule.rrule)?;
            heartbeat_input(
                &id.to_string(),
                &timestamp(schedule.start_at)?,
                &schedule.instructions,
            )?;
            Some(schedule)
        }
        "heartbeat/delete" => None,
        _ => anyhow::bail!("unknown method"),
    };
    ensure!(journal.publish(store)?, "schedule changed");
    Ok(journal.state.response())
}

#[derive(Clone)]
pub struct Scheduler {
    store: Store,
    provider: Provider,
    hooks: Hooks,
}

// Keep the HTTP request open for Edge residency and accurate status codes.
// If the fetch disconnects, dropping the JoinHandle detaches the bounded tick
// instead of cancelling its turn and losing the scheduler outcome.
async fn drive_tick(
    work: impl std::future::Future<Output = Result<()>> + Send + 'static,
) -> Result<()> {
    tokio::spawn(work).await.context("heartbeat task failed")?
}

impl Scheduler {
    pub fn new(store: Store, provider: Provider, hooks: Hooks) -> Result<Self> {
        let root = store.heartbeat_root();
        fs::create_dir_all(&root)?;
        directory(&root)?;
        Ok(Self {
            store,
            provider,
            hooks,
        })
    }

    pub async fn tick(self) -> Result<()> {
        drive_tick(async move { self.run_tick().await }).await
    }

    async fn run_tick(&self) -> Result<()> {
        let claim_until = Utc::now().timestamp() + JOB_SECONDS;
        let deadline = Instant::now() + TICK_BUDGET;
        // Cold Edge instances may be suspended as soon as the request ends.
        // Give previously interrupted turns a bounded chance to finish here.
        let _ = timeout_at(
            deadline.min(Instant::now() + Duration::from_secs(600)),
            crate::recovery::scan(&self.store, &self.provider, &self.hooks),
        )
        .await;
        let store = self.store.clone();
        let now = Utc::now().timestamp();
        let (mut due, mut failed) = timeout_at(
            deadline,
            tokio::task::spawn_blocking(move || scan(&store, now, deadline)),
        )
        .await???;
        // Give threads that have waited longest a chance before frequent jobs.
        due.sort_by_key(|(_, journal)| journal.state.last_run.as_ref().map(|run| run.claimed_at));
        for (due_at, mut journal) in due.into_iter().take(MAX_RUNS_PER_TICK) {
            if Instant::now() + Duration::from_secs(5) >= deadline {
                failed = true;
                break;
            }
            if self
                .run(&mut journal, due_at, deadline, claim_until)
                .await
                .is_err()
            {
                failed = true;
            }
        }
        ensure!(!failed, "heartbeat scan or run failed");
        Ok(())
    }

    async fn run(
        &self,
        journal: &mut Journal,
        due_at: i64,
        deadline: Instant,
        claim_until: i64,
    ) -> Result<()> {
        let turn_id = uuid::Uuid::new_v4().to_string();
        let claimed_at = Utc::now().timestamp();
        journal.state.last_run = Some(Run {
            due_at,
            claimed_at,
            claim_until: Some(claim_until),
            turn_id: turn_id.clone(),
            status: Status::Running,
            reason: None,
        });
        if !journal.publish(&self.store)? {
            return Ok(());
        }
        let task = journal
            .state
            .schedule
            .as_ref()
            .context("missing schedule")?;
        let outcome = before_deadline(deadline, self.invoke(task, &turn_id, claimed_at)).await;
        let run = journal.state.last_run.as_mut().context("missing claim")?;
        // A lifecycle callback can time out after the turn committed.
        let outcome = if outcome.is_err() && committed(&self.store, task.thread_id, &turn_id)? {
            Ok(Ok(()))
        } else {
            outcome
        };
        let result = run.finish(outcome);
        ensure!(journal.publish(&self.store)?, "stale claim");
        result
    }

    async fn invoke(&self, task: &Schedule, turn_id: &str, now: i64) -> Result<()> {
        let envelope = heartbeat_input(
            &task.thread_id.to_string(),
            &timestamp(now)?,
            &task.instructions,
        )?;
        let mut remote = Mcp::open(self.provider.http.clone()).await?;
        // Muse: open first so the heartbeat uses the thread's
        // effective model (committed plus pending settings overlay).
        let (mut thread, _) = Thread::open(
            true,
            &json!({"threadId":task.thread_id, "excludeTurns":true}),
            Some(&self.store),
            &self.provider,
            self.hooks.clone(),
        )
        .await?;
        let provider = self.provider.for_turn()?;
        let model = provider.client_for(thread.effective_model()).await?;
        let result = match thread.check_writable() {
            Ok(()) => {
                turn::heartbeat(
                    &mut thread,
                    &model,
                    &mut remote,
                    turn_id,
                    envelope,
                    &provider,
                )
                .await
            }
            Err(error) => Err(error),
        };
        // A teardown callback cannot roll back a turn already committed to storage.
        let _ = self
            .hooks
            .lifecycle
            .session(task.thread_id, &model.model)
            .end()
            .await;
        result
    }
}

// timeout_at polls its inner future even when already expired. Do not
// start a turn if publishing its claim exhausted the shared budget.
async fn before_deadline<F: std::future::Future>(
    deadline: Instant,
    work: F,
) -> Result<F::Output, tokio::time::error::Elapsed> {
    timeout_at(deadline, async {
        if Instant::now() >= deadline {
            return std::future::pending().await;
        }
        work.await
    })
    .await
}

fn committed(store: &Store, id: ThreadId, turn_id: &str) -> Result<bool> {
    Ok(store
        .load_receipts(id)?
        .0
        .iter()
        .any(|turn| turn == turn_id))
}

// Read only the matching header, never the payload or provider error.
fn interruption(store: &Store, id: ThreadId, turn: &str) -> &'static str {
    use crate::journal::Phase;
    let Ok(journal) = crate::journal::Journal::open(store, id) else {
        return "interrupted-journal-unavailable";
    };
    match journal
        .active()
        .filter(|entry| entry.turn_id == turn)
        .map(|entry| entry.phase)
    {
        Some(Phase::Ready) => "interrupted-ready",
        Some(Phase::Running) => "interrupted-running",
        Some(Phase::Tools) => "interrupted-tools",
        Some(Phase::Committing) => "interrupted-committing",
        Some(Phase::Blocked) => "interrupted-blocked",
        None => "interrupted-no-matching-journal",
    }
}

fn scan(store: &Store, now: i64, deadline: Instant) -> Result<(Vec<(i64, Journal)>, bool)> {
    let mut due = Vec::new();
    let mut failed = false;
    for entry in fs::read_dir(store.heartbeat_root())? {
        if Instant::now() >= deadline {
            failed = true;
            break;
        }
        let result = (|| -> Result<()> {
            let name = entry?.file_name();
            let name = name.to_str().context("invalid schedule name")?;
            let id = ThreadId::from_string(name)?;
            ensure!(id.to_string() == name, "noncanonical thread ID");
            let mut journal = Journal::open(store, id)?;
            // A crash between committing the thread and writing the outcome
            // leaves an uncertain claim. Reconcile it without replaying tools.
            if !journal.state.busy(now)
                && let Some(run) = &mut journal.state.last_run
                && run.status == Status::Running
            {
                run.status = if committed(store, id, &run.turn_id)? {
                    Status::Completed
                } else {
                    let reason = interruption(store, id, &run.turn_id);
                    eprintln!(
                        "heartbeat turn={} status=Failed reason={reason}",
                        run.turn_id
                    );
                    run.reason = Some(reason.into());
                    Status::Failed
                };
                if !journal.publish(store)? {
                    return Ok(());
                }
            }
            if let Some(at) = journal.state.due(now)? {
                due.push((at, journal));
            }
            Ok(())
        })();
        failed |= result.is_err();
    }
    Ok((due, failed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::tests::{completed, messages, with_store};

    fn set(id: ThreadId) -> Value {
        json!({"threadId":id,"instructions":"check status","rrule":"FREQ=DAILY","startAt":60})
    }

    #[tokio::test]
    async fn exhausted_budget_never_starts_work() {
        let outcome =
            before_deadline(Instant::now(), async { panic!("started after cutoff") }).await;
        assert!(outcome.is_err());
    }

    #[tokio::test]
    async fn disconnected_request_does_not_cancel_tick() -> Result<()> {
        let (started, ready) = tokio::sync::oneshot::channel();
        let (resume, paused) = tokio::sync::oneshot::channel();
        let (published, outcome) = tokio::sync::oneshot::channel();
        {
            let request = drive_tick(async move {
                let _ = started.send(());
                paused.await?;
                let _ = published.send(());
                Ok(())
            });
            tokio::pin!(request);
            tokio::select! {
                result = &mut request => panic!("tick finished before release: {result:?}"),
                result = ready => result?,
            }
        } // Drop the request while the tick is suspended.
        assert!(resume.send(()).is_ok());
        tokio::time::timeout(Duration::from_secs(5), outcome).await??;
        Ok(())
    }

    #[tokio::test]
    async fn connected_request_receives_tick_result() -> Result<()> {
        drive_tick(async { Ok(()) }).await?;
        let error = drive_tick(async { anyhow::bail!("tick failure") }).await.unwrap_err();
        assert_eq!(error.to_string(), "tick failure");
        Ok(())
    }

    #[test]
    fn job_matches_scheduler() -> Result<()> {
        let manifest: serde_yaml::Value =
            serde_yaml::from_str(include_str!("../app.durable.edge.yaml"))?;
        let job = &manifest["jobs"][0];
        assert_eq!(job["name"], "heartbeat");
        assert_eq!(
            job["timeout"].as_str(),
            Some(format!("{JOB_SECONDS}s").as_str())
        );
        assert!(TICK_BUDGET > Duration::from_secs(300));
        assert!(TICK_BUDGET + Duration::from_secs(60) <= Duration::from_secs(JOB_SECONDS as u64));
        Ok(())
    }

    #[test]
    fn late_claim_survives_competing_scan_and_reports_interruption() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            manage(store, id, "heartbeat/set", &set(id))?;
            let deadline = Instant::now() + TICK_BUDGET;
            assert!(scan(store, 60, Instant::now())?.1);
            let mut rival = Journal::open(store, id)?;
            let mut owner = Journal::open(store, id)?;
            let turn_id = uuid::Uuid::new_v4().to_string();
            owner.state.last_run = Some(Run {
                due_at: 60,
                claimed_at: 400,
                claim_until: Some(60 + JOB_SECONDS),
                turn_id: turn_id.clone(),
                status: Status::Running,
                reason: None,
            });
            assert!(owner.publish(store)?);
            assert!(!rival.publish(store)?);
            let mut recovery = crate::journal::Journal::open(store, id)?;
            let entry = crate::journal::Entry {
                turn_id,
                revision: 0,
                phase: crate::journal::Phase::Blocked,
                lease_until: 800,
                attempts: 1,
                admission_only: false,
                checkpointed: true,
            };
            recovery.write(entry.clone(), Some(b"private tool data"))?;
            assert!(scan(store, 701, deadline)?.0.is_empty());
            assert!(Journal::open(store, id)?.state.busy(701));
            assert_eq!(
                interruption(store, id, "other"),
                "interrupted-no-matching-journal"
            );
            assert!(scan(store, 60 + JOB_SECONDS, deadline)?.0.is_empty());
            let state = Journal::open(store, id)?.state;
            let run = state.last_run.as_ref().unwrap();
            assert_eq!(run.status, Status::Failed);
            assert_eq!(run.reason.as_deref(), Some("interrupted-blocked"));
            assert_eq!(
                crate::journal::Journal::open(store, id)?.active(),
                Some(&entry)
            );
            assert_eq!(state.due(86460)?, Some(86460));
            Ok(())
        })
    }

    #[test]
    fn legacy_run_without_reason_is_readable() -> Result<()> {
        let old = json!({"dueAt":60,"claimedAt":61,"turnId":"old","status":"failed"});
        let run: Run = serde_json::from_value(old.clone())?;
        assert_eq!(json!(run), old);
        Ok(())
    }

    #[test]
    fn busy_consumes_only_this_occurrence_and_real_errors_still_fail() -> Result<()> {
        let mut state = State {
            schedule: Some(serde_json::from_value(set(ThreadId::new()))?),
            last_run: Some(Run {
                due_at: 60,
                claimed_at: 61,
                claim_until: None,
                turn_id: "busy".into(),
                status: Status::Running,
                reason: None,
            }),
        };
        let run = state.last_run.as_mut().unwrap();
        run.finish(Ok(Err(crate::recovery::PendingRecovery.into())))?;
        let saved = state.response();
        let last = &saved["heartbeat"]["lastRun"];
        assert_eq!(last["status"], "deferred");
        assert_eq!(last["reason"], "pending-recovery");
        assert_eq!(state.due(120)?, None);
        assert_eq!(state.due(86460)?, Some(86460));

        let run = state.last_run.as_mut().unwrap();
        let error = anyhow::anyhow!("pending recovery: private provider data");
        assert!(run.finish(Ok(Err(error))).is_err());
        assert_eq!(run.status, Status::Failed);
        assert_eq!(run.reason.as_deref(), Some("invoke-error"));
        run.finish(Ok(Ok(())))?;
        assert_eq!(run.status, Status::Completed);
        assert!(run.reason.is_none());
        Ok(())
    }

    #[test]
    fn cancelling_after_scan_wins_against_a_stale_claim() -> Result<()> {
        with_store(|store, id| {
            manage(store, id, "heartbeat/set", &set(id))?;
            let mut stale = Journal::open(store, id)?;
            assert_eq!(stale.state.due(60)?, Some(60));
            manage(store, id, "heartbeat/delete", &json!({"threadId":id}))?;
            assert!(!stale.publish(store)?);
            assert!(Journal::open(store, id)?.state.schedule.is_none());
            Ok(())
        })
    }

    #[test]
    fn abandoned_claim_is_never_replayed_even_after_recreation() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            manage(store, id, "heartbeat/set", &set(id))?;
            let mut journal = Journal::open(store, id)?;
            journal.state.last_run = Some(Run {
                due_at: 60,
                claimed_at: 61,
                claim_until: None,
                turn_id: uuid::Uuid::new_v4().to_string(),
                status: Status::Running,
                reason: None,
            });
            assert!(journal.publish(store)?);
            let deadline = Instant::now() + TICK_BUDGET;
            assert!(scan(store, 60 + JOB_SECONDS, deadline)?.0.is_empty());
            assert!(scan(store, 61 + JOB_SECONDS, deadline)?.0.is_empty());
            let journal = Journal::open(store, id)?;
            assert_eq!(journal.state.last_run.unwrap().status, Status::Failed);
            manage(store, id, "heartbeat/delete", &json!({"threadId":id}))?;
            manage(store, id, "heartbeat/set", &set(id))?;
            let state = Journal::open(store, id)?.state;
            assert_eq!(state.due(600)?, None);
            assert_eq!(state.due(60 + 86400)?, Some(60 + 86400));
            Ok(())
        })
    }

    #[test]
    fn committed_turn_reconciles_after_crash_before_acknowledgement() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            manage(store, id, "heartbeat/set", &set(id))?;
            let mut journal = Journal::open(store, id)?;
            let turn = completed(123);
            journal.state.last_run = Some(Run {
                due_at: 60,
                claimed_at: 60,
                claim_until: None,
                turn_id: turn["id"].as_str().unwrap().to_owned(),
                status: Status::Running,
                reason: None,
            });
            assert!(journal.publish(store)?);
            store.append(id, 0, &messages()?, &turn)?;
            let (due, failed) = scan(store, 60 + JOB_SECONDS, Instant::now() + TICK_BUDGET)?;
            assert!(!failed && due.is_empty());
            let state = Journal::open(store, id)?.state;
            assert_eq!(state.last_run.unwrap().status, Status::Completed);
            assert!(store.check_writable(id, 0, 0).is_err());
            Ok(())
        })
    }

    #[test]
    fn invalid_entry_does_not_starve_another_thread() -> Result<()> {
        with_store(|store, id| {
            manage(store, id, "heartbeat/set", &set(id))?;
            fs::create_dir(store.heartbeat_root().join("invalid"))?;
            let (due, failed) = scan(store, 60, Instant::now() + TICK_BUDGET)?;
            assert!(failed);
            assert_eq!(due.len(), 1);
            assert_eq!(due[0].0, 60);
            Ok(())
        })
    }
}
