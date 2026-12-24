//! Keep volume scans off the connection's turn/control loop. Both search
//! variants support cancellation between files and share the same sort/page.
use crate::{error, storage::Store};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

struct Scan {
    id: Value,
    streaming: bool,
    cancel: CancellationToken,
}

impl Drop for Scan {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

pub(crate) struct Scans {
    jobs: Vec<Scan>,
    tx: mpsc::Sender<Value>,
    rx: mpsc::Receiver<Value>,
}

impl Scans {
    pub fn new() -> Self {
        let (tx, rx) = mpsc::channel(16);
        Self {
            jobs: vec![],
            tx,
            rx,
        }
    }

    pub fn pending(&self) -> bool {
        !self.jobs.is_empty()
    }

    pub fn start(
        &mut self,
        store: &Store,
        id: &Value,
        params: &Value,
        streaming: bool,
    ) -> Option<Value> {
        if self.jobs.len() >= 4 || self.jobs.iter().any(|job| job.id == *id) {
            return Some(error(
                id,
                -32000,
                "Search limit reached or request ID in use",
            ));
        }
        let cancel = CancellationToken::new();
        self.jobs.push(Scan {
            id: id.clone(),
            streaming,
            cancel: cancel.clone(),
        });
        let (store, id, params, tx) = (store.clone(), id.clone(), params.clone(), self.tx.clone());
        tokio::task::spawn_blocking(move || {
            let result = super::scan(&store, &params, true, |row| {
                anyhow::ensure!(!cancel.is_cancelled(), "search canceled");
                if streaming && let Some(row) = row {
                    let _ = tx.try_send(json!({
                        "method":"thread/search/partial",
                        "params":{"requestId":id,"data":[row]}
                    }));
                }
                Ok(())
            });
            let reply = match result {
                Ok(page) => json!({"id":id,"result":page}),
                Err(_) => error(&id, -32602, "Invalid thread search or unavailable history"),
            };
            let _ = tx.blocking_send(reply);
        });
        None
    }

    pub fn cancel(&self, id: &Value, target: &Value, streaming: bool) -> Value {
        if !target.is_string() && !target.is_i64() {
            return error(id, -32602, "Invalid search request ID");
        }
        if let Some(job) = self
            .jobs
            .iter()
            .find(|j| j.id == *target && j.streaming == streaming)
        {
            job.cancel.cancel();
        }
        json!({"id":id,"result":{}})
    }

    pub async fn next(&mut self) -> Value {
        loop {
            let msg = self.rx.recv().await.expect("connection holds sender");
            if let Some(id) = msg.get("id") {
                if let Some(index) = self.jobs.iter().position(|j| j.id == *id) {
                    let job = self.jobs.swap_remove(index);
                    if job.cancel.is_cancelled() {
                        return error(id, -32000, "Search canceled");
                    }
                }
                return msg;
            }
            if self
                .jobs
                .iter()
                .any(|j| j.id == msg["params"]["requestId"] && !j.cancel.is_cancelled())
            {
                return msg;
            }
        }
    }
}
