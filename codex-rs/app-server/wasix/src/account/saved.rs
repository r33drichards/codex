//! Experimental saved device logins. The selection is a preference for new
//! connections. A live connection, including its workers, stays bound to the
//! same principal until an explicit switch.
use super::{Account, Login, State, session::updated};
use crate::{
    Provider,
    storage::{Store, directory},
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{fs, sync::Arc};
use uuid::Uuid;

pub(crate) struct Binding {
    pub provider: Provider,
    pub store: Option<Store>,
}

impl State {
    pub(super) fn add(&mut self, login: Login) -> Result<()> {
        let primary = self.active.as_ref().context("signed out")?;
        ensure!(
            self.other.is_none() && primary.owner != login.owner,
            "duplicate or full"
        );
        self.other = Some(login);
        Ok(())
    }

    fn listing(&self, selection: Option<[u8; 32]>) -> Value {
        let mut active = None;
        let mut sessions = Vec::new();
        for login in self.active.iter().chain(&self.other) {
            let selected = Some(login.owner) == selection.or(self.owner);
            if selected {
                active = Some(login.generation);
            }
            sessions.push(json!({
                "sessionId":login.generation, "email":login.email, "userId":login.user_id,
                "displayName":null, "imageUrl":null, "lastUsedAt":login.rotated_at,
                "isActive":selected, "selectedWorkspaceAccountId":login.account_id,
                "workspaces":[{
                    "accountId":login.account_id,"name":null,"imageUrl":null,"kind":null,
                    "isDeactivated":false, "isFedrampCompliantWorkspace":false,
                    "canAccessWithSession":true
                }]
            }));
        }
        json!({"supportsChatgptAccountSwitching":true,"activeSessionId":active,"sessions":sessions})
    }

    fn target(&self, id: Uuid, workspace: &str) -> Result<&Login> {
        self.active
            .iter()
            .chain(&self.other)
            .find(|l| l.generation == id && l.account_id == workspace)
            .context("unknown account session or workspace")
    }
}

impl Account {
    pub(super) fn bound<'s>(&self, state: &'s State) -> Option<&'s Login> {
        match self.secondary {
            Some(owner) => state.other.as_ref().filter(|l| l.owner == owner),
            None => state.active.as_ref(),
        }
    }

    pub(crate) fn primary(&self) -> bool {
        self.secondary.is_none()
    }

    pub(super) async fn sessions(&self) -> Result<Value> {
        ensure!(self.switching);
        Ok(self.vault.lock().await?.state.listing(self.secondary))
    }

    // Secondary thread records must never be visible to the primary's
    // scheduler, recovery worker or webhook handler, or vice versa.
    fn bind(
        &self,
        base: &Provider,
        store: Option<&Store>,
        secondary: Option<[u8; 32]>,
    ) -> Result<Binding> {
        let mut provider = base.clone();
        let mut account = self.clone();
        account.secondary = secondary;
        provider.account = Some(Arc::new(account));
        let store = match (store, secondary) {
            (Some(store), Some(owner)) => {
                let suffix = owner.iter().map(|b| format!("{b:02x}")).collect::<String>();
                let dir = store
                    .root()
                    .parent()
                    .context("missing volume")?
                    .join(format!("codex-saved-{suffix}"));
                match fs::create_dir(&dir) {
                    Ok(()) => (),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
                    Err(e) => return Err(e.into()),
                }
                directory(&dir)?;
                Some(Store::new(dir)?)
            }
            _ => store.cloned(),
        };
        Ok(Binding { provider, store })
    }

    pub(crate) async fn secondary_binding(
        &self,
        base: &Provider,
        store: Option<&Store>,
        selected_only: bool,
    ) -> Result<Option<Binding>> {
        if !self.switching || !self.primary() {
            return Ok(None);
        }
        let state = &self.vault.lock().await?.state;
        if selected_only && !state.selected_other {
            return Ok(None);
        }
        state
            .other
            .as_ref()
            .map(|l| self.bind(base, store, Some(l.owner)))
            .transpose()
    }

    pub(crate) async fn switch(
        &self,
        base: &Provider,
        store: Option<&Store>,
        params: &Value,
    ) -> Result<(Binding, Value, Value)> {
        ensure!(self.switching);
        let id = Uuid::parse_str(params["sessionId"].as_str().context("missing id")?)?;
        let workspace = params["accountId"].as_str().context("missing workspace")?;
        let binding = {
            let guard = self.vault.lock().await?;
            let target = guard.state.target(id, workspace)?;
            let secondary = (guard.state.owner != Some(target.owner)).then_some(target.owner);
            self.bind(base, store, secondary)?
        };
        let account = binding
            .provider
            .account
            .as_ref()
            .context("missing account")?;
        // A failed refresh or workspace check leaves the old selection intact.
        account.validate_selection(id).await?;
        let mut guard = self.vault.lock().await?;
        let notice = updated(Some(guard.state.target(id, workspace)?));
        guard.state.selected_other = account.secondary.is_some();
        guard.save()?;
        let listing = guard.state.listing(account.secondary);
        Ok((binding, listing, notice))
    }
}
