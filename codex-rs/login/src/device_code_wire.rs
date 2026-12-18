//! ChatGPT device-code protocol shared by native login and the WASIX app server.
//! Keep this module independent of either runtime's HTTP and storage clients.

use serde::Deserialize;
use serde::Serialize;
use serde::de;
use serde::de::Deserializer;
use std::time::Duration;

pub const CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
pub(crate) const USER_CODE_PATH: &str = "/api/accounts/deviceauth/usercode";
pub(crate) const TOKEN_POLL_PATH: &str = "/api/accounts/deviceauth/token";
pub(crate) const VERIFICATION_PATH: &str = "/codex/device";
pub(crate) const CALLBACK_PATH: &str = "/deviceauth/callback";
pub(crate) const POLL_TIMEOUT: Duration = Duration::from_secs(15 * 60);

pub(crate) fn poll_pending(status: u16) -> bool {
    matches!(status, 403 | 404)
}

#[derive(Serialize)]
pub(crate) struct UserCodeReq<'a> {
    pub client_id: &'a str,
}

#[derive(Deserialize)]
pub(crate) struct UserCodeResp {
    pub device_auth_id: String,
    #[serde(alias = "usercode")]
    pub user_code: String,
    #[serde(default, deserialize_with = "deserialize_interval")]
    pub interval: u64,
}

fn deserialize_interval<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    s.trim().parse::<u64>().map_err(de::Error::custom)
}

#[derive(Serialize)]
pub(crate) struct TokenPollReq<'a> {
    pub device_auth_id: &'a str,
    pub user_code: &'a str,
}

#[derive(Deserialize)]
pub(crate) struct CodeSuccessResp {
    pub authorization_code: String,
    pub code_challenge: String,
    pub code_verifier: String,
}
