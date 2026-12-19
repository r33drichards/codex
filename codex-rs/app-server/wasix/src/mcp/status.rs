//! Wire format for ListMcpServerStatusParams and the inventory of one socket.
use super::{Connection, Mcp};
use anyhow::{Result, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeSet;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Detail {
    Full,
    ToolsAndAuthOnly,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Params {
    cursor: Option<String>,
    limit: Option<u32>,
    detail: Option<Detail>,
    server_name: Option<String>,
    connector_id: Option<String>,
    environment_id: Option<String>,
    thread_id: Option<String>,
}

impl Connection {
    fn status(&self, params: &Params) -> Value {
        let mut tools = self.tools.clone();
        if let Some(id) = params.connector_id.as_deref() {
            tools.retain(|_, tool| {
                tool["_meta"]["connector_id"] == id || tool["_meta"]["connectorId"] == id
            });
        }
        let resources = match params.detail {
            Some(Detail::ToolsAndAuthOnly) => &[][..],
            _ => self.resources.as_slice(),
        };
        let auth = if self.server.oauth.is_some() {
            "oAuth"
        } else if self.server.authenticated() {
            "bearerToken"
        } else {
            "unsupported"
        };
        json!({
            "name":self.server.name, "tools":tools, "resources":resources, "resourceTemplates":[],
            "authStatus":auth, "runtimeStatus":"connected", "environmentId":null,
            "pluginId":self.plugin.as_ref().map(|p| &p.id),
            "httpOrigin":self.server.url.origin().ascii_serialization(),
            "httpUrl":null, "serverInfo":self.server_info, "serverCapabilities":self.capabilities,
            "toolListMeta":self.tool_list_meta, "toolsError":null,
        })
    }
}

impl Mcp {
    pub fn status(&self, params: &Value) -> Result<Value> {
        let params: Params = if params.is_null() {
            Params::default()
        } else {
            serde_json::from_value(params.clone())?
        };
        ensure!(
            params.environment_id.is_none(),
            "no environment-specific registrations"
        );
        // The WASIX catalog belongs to the socket and is shared by its threads.
        if let Some(thread) = &params.thread_id {
            uuid::Uuid::parse_str(thread)?;
        }
        let names = self
            .servers
            .iter()
            .filter(|(_, server)| server.enabled())
            .map(|(name, _)| name)
            .chain(self.browser.keys())
            .filter(|name| {
                params
                    .server_name
                    .as_ref()
                    .is_none_or(|selected| *name == selected)
            })
            .collect::<BTreeSet<_>>();
        let total = names.len();
        let start = params
            .cursor
            .as_deref()
            .map(str::parse::<usize>)
            .transpose()?
            .unwrap_or(0);
        ensure!(start <= total, "cursor exceeds server count");
        let limit = params.limit.map_or(total, |limit| limit.max(1) as usize);
        let end = start.saturating_add(limit).min(total);
        let data: Vec<Value> = names.into_iter().skip(start).take(limit).map(|name| {
            if let Some(server) = self.servers.get(name) {
                return server.status(&params);
            }
            json!({"name":name, "tools":{}, "resources":[], "resourceTemplates":[],
                "authStatus":"notLoggedIn", "runtimeStatus":"authenticationRequired",
                "environmentId":null, "pluginId":null, "httpUrl":null,
                "httpOrigin":self.browser[name].url.origin().ascii_serialization(),
                "serverInfo":null, "serverCapabilities":null, "toolListMeta":null, "toolsError":null,
            })
        }).collect();
        Ok(json!({"data":data,"nextCursor":(end < total).then(||end.to_string())}))
    }

    pub fn startup_notices(&self) -> Vec<Value> {
        self.servers
            .iter()
            .filter(|(_, server)| server.enabled())
            .map(|(name, _)| {
                json!({"method":"mcpServer/startupStatus/updated","params":{
                    "name":name,"threadId":null,"environmentId":null,
                    "status":"ready","durationMs":null,"error":null,"failureReason":null
                }})
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pagination_rejects_invalid_requests() -> Result<()> {
        let mcp = Mcp::empty();
        for params in [
            json!({"detail":"reduced"}),
            json!({"cursor":"not-a-number"}),
            json!({"cursor":"1"}),
            json!({"limit":-1}),
            json!({"environmentId":"local"}),
            json!({"threadId":"not-a-thread"}),
        ] {
            assert!(mcp.status(&params).is_err());
        }
        assert_eq!(
            mcp.status(&json!({"limit":0}))?,
            json!({"data":[],"nextCursor":null})
        );
        Ok(())
    }
}
