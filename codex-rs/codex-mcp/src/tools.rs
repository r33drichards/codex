//! MCP tool metadata, filtering, and name normalization.
//!
//! Raw MCP tool identities must be preserved for protocol calls, while
//! model-visible tool names must be sanitized, deduplicated, and kept within API
//! limits. This module owns that translation as well as the shared [`ToolInfo`]
//! type.

use std::collections::HashMap;
use std::collections::HashSet;

use codex_config::McpServerConfig;
use codex_protocol::ToolName;
use rmcp::model::Tool;
use serde::Deserialize;
use serde::Serialize;
use tracing::warn;

use crate::McpServerExposure;
use crate::McpServerKey;
use crate::mcp::tool_names;
use crate::mcp::tool_names::ToolNameInput;

const MAX_TOOL_NAME_LENGTH: usize = 128;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolInfo {
    /// Exact registration identity, serialized with the legacy flattened fields.
    #[serde(flatten)]
    pub server_key: McpServerKey,
    /// Whether calls routed to this server may run in parallel.
    #[serde(default)]
    pub supports_parallel_tool_calls: bool,
    /// MCP server origin used for telemetry and diagnostics, when known.
    #[serde(default)]
    pub server_origin: Option<String>,
    /// Model-visible tool name used in Responses API tool declarations.
    #[serde(rename = "tool_name", alias = "callable_name")]
    pub callable_name: String,
    /// Model-visible namespace used for deferred tool loading.
    #[serde(rename = "tool_namespace", alias = "callable_namespace")]
    pub callable_namespace: String,
    /// Model-visible namespace description.
    // Keep the old serialized field name readable for cached ToolInfo values.
    #[serde(default, alias = "connector_description")]
    pub namespace_description: Option<String>,
    /// Raw MCP tool definition; `tool.name` is sent back to the MCP server.
    pub tool: Tool,
    /// Optional provided-file fields accepted by each declared `openai/fileParams`
    /// argument. This is derived from the raw MCP schema before file arguments are
    /// masked as local paths for the model.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub openai_file_input_optional_fields: HashMap<String, Vec<String>>,
    pub connector_id: Option<String>,
    pub connector_name: Option<String>,
    #[serde(default)]
    pub plugin_display_names: Vec<String>,
}

impl ToolInfo {
    /// The model-facing error when this advertised tool cannot be called.
    pub fn unavailable_to_model_error(&self) -> anyhow::Error {
        anyhow::anyhow!(
            "MCP tool `{}/{}` is not available to the model",
            self.server_name(),
            self.tool.name
        )
    }

    /// Runtime identity, independent of the shortened name shown to the model.
    pub fn server_key(&self) -> &McpServerKey {
        &self.server_key
    }

    pub fn server_name(&self) -> &str {
        self.server_key.name()
    }

    pub fn canonical_tool_name(&self) -> ToolName {
        ToolName::namespaced(self.callable_namespace.clone(), self.callable_name.clone())
    }
}

/// A tool is allowed to be used if both are true:
/// 1. enabled is None (no allowlist is set) or the tool is explicitly enabled.
/// 2. The tool is not explicitly disabled.
#[derive(Default, Clone)]
pub(crate) struct ToolFilter {
    pub(crate) enabled: Option<HashSet<String>>,
    pub(crate) disabled: HashSet<String>,
}

impl ToolFilter {
    pub(crate) fn from_config(cfg: &McpServerConfig) -> Self {
        let enabled = cfg
            .enabled_tools
            .as_ref()
            .map(|tools| tools.iter().cloned().collect::<HashSet<_>>());
        let disabled = cfg
            .disabled_tools
            .as_ref()
            .map(|tools| tools.iter().cloned().collect::<HashSet<_>>())
            .unwrap_or_default();

        Self { enabled, disabled }
    }

    pub(crate) fn allows(&self, tool_name: &str) -> bool {
        if let Some(enabled) = &self.enabled
            && !enabled.contains(tool_name)
        {
            return false;
        }

        !self.disabled.contains(tool_name)
    }
}

pub(crate) fn filter_tools(tools: Vec<ToolInfo>, filter: &ToolFilter) -> Vec<ToolInfo> {
    tools
        .into_iter()
        .filter(|tool| filter.allows(&tool.tool.name))
        .collect()
}

/// Returns MCP tools with model-visible names normalized.
///
/// Raw MCP server/tool names are kept on each [`ToolInfo`] for protocol calls, while
/// `callable_namespace` / `callable_name` are sanitized and, when necessary, hashed so
/// every model-visible name is unique and <= 128 bytes.
///
/// When `prefix_mcp_tool_names` is true, the historical `mcp__` namespace
/// prefix is added except for tools from `non_prefixed_mcp_tool_servers`.
#[tracing::instrument(name = "mcp.binding.normalize_tools", skip_all)]
pub(crate) fn normalize_tools_for_model_with_prefix<I>(
    tools: I,
    prefix_mcp_tool_names: bool,
    non_prefixed_mcp_tool_servers: &[String],
    exposure: McpServerExposure,
) -> Vec<ToolInfo>
where
    I: IntoIterator<Item = ToolInfo>,
{
    tool_names::normalize(
        tools,
        |tool| ToolNameInput {
            server: tool.server_name(),
            environment: exposure.environment_id(tool.server_key()),
            namespace: &tool.callable_namespace,
            connector_id: tool.connector_id.as_deref(),
            callable_name: &tool.callable_name,
            raw_name: &tool.tool.name,
            with_prefix: prefix_mcp_tool_names
                && !non_prefixed_mcp_tool_servers
                    .iter()
                    .any(|name| name == tool.server_name()),
        },
        MAX_TOOL_NAME_LENGTH,
        |name| warn!("skipping duplicated tool {name}"),
    )
    .into_iter()
    .map(|(mut tool, namespace, name)| {
        tool.callable_namespace = namespace;
        tool.callable_name = name;
        tool
    })
    .collect()
}
