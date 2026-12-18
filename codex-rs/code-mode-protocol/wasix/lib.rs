//! Share the native Code Mode protocol without generating gRPC bindings.
//! Import the source directory so the schema renderer resolves its own submodules.
#[path = "../src"]
mod native {
    pub mod catalog;
    pub mod description;
    pub mod host;
    pub mod json_schema_types;
    pub mod process_metrics;
    pub mod response;
    pub mod runtime;
    pub mod session;
    mod shared_catalog;
}

use native::{description, json_schema_types};

pub use native::catalog::ToolCatalogFormat;
pub use native::description::*;
pub use native::host;
pub use native::json_schema_types::{
    DEFAULT_INPUT_SCHEMA_MAX_BYTES, SchemaComposition, render_json_schema_to_typescript,
};
pub use native::process_metrics::*;
pub use native::response::*;
pub use native::runtime::*;
pub use native::session::*;

// The native crate declares these at its root alongside the gRPC module.
pub const PUBLIC_TOOL_NAME: &str = "exec";
pub const WAIT_TOOL_NAME: &str = "wait";
