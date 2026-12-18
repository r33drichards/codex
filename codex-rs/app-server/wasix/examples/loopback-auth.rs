// Build the same server as a separate loopback-only test binary. It cannot
// overwrite the WASM entry point selected by the deployment manifest.
include!("../src/main.rs");
