#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

//! Strictly decoupled Tauri 2 shell (AGENTS.md §1.5):
//! Contains ZERO microkernel logic — only forwards UI calls to `capyd` via local IPC.

use capy_core::CapyPaths;
use capy_gateway::ipc_call;
use serde_json::Value;

fn ipc_endpoint() -> String {
    let paths = CapyPaths::resolve();
    std::fs::read_to_string(paths.ipc_meta_file())
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| paths.default_ipc_endpoint())
}

#[tauri::command]
async fn capy_ipc(method: String, params: Value) -> Result<Value, String> {
    ipc_call(&ipc_endpoint(), &method, params)
        .await
        .map_err(|e| e.to_string())
}

fn main() {
    tauri::Builder::default()
        .invoke_handler(tauri::generate_handler![capy_ipc])
        .run(tauri::generate_context!())
        .expect("error while running Capy Desktop");
}
