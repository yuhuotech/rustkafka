pub(crate) mod cluster;
pub(crate) mod groups;
pub(crate) mod health;
pub(crate) mod messages;
pub(crate) mod topics;

use axum::Json;
use axum::http::StatusCode;
use rk_common::RkResult;
use rk_metadata::MetadataApplyResult;
use serde_json::Value;

/// Maps a Raft `propose` result into an HTTP status + JSON body, running `on_ok` when applied.
pub(crate) fn raft_result_to_json(
    res: RkResult<MetadataApplyResult>,
    ok_status: StatusCode,
    on_ok: impl FnOnce(MetadataApplyResult) -> Value,
) -> (StatusCode, Json<Value>) {
    match res {
        Ok(MetadataApplyResult::Error(code, msg)) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error_code": code.code(), "message": msg })),
        ),
        Ok(applied) => (ok_status, Json(on_ok(applied))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}
