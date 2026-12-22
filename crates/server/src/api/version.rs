//! 版本端点：`GET /api/version`（REQ-AMB-OBS-VERSION-ENDPOINT）。
//!
//! 响应体只含 `version` 与 `commit`，取编进二进制的 [`crate::version::SEMVER`] 与 [`crate::version::COMMIT`]，与
//! `amberlog --version` 一致。不经存储、元数据与指标。认证与 401 由认证一步给出；授权的路径一步要六种角色中任一角色
//! （REQ-AMB-AUTH-AUTHZ-V2-MATRIX-VERSION）。只在 `amberlog serve` 的路由里注册。

use axum::Router;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::json;

use crate::authz::{Access, Denied};
use crate::gateway::{ApiError, Endpoint};
use crate::version::{COMMIT, SEMVER};

pub fn routes() -> Router {
    Router::new().route("/api/version", Endpoint::new().get(handle).into())
}

async fn handle(access: Access, headers: HeaderMap) -> Response {
    match access.path_step(None, &headers) {
        Ok(()) => {}
        Err(Denied::Forbidden | Denied::Absent) => return ApiError::forbidden().into_response(),
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({ "version": SEMVER, "commit": COMMIT }).to_string(),
    )
        .into_response()
}
