//! 请求审计：
//!
//! - 写操作的 4xx/5xx 留痕（`http.error`），带响应体里的人类可读原因；
//! - **MCP 调用全量留痕**（`mcp.call`）：`docs/mcp-spec.md §7` 承诺了
//!   "每次工具调用一条审计，含 tool / latency / ip / result"，
//!   以前只有 handler 内部的业务动作（`job.suspend`）有记录，只读工具一条都没有，
//!   于是"AI 到底看了什么"这个问题在审计里答不出来。

#![allow(unused_imports)]
use std::sync::Arc;

use crate::state::AppState;

/// 写操作的失败也要进审计：越权、冲突、上游报错原来一条都不留。
pub(crate) async fn audit_failures(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let is_write = matches!(
        method,
        axum::http::Method::POST
            | axum::http::Method::PUT
            | axum::http::Method::PATCH
            | axum::http::Method::DELETE
    );
    // MCP 客户端只认 Bearer：与浏览器会话分开记，别把机器调用混进人工操作里。
    //
    // 这里用 `peek`（不扣 QPS）而不是 `user()`：`user()` 会走 `authenticate` 扣一次令牌，
    // 同一个请求在 handler 里还要再扣一次——等于把 token 的配额砍半。
    let mcp = crate::mcp_guard::is_mcp(req.headers());
    let ip = client_ip(req.headers());
    let actor = if mcp {
        match crate::mcp_guard::peek(&st, req.headers()).await {
            Ok(Some(t)) => Some(format!("mcp:{}", t.name)),
            _ => None,
        }
    } else if is_write {
        st.user(req.headers()).await
    } else {
        None
    };
    let started = std::time::Instant::now();
    let resp = next.run(req).await;

    if mcp {
        let latency = started.elapsed().as_millis();
        let status = resp.status().as_u16();
        st.audit(
            actor.as_deref().unwrap_or("mcp:unknown"),
            "mcp.call",
            &format!("{} {}", method, path),
            "",
            "",
            if status < 400 { "ok" } else { "error" },
            Some(format!("status={status} latencyMs={latency}")),
            ip.clone(),
        );
    }

    if is_write && resp.status().is_client_error() {
        let code = resp.status().as_u16();
        // 401/404 太吵（扫描器/敲错路径），只记真实的业务失败
        if code != 401 && code != 404 {
            // 把响应体里的人类可读原因也记下来：只写 status=400 等于没写
            let (parts, body) = resp.into_parts();
            let bytes = axum::body::to_bytes(body, 8 * 1024)
                .await
                .unwrap_or_default();
            let reason = serde_json::from_slice::<serde_json::Value>(&bytes)
                .ok()
                .and_then(|v| {
                    v.pointer("/error/message")
                        .and_then(|m| m.as_str())
                        .map(str::to_string)
                })
                .unwrap_or_default();
            st.audit(
                actor.as_deref().unwrap_or("anonymous"),
                "http.error",
                &path,
                "",
                "",
                "error",
                Some(if reason.is_empty() {
                    format!("status={code}")
                } else {
                    format!("status={code} {reason}")
                }),
                ip,
            );
            return axum::response::Response::from_parts(parts, axum::body::Body::from(bytes));
        }
    }
    resp
}

/// 取客户端 IP：优先反代头，其次 `X-Real-IP`。
///
/// 只用于审计展示，**不参与鉴权**：这些头可以被伪造，所以只写进审计、不据此做任何判断。
fn client_ip(headers: &axum::http::HeaderMap) -> Option<String> {
    let raw = headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
        .or_else(|| {
            headers
                .get("x-real-ip")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        });
    raw
}
