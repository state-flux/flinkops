//! 审计日志：分页 + 过滤 + CSV 导出。
//!
//! 原来只有"最近 200 条"：合规审计要按人/动作/时间翻，事故复盘要导出给对方。
use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;

use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

const DEFAULT_LIMIT: i64 = 200;

fn csv_escape(v: &str) -> String {
    // CSV/公式注入：以 `= + - @ \t \r` 开头的单元格会被 Excel/Sheets 当公式执行。
    // 审计里的 ip 列来自客户端可控的 X-Forwarded-For，导出后打开就是一次客户端 RCE 面。
    let needs_formula_guard = v
        .chars()
        .next()
        .map(|c| matches!(c, '=' | '+' | '-' | '@' | '\t' | '\r'))
        .unwrap_or(false);
    let body = if needs_formula_guard {
        // 前置单引号是 Excel 认可的"这是文本"写法，且不改变可读内容
        format!("'{v}")
    } else {
        v.to_string()
    };
    if body.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", body.replace('"', "\"\""))
    } else {
        body
    }
}

pub async fn list(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Response> {
    let _ = st.require_admin(&headers).await.map_err(ApiError)?;

    let action = q.get("action").map(String::as_str);
    let actor = q.get("actor").map(String::as_str);
    let result = q.get("result").map(String::as_str);
    let namespace = q.get("namespace").map(String::as_str);
    let keyword = q.get("q").map(String::as_str);
    let since = q.get("since").map(String::as_str);
    let limit = q
        .get("limit")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(DEFAULT_LIMIT);
    let offset = q
        .get("offset")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);

    let filter = flinkops_store::AuditFilter {
        action: action.map(str::to_string),
        actor: actor.map(str::to_string),
        result: result.map(str::to_string),
        namespace: namespace.map(str::to_string),
        keyword: keyword.map(str::to_string),
        since: since.map(str::to_string),
        limit,
        offset,
    };
    let (items, total) = st.store.list_audit_filtered(&filter).await?;

    if q.get("format").map(|f| f == "csv").unwrap_or(false) {
        let mut out = String::from("\u{feff}");
        out.push_str("ts,actor,action,target,cluster,namespace,result,ip,detail\n");
        for e in &items {
            out.push_str(&format!(
                "{},{},{},{},{},{},{},{},{}\n",
                csv_escape(&e.ts),
                csv_escape(&e.actor),
                csv_escape(&e.action),
                csv_escape(&e.target),
                csv_escape(&e.cluster),
                csv_escape(&e.namespace),
                csv_escape(&e.result),
                csv_escape(e.ip.as_deref().unwrap_or("")),
                csv_escape(e.detail.as_deref().unwrap_or("")),
            ));
        }
        return Ok((
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/csv; charset=utf-8"),
                (
                    header::CONTENT_DISPOSITION,
                    "attachment; filename=\"flinkops-audit.csv\"",
                ),
            ],
            out,
        )
            .into_response());
    }

    Ok(Json(json!({
        "items": items,
        "count": items.len(),
        "total": total,
        "limit": limit,
        "offset": offset,
    }))
    .into_response())
}
