//! MCP 写操作审批（见 `docs/mcp-spec.md §4`）。
//!
//! 浏览器会话里批准/拒绝；批准时生成一次性 token（只回显一次），
//! MCP 侧把它放进 `X-FlinkOps-Approval` 头重试同一个调用。
use std::sync::Arc;

use axum::extract::{Path, Query, State};

use axum::response::sse::{Event, KeepAlive, Sse};
use axum::Json;
use flinkops_types::{Error, Result};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::{ApiError, ApiResult};
use crate::extract::{AuthUser, RequireWrite};
use crate::mcp_guard::sha256_hex;
use crate::state::AppState;

#[derive(Deserialize)]
pub struct ListQuery {
    pub status: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Decision {
    /// approve | reject
    pub decision: String,
}

pub async fn list(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    Query(q): Query<ListQuery>,
) -> ApiResult<Json<Value>> {
    let AuthUser { headers, .. } = u;
    // 审批列表含"谁要删哪个作业"：平台级信息，只有 admin 能看
    st.require_admin(&headers).await.map_err(ApiError)?;
    let items: Vec<Value> = st
        .store
        .list_mcp_approvals(q.status.as_deref())
        .await?
        .into_iter()
        .map(|a| {
            let expired =
                a.status == "pending" && crate::mcp_guard::approval_expired(&a.created_at);
            json!({
                "id": a.id,
                "tool": a.tool,
                "action": a.tool,
                "target": a.target,
                "argsHash": a.args_hash,
                // 来源：mcp（机器 Token）| web（浏览器会话）
                "channel": a.channel,
                "risk": crate::approval::risk_of(&a.tool),
                "actor": a.actor,
                "tokenId": a.token_id,
                "status": a.status,
                "expired": expired,
                "createdAt": a.created_at,
                "decidedAt": a.decided_at,
                "decidedBy": a.decided_by,
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

pub async fn decide(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    w: RequireWrite,
    Path(id): Path<String>,
    Json(req): Json<Decision>,
) -> ApiResult<Json<Value>> {
    let AuthUser { user, headers, .. } = u;
    let _w = w;

    // 审批必须来自**人工会话**：机器 Token 能自己发起高危动作、又能自己批自己的，
    // 这道闸门就只剩一次往返的成本（security-audit 的 critical 项）。
    if crate::mcp_guard::is_mcp(&headers) {
        return Err(ApiError(Error::Forbidden(
            "审批必须由浏览器会话中的人工完成，不接受 API Token（否则机器可自批自的高危操作）"
                .into(),
        )));
    }

    let Some(approval) = st.store.get_mcp_approval(&id).await? else {
        return Err(ApiError(Error::NotFound(format!("审批 {id} 不存在"))));
    };
    // 超过窗口就不再受理：避免"放着不管，第二天点批准"
    if approval.status == "pending" && crate::mcp_guard::approval_expired(&approval.created_at) {
        return Err(ApiError(Error::Conflict(format!(
            "该审批已超过 {}s 窗口，请让发起方重新调用",
            crate::mcp_guard::APPROVAL_TTL_SECS
        ))));
    }
    let approve = match req.decision.as_str() {
        "approve" => true,
        "reject" => false,
        other => {
            return Err(ApiError(Error::BadRequest(format!(
                "decision 只能是 approve / reject，收到 {other}"
            ))))
        }
    };

    // 自己批自己：默认允许但明确标记（单账号安装下禁止自审等于把高危动作锁死），
    // `FLINKOPS_APPROVAL_SELF=forbid` 时才是真的职责分离。
    let self_approved = approve && approval.actor == user;
    if self_approved && !st.cfg.approval_self {
        st.audit(
            &user,
            "approval.decide",
            &id,
            "",
            "",
            "denied",
            Some("self_approval_forbidden".into()),
            None,
        );
        return Err(ApiError(Error::Forbidden(format!(
            "不能审批自己发起的变更（{id} 由 {user} 发起）；需要另一个管理员批准，\
             或去掉 FLINKOPS_APPROVAL_SELF=forbid"
        ))));
    }

    let mut token: Option<String> = None;
    let ok = if approve {
        let raw = format!("apv_{}", uuid::Uuid::new_v4().simple());
        let done = st
            .store
            .approve_mcp_approval(&id, &user, &sha256_hex(&raw))
            .await?;
        if done {
            token = Some(raw);
        }
        done
    } else {
        st.store.reject_mcp_approval(&id, &user).await?
    };
    st.audit(
        &user,
        "approval.decide",
        &id,
        "",
        "",
        if ok { "ok" } else { "denied" },
        Some(format!(
            "{} channel={} selfApproved={self_approved}",
            req.decision, approval.channel
        )),
        None,
    );
    if !ok {
        return Err(ApiError(Error::Conflict(
            "该审批不是 pending 状态（可能已被处理/过期）".into(),
        )));
    }
    let _ = st.approvals_tx.send(
        json!({
            "type": "decided",
            "id": id,
            "decision": req.decision,
            "by": user,
            "selfApproved": self_approved,
        })
        .to_string(),
    );
    Ok(Json(json!({
        "ok": true,
        "approvalToken": token,
        "channel": approval.channel,
        "selfApproved": self_approved,
        "note": match (approve, approval.channel.as_str()) {
            (false, _) => "已拒绝".to_string(),
            // Web 通道不需要把 token 抄给谁：批准后由发起人重放同一个请求即可
            (true, "web") => "已批准：发起人重新点一次同一个操作即可（动作/参数/目标必须完全一致，一次有效）".to_string(),
            (true, _) => "把 approvalToken 放进 X-FlinkOps-Approval 头重试，一次有效".to_string(),
        },
    })))
}

/// 审批事件流（SSE）：`GET /api/approvals/stream`。
///
/// 用 Cookie 鉴权（EventSource 天然带同源 Cookie）；浏览器断线会自动重连。
/// 事件：`hello`（建连确认）、`approval`（payload = `{type: pending|decided, …}`）。
pub async fn stream(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
) -> ApiResult<Sse<impl futures::Stream<Item = std::result::Result<Event, std::convert::Infallible>>>>
{
    let AuthUser { .. } = u;
    let rx = st.approvals_tx.subscribe();

    let tail = futures::stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok(msg) => return Some((Ok(Event::default().event("approval").data(msg)), rx)),
                // 被丢弃的旧消息直接跳过，不要断开连接
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    let head =
        futures::stream::once(async { Ok(Event::default().event("hello").data(r#"{"ok":true}"#)) });
    Ok(Sse::new(head.chain(tail)).keep_alive(KeepAlive::default()))
}

pub fn _unused(_: Result<()>) {}
