//! 高危变更的审批策略：把"MCP 专用的一次性审批"扩展成对**任何人**都生效的统一闸门。
//!
//! ## 为什么必须统一
//!
//! 改造前 `gate()` 只挂在 MCP 那条路径上（17 处调用），而真正危险的动作——
//! 删除、取消、回滚、恢复、换镜像——走的是普通浏览器会话。结果是
//! **AI 客户端被管得比人还严**，安全模型是反的。
//!
//! ## 两条通道，同一张表
//!
//! - **mcp**：Bearer Token → `mcp_guard::gate_write` 管（scope + 资源范围 + 审批 token）。
//!   本模块对 Bearer 请求直接放行，否则同一个动作会被要求批两次。
//! - **web**：Cookie 会话 → 本模块管。批准后**重放同一个请求**即生效
//!   （动作 + 参数哈希 + 目标三者完全一致才算同一次变更），不需要审批人把
//!   token 抄给申请人；一次性语义由 `approved → used` 原子切换保证。
//!
//! MCP 也接受 `X-FlinkOps-Approval` 显式 token（脚本场景），两条路可以并存。
//!
//! ## 自审策略
//!
//! `decided_by == actor`（自己批自己）默认**允许但标记**：平台默认是单账号安装，
//! 禁止自审会让高危动作在没有任何第二个人时彻底做不了。要真正的职责分离，
//! 设 `FLINKOPS_APPROVAL_SELF=forbid`。
use std::sync::Arc;

use axum::http::HeaderMap;
use flinkops_types::{Error, Result};
use serde_json::Value;

use crate::mcp_guard::{args_hash, is_mcp, sha256_hex};
use crate::state::AppState;

/// 与 MCP 共用同一个头：脚本、UI、AI 客户端都用它重放审批后的请求。
pub const APPROVAL_HEADER: &str = "x-flinkops-approval";
/// 审批窗口：超过它的批准一律作废（避免"上周批的今天还能用"）。
pub const TTL_SECS: i64 = 300;

/// 需要二次确认的动作 → 风险说明（原文进 409 的 message，用户能看懂为什么被拦）。
pub const HIGH_RISK: &[(&str, &str)] = &[
    (
        "job.delete",
        "删除 FlinkDeployment：K8s 对象与 operator 记录的检查点/快照历史一起消失",
    ),
    (
        "job.cancel",
        "取消：把 upgradeMode 切成 stateless，此后不再产生新快照",
    ),
    ("job.rollback", "回滚镜像：会触发一次 savepoint 升级流程"),
    (
        "job.restore",
        "从 savepoint 恢复：先挂起再重建，期间作业不可用",
    ),
    ("job.upgrade", "更换镜像：触发完整的状态迁移"),
    ("job.scale", "大幅扩缩容：改变并行度会重建状态映射"),
    // ---- security-audit 补登：这几条之前**不在**高危及表里，
    // 于是 handler 里写着"需审批"的 approval::require 直接走 NotNeeded（等于没闸）。
    (
        "storage.delete",
        "删除 PVC：checkpoint/savepoint 数据不可恢复",
    ),
    (
        "namespace.quota",
        "下发 ResourceQuota/LimitRange：可能冻结整个命名空间的作业",
    ),
    (
        "namespace.network_policy",
        "下发 NetworkPolicy：配错会切断 Flink 的 JM↔TM 通信",
    ),
    (
        "observability.podmonitor",
        "下发 PodMonitor：改变指标采集范围",
    ),
    ("job.update", "整体替换 CRD：可以顺带改镜像与升级模式"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// 不需要审批（策略关闭、动作低危、或已由 MCP 通道处理）
    NotNeeded,
    /// 本次请求核销了一条已批准的记录
    Consumed,
}

/// 动作是否在高危表里。
pub fn risk_of(action: &str) -> Option<&'static str> {
    HIGH_RISK
        .iter()
        .find(|(a, _)| *a == action)
        .map(|(_, why)| *why)
}

/// 全局开关：`FLINKOPS_APPROVAL=off` 关闭（给纯内网/单机开发用）。
pub fn enabled(st: &AppState) -> bool {
    st.cfg.approval
}

/// 这个动作在**当前配置下**需不需要审批。
pub fn required(st: &AppState, action: &str) -> bool {
    enabled(st) && risk_of(action).is_some()
}

/// 统一闸门。
///
/// 返回 `Ok(Outcome)` 表示放行；`Err(Error::Conflict("approval_required:<id>"))`
/// 表示已建单、等人批；`Err(Forbidden)` 表示批了但对象/参数对不上。
///
/// `needed` 允许调用方**收紧**默认策略（例如"并行度只动 10% 不必审批"），
/// 但它不能**放宽**：不在高危表里的动作永远不需要审批，即使调用方传了 true。
/// 这样"顺手给 savepoint 也加上 require"这种改动不会把打快照的路堵死。
pub async fn require(
    st: &Arc<AppState>,
    headers: &HeaderMap,
    actor: &str,
    action: &str,
    target: &str,
    args: &Value,
    needed: bool,
) -> Result<Outcome> {
    if !needed || risk_of(action).is_none() || is_mcp(headers) || !enabled(st) {
        return Ok(Outcome::NotNeeded);
    }
    let want = args_hash(args);

    // 1) 显式 token（与 MCP 同一条路：批准时回显一次，之后作废）
    if let Some(raw) = headers.get(APPROVAL_HEADER).and_then(|v| v.to_str().ok()) {
        let hash = sha256_hex(raw.trim());
        let Some(appr) = st.store.consume_mcp_approval(&hash).await? else {
            return Err(Error::Forbidden(
                "approval_invalid：审批已使用或已过期".into(),
            ));
        };
        if crate::mcp_guard::approval_expired(&appr.created_at) {
            return Err(Error::Forbidden(format!(
                "approval_expired：审批超过 {TTL_SECS}s，请重新发起"
            )));
        }
        if appr.tool != action || appr.args_hash != want || appr.target != target {
            return Err(Error::Forbidden(
                "approval_invalid：审批的动作/参数/目标与本次请求不一致".into(),
            ));
        }
        return Ok(Outcome::Consumed);
    }

    // 2) Web 通道：已批准且完全匹配 → 核销
    if let Some(appr) = st
        .store
        // 必须绑定到"发起这次动作的人"：否则 A 批过的动作会被 B 直接拿去用，
        // 或者 A 正在等的审批被 B 提前烧掉（审批失去"谁被复核过"的含义）
        .consume_matching_approval("web", action, target, &want, actor)
        .await?
    {
        if crate::mcp_guard::approval_expired(&appr.created_at) {
            return Err(Error::Forbidden(format!(
                "approval_expired：审批超过 {TTL_SECS}s，请重新发起"
            )));
        }
        return Ok(Outcome::Consumed);
    }

    // 3) 已有同参数的 pending：不重复建单，直接把 id 还给前端（幂等）
    if let Some(appr) = st
        .store
        .find_pending_approval("web", action, target, &want)
        .await?
    {
        if !crate::mcp_guard::approval_expired(&appr.created_at) {
            return Err(Error::Conflict(format!("approval_required:{}", appr.id)));
        }
    }

    // 4) 建单
    let id = format!("ap_{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    st.store
        .insert_mcp_approval(&id, action, &want, target, actor, "", "web")
        .await?;
    let _ = st.approvals_tx.send(
        serde_json::json!({
            "type": "pending",
            "id": id,
            "tool": action,
            "target": target,
            "actor": actor,
            "channel": "web",
            "risk": risk_of(action),
        })
        .to_string(),
    );
    Err(Error::Conflict(format!("approval_required:{id}")))
}

/// 只需要"是否已批准"的判断（不给 409，用于 UI 预检）。
pub async fn is_approved(
    st: &Arc<AppState>,
    action: &str,
    target: &str,
    args: &Value,
) -> Result<bool> {
    let want = args_hash(args);
    Ok(st
        .store
        .find_pending_approval("web", action, target, &want)
        .await?
        .is_some())
}

/// 扩缩容的审批门槛：翻倍或腰斩才算高危（±10% 也要批就没人用了）。
pub fn scale_is_high_risk(current: i64, next: i64) -> bool {
    if current <= 0 || next <= 0 {
        return true;
    }
    next >= current.saturating_mul(2) || next.saturating_mul(2) <= current
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn risky_actions_have_reason() {
        for a in ["job.delete", "job.cancel", "job.rollback", "job.restore"] {
            assert!(risk_of(a).is_some(), "{a} 应在高危表里");
        }
        assert!(risk_of("job.savepoint").is_none(), "打快照不该拦");
        assert!(
            risk_of("job.restart").is_none(),
            "重启有单飞保护，不必二次审批"
        );
    }

    #[test]
    fn scale_threshold_is_two_x_or_half() {
        assert!(scale_is_high_risk(4, 8));
        assert!(scale_is_high_risk(8, 4));
        assert!(!scale_is_high_risk(8, 10));
        assert!(!scale_is_high_risk(8, 6));
        assert!(scale_is_high_risk(0, 1), "未知现状按高危处理");
    }
}
