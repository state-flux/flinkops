//! 出站通知：告警"有人知道"才算告警。
//!
//! 目标很小但关键：平台内产生的 OPEN 事件（本地 4 条规则 + Alertmanager 推进来的）
//! 能推到企业现成的 IM/机器人上。刻意**不做**插件化通道——一个 webhook 就够 90% 的场景
//! （钉钉/飞书/企微/Slack 都吃 JSON），做得花哨只会增加运维面。
//!
//! 配置（设置页写入 `flinkops_settings`，也可用环境变量）：
//! - `notify_webhook_url`：为空 = 不推（默认）；
//! - `notify_min_severity`：`info|warn|critical`，默认 `warn`；
//! - `alert_ingest_token`：Alertmanager 回推时用的共享令牌（见 `routes/alerts.rs`）。
//!
//! 推失败只记 warn：通知是**旁路**，它挂了不能让告警采集跟着挂。
use serde_json::{json, Value};
use std::sync::Arc;

use crate::state::AppState;

fn severity_rank(s: &str) -> u8 {
    match s.to_ascii_lowercase().as_str() {
        "critical" | "fatal" | "page" => 3,
        "warn" | "warning" => 2,
        "info" => 1,
        _ => 2,
    }
}

/// 把一条事件推到 webhook。没有配置就直接返回（不算失败）。
pub async fn send(st: &Arc<AppState>, event: &Value) {
    let url = match st
        .store
        .get_setting("notify_webhook_url")
        .await
        .filter(|v| !v.trim().is_empty())
        .or_else(|| st.cfg.notify_webhook_url.clone())
    {
        Some(u) => u.trim().to_string(),
        None => return,
    };
    let min = st
        .store
        .get_setting("notify_min_severity")
        .await
        .unwrap_or_else(|| "warn".to_string());
    let sev = event
        .get("severity")
        .and_then(|v| v.as_str())
        .unwrap_or("warn");
    if severity_rank(sev) < severity_rank(&min) {
        return;
    }

    let body = json!({
        "source": "flinkops",
        // 纯文本摘要：多数 IM 机器人不认结构化字段，但认 text/content
        "text": summary(event),
        "event": event,
    });
    let req = st.http.post(&url).json(&body);
    match tokio::time::timeout(std::time::Duration::from_secs(5), req.send()).await {
        Ok(Ok(resp)) if resp.status().is_success() => {}
        Ok(Ok(resp)) => {
            tracing::warn!(status = %resp.status(), url = %url, "notify webhook rejected")
        }
        Ok(Err(e)) => tracing::warn!(error = %e, url = %url, "notify webhook failed"),
        Err(_) => tracing::warn!(url = %url, "notify webhook timed out"),
    }
}

/// 一行摘要（进 IM 的那句话）。
fn summary(event: &Value) -> String {
    let sev = event
        .get("severity")
        .and_then(|v| v.as_str())
        .unwrap_or("warn");
    let job = event.get("job").and_then(|v| v.as_str()).unwrap_or("-");
    let ns = event
        .get("namespace")
        .and_then(|v| v.as_str())
        .unwrap_or("-");
    let msg = event
        .get("message")
        .and_then(|v| v.as_str())
        .unwrap_or("(no message)");
    format!("[{sev}] {ns}/{job}: {msg}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn severity_ranking_filters_noise() {
        assert!(severity_rank("critical") > severity_rank("warn"));
        assert!(severity_rank("warn") > severity_rank("info"));
        // 未知级别按 warn 处理：宁可多推一条，也不要静默吞掉
        assert_eq!(severity_rank("whatever"), severity_rank("warn"));
    }

    #[test]
    fn summary_is_readable_without_optional_fields() {
        let s = summary(&json!({ "severity": "critical", "message": "checkpoint 连续失败 5 次" }));
        assert!(s.contains("critical"));
        assert!(s.contains("checkpoint"));
        assert!(s.contains("-/-"), "缺 job/ns 时要占位：{s}");
    }
}
