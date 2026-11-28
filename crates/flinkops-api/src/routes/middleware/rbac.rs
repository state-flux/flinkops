//! 多租户闸门：角色 + 命名空间白名单。

#![allow(unused_imports)]
use std::sync::Arc;

use crate::state::AppState;

/// 多租户闸门：角色 + 命名空间白名单。
///
/// - 账号密码建会话后，每次请求都按库里的角色判定（改角色即时生效）；
/// - viewer 只能读；operator 只能写自己白名单里的 namespace；
/// - admin 区域（账号/Token/审批/设置/诊断/集群接入）只对 admin 开放；
/// - MCP Bearer 走自己的 `mcp_guard`，这里跳过避免双重判定。
///
/// **跳过必须以"真实有效的 Token"为前提**：见 `is_valid_mcp`。
async fn is_valid_mcp(
    st: &std::sync::Arc<crate::state::AppState>,
    headers: &axum::http::HeaderMap,
) -> bool {
    crate::mcp_guard::peek_valid(st, headers).await.is_some()
}

pub(crate) async fn rbac_guard(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::http::Method;
    use axum::response::IntoResponse;

    let path = req.uri().path().to_string();
    // 非 API 路径（SPA 的 index.html、/assets/*.js、前端路由 /login /jobs…）一律放行：
    // 登录页本身必须打得开，否则首次访问/会话过期就只能看到一页 JSON 401。
    // 真正的鉴权在 API 层（本中间件后续分支）与前端路由守卫里。
    // `/proxy/*` 例外：它代表"某个作业的 Flink UI"，同样要过身份与 ns 白名单。
    if !path.starts_with("/api/") && !path.starts_with("/proxy/") {
        return next.run(req).await;
    }
    let skip = path.starts_with("/api/login")
        || path.starts_with("/api/logout")
        || path == "/api/me"
        || path.starts_with("/api/version")
        || path.starts_with("/healthz")
        || path.starts_with("/readyz")
        // Alertmanager webhook：外部系统没有会话，鉴权由共享令牌在 handler 里做
        || path.starts_with("/api/alerts/ingest")
        || is_valid_mcp(&st, req.headers()).await;
    if skip {
        return next.run(req).await;
    }

    let Some(principal) = st.principal(req.headers()).await else {
        return (
            axum::http::StatusCode::UNAUTHORIZED,
            axum::Json(serde_json::json!({
                "error": { "code": "unauthorized", "message": "会话已失效，请重新登录" }
            })),
        )
            .into_response();
    };

    let is_write = matches!(
        *req.method(),
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    );
    let admin_area = path.starts_with("/api/users")
        || path.starts_with("/api/tokens")
        || path.starts_with("/api/approvals")
        || path.starts_with("/api/settings")
        || path.starts_with("/api/admin")
        || path.starts_with("/api/clusters")
        // 审计里有全集群的 target/jarURI/namespace，不能让普通账号读
        || path.starts_with("/api/audit");
    let deny = |msg: String| {
        (
            axum::http::StatusCode::FORBIDDEN,
            axum::Json(serde_json::json!({
                "error": { "code": "forbidden", "message": msg }
            })),
        )
            .into_response()
    };

    if admin_area && !principal.is_admin() {
        return deny(format!(
            "{path} 需要 admin 角色（当前 {} 是 {}）",
            principal.user, principal.role
        ));
    }
    // 自助服务（改自己的密码 / 开关自己的 2FA）不要求写权限：
    // viewer 也应该能改密码，否则只能找管理员重置。
    let self_service = path.starts_with("/api/me/");
    if is_write && !principal.can_write() && !self_service {
        return deny(format!("{} 是只读角色，不能执行写操作", principal.user));
    }
    // 动作级授权：读=View；日常运维=Operate；换镜像/升级/回滚=Release；删除=Destroy；
    // 平台设置/配额/集群接入=Admin。以前只有"能不能写"一档，operator 也能删作业。
    //
    // **自助服务不参与动作判定**：改自己的密码 / 开关自己的 2FA 跟角色无关，
    // 否则 viewer 连密码都改不了（既有测试就是这么抓到这条回归的）。
    if is_write && !self_service {
        let need = required_action(&path, req.method().as_str());
        if !principal.allows(need) {
            return deny(format!(
                "{path} 需要「{}」权限，而 {} 是 {} 角色（可用角色：viewer < operator < releaser < admin）",
                need.label(),
                principal.user,
                principal.role
            ));
        }
    }
    // 读也要过 ns 白名单：否则"限定 team-a 的账号"能直接 GET 到 team-b 的
    // 详情 / YAML / 日志 / 事件 / 快照（实测全 200）。
    if let Some(ns) = ns_from_api_path(&path) {
        if !principal.ns_ok(&ns) {
            return deny(format!(
                "{} 无权访问命名空间 {ns}（白名单：{}）",
                principal.user,
                if principal.allow_ns.is_empty() {
                    "空".to_string()
                } else {
                    principal.allow_ns.join(",")
                }
            ));
        }
    }
    next.run(req).await
}

/// 把"写请求的路径 + 方法"映射成动作级别。
///
/// 规则（顺序有讲究：先判最严的删除，再判发布，最后兜底成运维）：
///
/// | 路径 | 动作 |
/// |---|---|
/// | `DELETE /api/jobs/…`、`DELETE /api/snapshots/…` | Destroy |
/// | `POST …/image`、`…/upgrade`、`…/rollback` | Release |
/// | 其余 `/api/jobs/…` 写操作（state/restart/savepoint/restore/scale/autoscaler/scheduling/ingress/blue-green） | Operate |
/// | `/api/sessions`、`/api/session-jobs`、`/api/sql/*` 写 | Operate |
/// | `/api/namespaces/…/quota`、`/api/clusters`、`/api/users`、`/api/tokens`、`/api/settings`、`/api/admin` | Admin |
pub(crate) fn required_action(path: &str, method: &str) -> crate::state::Action {
    use crate::state::Action;
    let m = method.to_ascii_uppercase();
    if m == "DELETE" {
        // 快照/模板的删除属破坏性
        return Action::Destroy;
    }
    if path.contains("/image") || path.ends_with("/upgrade") || path.ends_with("/rollback") {
        return Action::Release;
    }
    if path.starts_with("/api/namespaces/")
        || path.starts_with("/api/clusters")
        || path.starts_with("/api/users")
        || path.starts_with("/api/tokens")
        || path.starts_with("/api/settings")
        || path.starts_with("/api/admin")
        || path.starts_with("/api/approvals")
        || path.starts_with("/api/observability")
    {
        return Action::Admin;
    }
    Action::Operate
}

/// 从 `/api/{资源}/{cluster}/{ns}/...` 或 `/proxy/{cluster}/{ns}/...` 里取 namespace。
pub(crate) fn ns_from_api_path(path: &str) -> Option<String> {
    let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    // ["proxy", cluster, ns, name, ...]
    if parts.len() >= 4 && parts[0] == "proxy" {
        return Some(parts[2].to_string());
    }
    // ["api", "jobs", cluster, ns, name, ...]
    // 治理接口 `/api/namespaces/{cluster}/{ns}/quota` 同样带 ns，必须一起纳入白名单，
    // 否则"限定 team-a 的账号"能给 team-b 下发 ResourceQuota。
    if parts.len() >= 5
        && parts[0] == "api"
        && matches!(
            parts[1],
            "jobs" | "snapshots" | "session-jobs" | "sessions" | "namespaces"
        )
    {
        return Some(parts[3].to_string());
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{ns_from_api_path, required_action};
    use crate::state::{Action, Principal};

    /// 删除必须是 Destroy：以前 operator 也能删作业。
    #[test]
    fn delete_requires_destroy() {
        assert_eq!(
            required_action("/api/jobs/c/ns/j", "DELETE"),
            Action::Destroy
        );
        assert_eq!(
            required_action("/api/snapshots/c/ns/j", "DELETE"),
            Action::Destroy
        );
    }

    /// 换镜像/升级/回滚是"发布"，不是"日常运维"。
    #[test]
    fn release_actions_are_separate_from_operate() {
        assert_eq!(
            required_action("/api/jobs/c/ns/j/image", "POST"),
            Action::Release
        );
        assert_eq!(
            required_action("/api/jobs/c/ns/j/upgrade", "POST"),
            Action::Release
        );
        assert_eq!(
            required_action("/api/jobs/c/ns/j/rollback", "POST"),
            Action::Release
        );
        assert_eq!(
            required_action("/api/jobs/c/ns/j/restart", "POST"),
            Action::Operate
        );
        assert_eq!(
            required_action("/api/jobs/c/ns/j/savepoint", "POST"),
            Action::Operate
        );
        assert_eq!(
            required_action("/api/jobs/c/ns/j/scheduling", "PUT"),
            Action::Operate
        );
    }

    #[test]
    fn platform_level_paths_are_admin() {
        for p in [
            "/api/namespaces/c/ns/quota",
            "/api/clusters",
            "/api/users",
            "/api/tokens",
            "/api/settings",
            "/api/admin/vacuum",
        ] {
            assert_eq!(required_action(p, "POST"), Action::Admin, "{p}");
        }
    }

    #[test]
    fn role_matrix_is_monotonic() {
        let p = |role: &str| Principal {
            user: "u".into(),
            role: role.into(),
            allow_ns: vec!["flink".into()],
        };
        assert!(p("viewer").allows(Action::View));
        assert!(!p("viewer").allows(Action::Operate));
        assert!(p("operator").allows(Action::Operate));
        assert!(!p("operator").allows(Action::Release));
        assert!(p("releaser").allows(Action::Release));
        assert!(!p("releaser").allows(Action::Destroy));
        for a in [
            Action::View,
            Action::Operate,
            Action::Release,
            Action::Destroy,
            Action::Admin,
        ] {
            assert!(p("admin").allows(a), "{a:?}");
        }
    }

    #[test]
    fn namespace_is_extracted_from_job_paths() {
        assert_eq!(
            ns_from_api_path("/api/jobs/local/flink/orders/restart").as_deref(),
            Some("flink")
        );
        // 治理接口也带 ns，必须同样受白名单约束
        assert_eq!(
            ns_from_api_path("/api/namespaces/local/flink/quota").as_deref(),
            Some("flink")
        );
    }
}
