//! SSO（OIDC）的两个端点：`/api/auth/oidc/start` 与 `/api/auth/oidc/callback`。
//!
//! 流程（标准授权码 + PKCE）：
//!
//! ```text
//! 浏览器 ──GET /api/auth/oidc/start──▶ 302 IdP /authorize?state&code_challenge&nonce
//!    IdP ──回跳 /api/auth/oidc/callback?code&state──▶ 校验 state（一次性）
//!        ──POST /token（client 凭据 + code_verifier）──▶ access_token + id_token
//!        ──校验 id_token 的 iss/aud/exp/nonce（明文声明，只用于否决）
//!        ──GET /userinfo（Bearer access_token）──▶ 身份以这里为准
//!        ──JIT 建用户（角色走白名单）→ 建会话 → 302 /
//! ```
//!
//! 为什么身份只认 userinfo：本仓库没有 RS256 依赖，无法本地验签 id_token；
//! 用 access_token 调 userinfo 是等价强度的做法（安全性建立在到 issuer 的 TLS 上）。
//! 细节与取舍见 `flinkops_core::sso` 的模块文档。
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use flinkops_core::sso::{self, SsoConfig};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::{ApiError, ApiResult};
use crate::state::{AppState, CSRF_COOKIE, SESSION_COOKIE};

/// state 的有效期：够人走完 IdP 登录，又不至于长期挂着被复用。
const STATE_TTL: Duration = Duration::from_secs(600);

fn cfg_or_400() -> ApiResult<SsoConfig> {
    SsoConfig::from_env().ok_or_else(|| {
        ApiError(flinkops_types::Error::BadRequest(
            "未启用 SSO：请配置 FLINKOPS_OIDC_ISSUER / FLINKOPS_OIDC_CLIENT_ID（可选 _CLIENT_SECRET / _REDIRECT_URI / _ROLE_MAP）".into(),
        ))
    })
}

async fn discovery(st: &Arc<AppState>, cfg: &SsoConfig) -> ApiResult<(String, String)> {
    let url = format!("{}/.well-known/openid-configuration", cfg.issuer);
    let doc: Value = st
        .http
        .get(&url)
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| {
            ApiError(flinkops_types::Error::Upstream {
                target: url.clone(),
                message: format!("拉取 discovery 失败：{e}"),
            })
        })?
        .json()
        .await
        .map_err(|e| {
            ApiError(flinkops_types::Error::Upstream {
                target: url.clone(),
                message: format!("discovery 不是 JSON：{e}"),
            })
        })?;
    sso::validate_discovery(&doc, cfg).map_err(|e| ApiError(flinkops_types::Error::BadRequest(e)))
}

/// GET /api/auth/oidc/start —— 跳到 IdP
pub async fn start(State(st): State<Arc<AppState>>) -> ApiResult<Response> {
    let cfg = cfg_or_400()?;
    let (auth_ep, _) = discovery(&st, &cfg).await?;

    let state = sso::new_state();
    let nonce = sso::new_state();
    let (verifier, challenge) = sso::pkce_pair(&format!("{state}-{nonce}"));
    {
        let mut m = st.sso_states.write().await;
        // 顺手清掉过期事务，别让表无限长
        m.retain(|_, (_, _, at)| at.elapsed() < STATE_TTL);
        m.insert(state.clone(), (verifier, nonce.clone(), Instant::now()));
    }
    let url = sso::authorize_url(&cfg, &auth_ep, &state, &challenge, &nonce);
    st.audit(
        "sso",
        "auth.sso.start",
        "/api/auth/oidc/start",
        "",
        "",
        "ok",
        None,
        None,
    );
    Ok((
        StatusCode::FOUND,
        [
            (header::LOCATION, url),
            (header::CACHE_CONTROL, "no-store".into()),
        ],
    )
        .into_response())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CallbackQuery {
    pub code: Option<String>,
    pub state: Option<String>,
    pub error: Option<String>,
    pub error_description: Option<String>,
}

fn urlencode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn bad(msg: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": { "code": "sso_failed", "message": msg } })),
    )
        .into_response()
}

/// GET /api/auth/oidc/callback —— IdP 回跳
pub async fn callback(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<CallbackQuery>,
) -> Response {
    match callback_inner(&st, &headers, q).await {
        Ok(resp) => resp,
        Err(e) => e.into_response(),
    }
}

async fn callback_inner(
    st: &Arc<AppState>,
    headers: &HeaderMap,
    q: CallbackQuery,
) -> ApiResult<Response> {
    let cfg = cfg_or_400()?;
    if let Some(err) = q.error {
        return Ok(bad(&format!(
            "IdP 返回错误：{err} {}",
            q.error_description.unwrap_or_default()
        )));
    }
    let (Some(code), Some(state)) = (q.code.clone(), q.state.clone()) else {
        return Ok(bad("回调缺少 code 或 state"));
    };

    // state 一次性：取出来就删（并发回调只有一个能成功）
    let entry = st.sso_states.write().await.remove(&state);
    let Some((verifier, nonce, at)) = entry else {
        return Ok(bad("state 无效或已使用（请重新发起登录）"));
    };
    if at.elapsed() > STATE_TTL {
        return Ok(bad("登录事务已超时（>10 分钟），请重新发起"));
    }

    let (_, token_ep) = discovery(st, &cfg).await?;

    // 换 token：client_secret_basic（有 secret 时）否则 public client + PKCE
    let mut form = vec![
        ("grant_type", "authorization_code"),
        ("code", code.as_str()),
        ("redirect_uri", cfg.redirect_uri.as_str()),
        ("code_verifier", verifier.as_str()),
        ("client_id", cfg.client_id.as_str()),
    ];
    if !cfg.client_secret.is_empty() {
        // 公共客户端不该有 secret；有 secret 就走 POST body（OIDC 允许）
        form.push(("client_secret", cfg.client_secret.as_str()));
    }
    let tok: Value = st
        .http
        .post(&token_ep)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(
            form.iter()
                .map(|(k, v)| format!("{}={}", k, urlencode(v)))
                .collect::<Vec<_>>()
                .join("&"),
        )
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| {
            ApiError(flinkops_types::Error::Upstream {
                target: token_ep.clone(),
                message: format!("换 token 失败：{e}"),
            })
        })?
        .json()
        .await
        .map_err(|e| {
            ApiError(flinkops_types::Error::Upstream {
                target: token_ep.clone(),
                message: format!("token 响应不是 JSON：{e}"),
            })
        })?;
    let access_token = tok
        .get("access_token")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            ApiError(flinkops_types::Error::Upstream {
                target: token_ep.clone(),
                message: format!("token 响应里没有 access_token：{tok}"),
            })
        })?
        .to_string();

    // id_token 的明文声明：只用来否决（iss/aud/exp/nonce）
    if let Some(idt) = tok.get("id_token").and_then(|v| v.as_str()) {
        if let Err(e) = sso::verify_id_token_claims(idt, &cfg.issuer, &cfg.client_id, &nonce) {
            st.audit(
                "sso",
                "auth.sso.callback",
                "/api/auth/oidc/callback",
                "",
                "",
                "denied",
                Some(e.clone()),
                None,
            );
            return Ok(bad(&e));
        }
    }

    // 身份以 userinfo 为准
    let userinfo_ep = format!("{}/userinfo", cfg.issuer.trim_end_matches('/'));
    let info: Value = st
        .http
        .get(&userinfo_ep)
        .bearer_auth(&access_token)
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| {
            ApiError(flinkops_types::Error::Upstream {
                target: userinfo_ep.clone(),
                message: format!("拉取 userinfo 失败：{e}"),
            })
        })?
        .json()
        .await
        .map_err(|e| {
            ApiError(flinkops_types::Error::Upstream {
                target: userinfo_ep.clone(),
                message: format!("userinfo 不是 JSON：{e}"),
            })
        })?;

    let (username, email, role) = sso::user_from_claims(&info, &cfg).map_err(|e| {
        ApiError(flinkops_types::Error::Forbidden(format!(
            "SSO 登录被拒绝：{e}"
        )))
    })?;

    // JIT 建用户：已存在则保留原角色（不在每次登录时覆盖，避免 IdP 变更把管理员降级）
    let existing = st.store.get_user(&username).await?;
    let final_role = match &existing {
        Some(u) => u.role.clone(),
        None => role.clone(),
    };
    if existing.is_none() {
        st.store.upsert_user(&username, None, &role, &[]).await?;
    }
    if let Some(u) = &existing {
        if u.disabled {
            return Ok(bad("该账号在平台上已被禁用"));
        }
    }

    // 建会话（与密码登录同一条路：库 + 内存双写）
    let token = uuid::Uuid::new_v4().to_string();
    let csrf = uuid::Uuid::new_v4().simple().to_string();
    if let Err(e) = st.store.create_session(&token, &username, 24).await {
        tracing::warn!(error = %e, "sso session persist failed, memory only");
    }
    st.sessions.write().await.insert(
        token.clone(),
        (username.clone(), Instant::now() + crate::state::SESSION_TTL),
    );
    st.audit(
        &username,
        "auth.sso.login",
        "/api/auth/oidc/callback",
        "",
        "",
        "ok",
        Some(format!("role={final_role} email={email}")),
        None,
    );

    let secure = crate::routes::auth::use_secure_public(st, headers);
    let mut resp = (StatusCode::FOUND, [(header::LOCATION, "/".to_string())]).into_response();
    let h = resp.headers_mut();
    let cookie = |name: &str, val: &str, http_only: bool| {
        format!(
            "{name}={val}; Path=/;{} SameSite=Lax; Max-Age=86400{}",
            if http_only { " HttpOnly;" } else { "" },
            if secure { "; Secure" } else { "" }
        )
    };
    h.append(
        header::SET_COOKIE,
        cookie(SESSION_COOKIE, &token, true)
            .parse()
            .expect("cookie"),
    );
    h.append(
        header::SET_COOKIE,
        cookie(CSRF_COOKIE, &csrf, false).parse().expect("cookie"),
    );
    h.insert(header::CACHE_CONTROL, "no-store".parse().expect("hdr"));
    Ok(resp)
}
