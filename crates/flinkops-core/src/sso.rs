//! SSO（OIDC）：把企业 IdP 接进来的最小可用实现。
//!
//! ## 为什么用「授权码 + PKCE + userinfo」而不是本地验签 id_token
//!
//! 本地验 RS256 需要 RSA 实现，本仓库没有引入相应依赖（离线环境也装不了）。
//! 标准里同样合规的做法是：拿到 access_token 后调 IdP 的 `userinfo`
//! ——安全性建立在**到 issuer 的 TLS** 上（这与用 introspection 的客户端等价）。
//! 我们仍然校验 `id_token` 的 **iss / aud / exp / nonce**（明文部分是可信的，
//! 但**不**据此授权身份，身份只认 userinfo 的响应）。
//!
//! 若将来要本地验签，替换 `verify_id_token_claims` 即可，其余流程不变。
//!
//! ## 安全要点（都是踩过/审计出来的）
//!
//! 1. `state` 一次性、短 TTL、服务端保存（防 CSRF 与登录固定）；
//! 2. `code_verifier` 与 state 一起保存，回调时用它换 token（PKCE）；
//! 3. `nonce` 参与比对，防 id_token 重放；
//! 4. **角色不由 IdP 随意给**：claim 里的角色必须在允许集合内，否则落到默认 role；
//! 5. 用户不存在时自动创建（JIT），但 `allow_ns` 默认为空 = 只能看自己命名空间之外的空集，
//!    管理员需要显式授权（避免"IdP 里加个组就拿到平台 admin"）。
use serde_json::Value;

/// SSO 配置（来自 env）。
#[derive(Debug, Clone)]
pub struct SsoConfig {
    pub issuer: String,
    pub client_id: String,
    pub client_secret: String,
    pub redirect_uri: String,
    pub scopes: String,
    /// 从 userinfo 的哪个字段取角色（默认 `roles`）
    pub role_claim: String,
    /// claim 里的值 → 平台角色（未命中则用 default_role）
    pub role_map: Vec<(String, String)>,
    pub default_role: String,
    /// 只允许这些邮箱域名（空 = 不限制）
    pub email_domains: Vec<String>,
}

impl SsoConfig {
    pub fn from_env() -> Option<Self> {
        let issuer = std::env::var("FLINKOPS_OIDC_ISSUER").ok()?;
        let client_id = std::env::var("FLINKOPS_OIDC_CLIENT_ID").ok()?;
        if issuer.trim().is_empty() || client_id.trim().is_empty() {
            return None;
        }
        let role_map = std::env::var("FLINKOPS_OIDC_ROLE_MAP")
            .unwrap_or_default()
            .split(',')
            .filter_map(|p| {
                let (a, b) = p.split_once('=')?;
                Some((a.trim().to_string(), b.trim().to_string()))
            })
            .collect();
        Some(Self {
            issuer: issuer.trim_end_matches('/').to_string(),
            client_id,
            client_secret: std::env::var("FLINKOPS_OIDC_CLIENT_SECRET").unwrap_or_default(),
            redirect_uri: std::env::var("FLINKOPS_OIDC_REDIRECT_URI")
                .unwrap_or_else(|_| "http://127.0.0.1:8090/api/auth/oidc/callback".into()),
            scopes: std::env::var("FLINKOPS_OIDC_SCOPES")
                .unwrap_or_else(|_| "openid profile email".into()),
            role_claim: std::env::var("FLINKOPS_OIDC_ROLE_CLAIM")
                .unwrap_or_else(|_| "roles".into()),
            role_map,
            default_role: std::env::var("FLINKOPS_OIDC_DEFAULT_ROLE")
                .unwrap_or_else(|_| "viewer".into()),
            email_domains: std::env::var("FLINKOPS_OIDC_EMAIL_DOMAINS")
                .unwrap_or_default()
                .split(',')
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect(),
        })
    }
}

// ---------------------------------------------------------------- base64url

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// base64url（无 padding），PKCE 与 JWT 段解码用。
pub fn b64url_encode(data: &[u8]) -> String {
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(B64[(n >> 18) as usize & 63] as char);
        out.push(B64[(n >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            out.push(B64[(n >> 6) as usize & 63] as char);
        }
        if chunk.len() > 2 {
            out.push(B64[n as usize & 63] as char);
        }
    }
    out
}

pub fn b64url_decode(s: &str) -> Option<Vec<u8>> {
    let mut bits: u32 = 0;
    let mut nbits = 0;
    let mut out = Vec::new();
    for c in s.bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            b'=' => continue,
            _ => return None,
        } as u32;
        bits = (bits << 6) | v;
        nbits += 6;
        if nbits >= 8 {
            nbits -= 8;
            out.push((bits >> nbits) as u8);
        }
    }
    Some(out)
}

// ---------------------------------------------------------------- PKCE / state

/// PKCE 对：verifier 与 `S256` challenge。
pub fn pkce_pair(seed: &str) -> (String, String) {
    // verifier = 43 字符以上的高熵串；用 sha256(seed) 的 base64url 足矣（seed 是 uuid）
    let verifier = b64url_encode(&sha256(seed.as_bytes()));
    let challenge = b64url_encode(&sha256(verifier.as_bytes()));
    (verifier, challenge)
}

pub fn sha256(data: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(data);
    let out = h.finalize();
    let mut buf = [0u8; 32];
    buf.copy_from_slice(&out);
    buf
}

/// 生成 state（一次性随机串）。
pub fn new_state() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

// ---------------------------------------------------------------- id_token / userinfo

/// `id_token` 的**明文声明校验**（不验签，仅用于 nonce/aud/exp 的一票否决）。
///
/// 泄漏风险：payload 未验签 → 只能用来拒绝，不能用来授权。调用方拿到 `Ok` 后
/// **仍必须以 userinfo 的响应为准**。
pub fn verify_id_token_claims(
    id_token: &str,
    issuer: &str,
    client_id: &str,
    expect_nonce: &str,
) -> Result<Value, String> {
    let parts: Vec<&str> = id_token.split('.').collect();
    if parts.len() != 3 {
        return Err("id_token 不是三段式 JWT".into());
    }
    let payload = b64url_decode(parts[1]).ok_or("id_token payload 不是合法 base64url")?;
    let claims: Value =
        serde_json::from_slice(&payload).map_err(|e| format!("id_token payload 不是 JSON: {e}"))?;
    if claims
        .get("iss")
        .and_then(|v| v.as_str())
        .map(|s| s.trim_end_matches('/'))
        != Some(issuer)
    {
        return Err(format!(
            "id_token 的 iss 与配置不一致（{} != {issuer}）",
            claims.get("iss").and_then(|v| v.as_str()).unwrap_or("")
        ));
    }
    let aud_ok = match claims.get("aud") {
        Some(Value::String(s)) => s == client_id,
        Some(Value::Array(a)) => a.iter().any(|v| v.as_str() == Some(client_id)),
        _ => false,
    };
    if !aud_ok {
        return Err("id_token 的 aud 不包含本客户端".into());
    }
    if let Some(exp) = claims.get("exp").and_then(|v| v.as_i64()) {
        if exp < chrono::Utc::now().timestamp() {
            return Err("id_token 已过期".into());
        }
    }
    if !expect_nonce.is_empty()
        && claims.get("nonce").and_then(|v| v.as_str()) != Some(expect_nonce)
    {
        return Err("id_token 的 nonce 不匹配（疑似重放）".into());
    }
    Ok(claims)
}

/// userinfo → (username, email, role)。
///
/// 角色**白名单化**：claim 里的值必须出现在 `role_map` 里；否则用 `default_role`。
/// 这一条挡住"IdP 管理员加个组就顺手拿到平台 admin"。
pub fn user_from_claims(info: &Value, cfg: &SsoConfig) -> Result<(String, String, String), String> {
    let username = info
        .get("preferred_username")
        .and_then(|v| v.as_str())
        .or_else(|| info.get("email").and_then(|v| v.as_str()))
        .or_else(|| info.get("sub").and_then(|v| v.as_str()))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or("userinfo 里没有 preferred_username / email / sub")?;
    let email = info
        .get("email")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if !cfg.email_domains.is_empty() {
        let domain = email.rsplit('@').next().unwrap_or("").to_ascii_lowercase();
        if !cfg.email_domains.contains(&domain) {
            return Err(format!("邮箱域名不在允许列表内：{email}"));
        }
    }
    let role = match info.get(&cfg.role_claim) {
        Some(Value::String(s)) => cfg
            .role_map
            .iter()
            .find(|(k, _)| k == s)
            .map(|(_, v)| v.clone())
            .unwrap_or_else(|| cfg.default_role.clone()),
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str())
            .filter_map(|s| cfg.role_map.iter().find(|(k, _)| k == s))
            .map(|(_, v)| v.clone())
            .next()
            .unwrap_or_else(|| cfg.default_role.clone()),
        _ => cfg.default_role.clone(),
    };
    // 兜底：只允许四档合法角色
    let role = if ["viewer", "operator", "releaser", "admin"].contains(&role.as_str()) {
        role
    } else {
        cfg.default_role.clone()
    };
    Ok((username, email, role))
}

/// 拼授权 URL。
pub fn authorize_url(
    cfg: &SsoConfig,
    ep: &str,
    state: &str,
    challenge: &str,
    nonce: &str,
) -> String {
    let mut u = format!(
        "{ep}?response_type=code&client_id={}&redirect_uri={}&scope={}&state={}&code_challenge={}&code_challenge_method=S256&nonce={}",
        urlencode(&cfg.client_id),
        urlencode(&cfg.redirect_uri),
        urlencode(&cfg.scopes),
        urlencode(state),
        urlencode(challenge),
        urlencode(nonce),
    );
    if u.contains("?&") {
        u = u.replace("?&", "?");
    }
    u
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

/// discovery 文档校验：`issuer` 必须与配置完全一致（防把 A 的文档配到 B 上）。
pub fn validate_discovery(doc: &Value, cfg: &SsoConfig) -> Result<(String, String), String> {
    let iss = doc
        .get("issuer")
        .and_then(|v| v.as_str())
        .ok_or("discovery 缺少 issuer")?;
    if iss.trim_end_matches('/') != cfg.issuer {
        return Err(format!("discovery 的 issuer（{iss}）与配置不一致"));
    }
    let auth_ep = doc
        .get("authorization_endpoint")
        .and_then(|v| v.as_str())
        .ok_or("discovery 缺少 authorization_endpoint")?;
    let token_ep = doc
        .get("token_endpoint")
        .and_then(|v| v.as_str())
        .ok_or("discovery 缺少 token_endpoint")?;
    Ok((auth_ep.to_string(), token_ep.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> SsoConfig {
        SsoConfig {
            issuer: "https://idp.example.com".into(),
            client_id: "flinkops".into(),
            client_secret: "s".into(),
            redirect_uri: "https://flinkops.example.com/api/auth/oidc/callback".into(),
            scopes: "openid profile email".into(),
            role_claim: "roles".into(),
            role_map: vec![
                ("flinkops-admin".into(), "admin".into()),
                ("flinkops-op".into(), "operator".into()),
            ],
            default_role: "viewer".into(),
            email_domains: vec!["example.com".into()],
        }
    }

    /// RFC 7636 的示例向量：verifier 的 S256 challenge。
    #[test]
    fn pkce_matches_rfc7636_vector() {
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        let challenge = b64url_encode(&sha256(verifier.as_bytes()));
        assert_eq!(challenge, "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM");
    }

    #[test]
    fn pkce_pair_is_self_consistent() {
        let (v, c) = pkce_pair("seed-1");
        assert!(v.len() >= 43, "verifier 至少 43 字符");
        assert_eq!(b64url_encode(&sha256(v.as_bytes())), c);
        let (v2, _) = pkce_pair("seed-2");
        assert_ne!(v, v2, "不同 seed 必须得到不同 verifier");
    }

    #[test]
    fn b64url_round_trips() {
        for s in ["", "a", "ab", "abc", "中文", "\0\0\0"] {
            let enc = b64url_encode(s.as_bytes());
            assert_eq!(b64url_decode(&enc).unwrap(), s.as_bytes(), "{s:?}");
            assert!(!enc.contains('='), "无 padding");
            assert!(!enc.contains('+') && !enc.contains('/'), "URL 安全字符集");
        }
    }

    #[test]
    fn state_is_unique_and_url_safe() {
        let a = new_state();
        let b = new_state();
        assert_ne!(a, b);
        assert!(a.chars().all(|c| c.is_ascii_alphanumeric()));
    }

    fn jwt(payload: Value) -> String {
        format!(
            "{}.{}.sig",
            b64url_encode(br#"{"alg":"RS256"}"#),
            b64url_encode(payload.to_string().as_bytes())
        )
    }

    #[test]
    fn id_token_claims_are_checked() {
        let good = jwt(serde_json::json!({
            "iss": "https://idp.example.com", "aud": "flinkops",
            "exp": chrono::Utc::now().timestamp() + 600, "nonce": "n1"
        }));
        assert!(verify_id_token_claims(&good, "https://idp.example.com", "flinkops", "n1").is_ok());

        let wrong_iss = jwt(serde_json::json!({
            "iss": "https://evil.example.com", "aud": "flinkops", "exp": 9999999999i64
        }));
        assert!(
            verify_id_token_claims(&wrong_iss, "https://idp.example.com", "flinkops", "").is_err()
        );

        let wrong_nonce = jwt(serde_json::json!({
            "iss": "https://idp.example.com", "aud": "flinkops", "exp": 9999999999i64, "nonce": "other"
        }));
        assert!(
            verify_id_token_claims(&wrong_nonce, "https://idp.example.com", "flinkops", "n1")
                .is_err()
        );

        let expired = jwt(serde_json::json!({
            "iss": "https://idp.example.com", "aud": "flinkops", "exp": 1
        }));
        assert!(
            verify_id_token_claims(&expired, "https://idp.example.com", "flinkops", "").is_err()
        );
    }

    /// 角色必须走白名单：IdP 里随便加个组不能变成平台 admin。
    #[test]
    fn roles_are_mapped_not_trusted() {
        let c = cfg();
        let (_, _, role) = user_from_claims(
            &serde_json::json!({"preferred_username":"alice","email":"alice@example.com","roles":["flinkops-admin"]}),
            &c,
        )
        .unwrap();
        assert_eq!(role, "admin");

        let (_, _, role) = user_from_claims(
            &serde_json::json!({"preferred_username":"bob","email":"bob@example.com","roles":["superuser"]}),
            &c,
        )
        .unwrap();
        assert_eq!(role, "viewer", "未映射的角色必须落到默认值");
    }

    #[test]
    fn email_domain_allow_list_is_enforced() {
        let c = cfg();
        assert!(user_from_claims(
            &serde_json::json!({"preferred_username":"x","email":"x@other.com"}),
            &c
        )
        .is_err());
    }

    #[test]
    fn discovery_issuer_must_match() {
        let c = cfg();
        let ok = serde_json::json!({
            "issuer": "https://idp.example.com",
            "authorization_endpoint": "https://idp.example.com/auth",
            "token_endpoint": "https://idp.example.com/token"
        });
        assert!(validate_discovery(&ok, &c).is_ok());
        let bad = serde_json::json!({
            "issuer": "https://other.example.com",
            "authorization_endpoint": "https://other.example.com/auth",
            "token_endpoint": "https://other.example.com/token"
        });
        assert!(validate_discovery(&bad, &c).is_err());
    }

    #[test]
    fn authorize_url_encodes_params() {
        let c = cfg();
        let u = authorize_url(&c, "https://idp.example.com/auth", "st@te", "chal", "n");
        assert!(u.contains("code_challenge_method=S256"));
        assert!(u.contains("state=st%40te"), "state 必须被转义：{u}");
        assert!(u.starts_with("https://idp.example.com/auth?"));
    }
}
