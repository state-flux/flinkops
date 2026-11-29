//! Flink Web UI 只读反代。
//!
//! 规则（与 docs/review.md P0/P1 对齐）：
//! - 只放行 GET / HEAD / OPTIONS；cancel / stop / savepoints / jars / rescaling
//!   等写操作在**代理层**拒绝（query 也要检查，`?mode=cancel` 就在 query 里）；
//! - WebSocket 暂不支持，明确返回 501（前端降级轮询），不静默断开；
//! - 每次读/拦截都写审计。
use std::sync::Arc;

use axum::body::Body;
use axum::extract::ws::{Message as AxMessage, WebSocket};
use axum::extract::{FromRequestParts, Path, State, WebSocketUpgrade};
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use flinkops_types::Error;
use futures::{SinkExt, StreamExt};
use serde_json::json;
use tokio_tungstenite::tungstenite::Message as TgMessage;

use crate::error::ApiError;
use crate::extract::AuthUser;
use crate::state::AppState;

/// 判断是否为需要拦截的写操作。`path` 应包含 query。
///
/// **这层只是"第二道"**：真正的判定已经改成白名单（非 GET/HEAD/OPTIONS 一律拒绝），
/// 保留它是为了让审计日志能说清"为什么被拦"，以及在未来放宽为 allow-list 时兜住老的攻击串。
pub fn is_write_path(method: &Method, path: &str) -> bool {
    if matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS) {
        return false;
    }
    let p = path.to_ascii_lowercase();
    // 注意：query 可能是百分号编码的（`mode=can%63el` 解码后才是 cancel），
    // 所以这里对**解码后**的字符串再做一次判断（见 `decoded_probe`）。
    p.contains("mode=cancel")
        || p.contains("mode%3dcancel")
        || p.contains("/stop")
        || p.contains("/savepoints")
        || p.contains("/jars")
        || p.contains("/rescale")
        || p.contains("/savepoint-disposal")
        || *method == Method::DELETE
}

/// 把 query 里的百分号编码解开，供写闸判断用。
///
/// 攻击面：`POST /proxy/…/jobs/<jid>?mode=can%63el` —— 原始串里没有 `mode=cancel`，
/// 但 JobManager 解码后就是 cancel，于是"被拦截并审计"的分支被绕过、请求照常转发。
fn decoded_probe(path: &str, query: &str) -> String {
    let mut out = path.to_string();
    if !query.is_empty() {
        out.push('?');
        // 只解码百分号三元组，不把 `+` 当空格（这里不做表单语义，只做安全判断）
        let bytes = query.as_bytes();
        let mut i = 0;
        let mut decoded = String::with_capacity(query.len());
        while i < bytes.len() {
            if bytes[i] == b'%' && i + 2 < bytes.len() {
                let hex = &query[i + 1..i + 3];
                if let Ok(v) = u8::from_str_radix(hex, 16) {
                    decoded.push(v as char);
                    i += 3;
                    continue;
                }
            }
            decoded.push(bytes[i] as char);
            i += 1;
        }
        out.push_str(&decoded);
    }
    out
}

/// 路径段合法性：k8s 名字只允许 DNS-1123。
///
/// 为什么必须有：axum 的 `Path` 会对捕获做百分号解码，`name=169.254.169.254%2F`
/// 解码后是 `169.254.169.254/`，拼进 `http://{name}-rest.{ns}.svc…` 会让**主机部分**
/// 变成元数据地址 —— 那就是从"反代一个 JobManager"变成"任意内网 SSRF"。
fn dns1123_ok(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
        && !s.starts_with('-')
        && !s.ends_with('-')
        && !s.contains("..")
}

/// 路径（`{*path}`）里不允许出现的东西：目录穿越、反斜杠、控制字符。
fn safe_rest_path(p: &str) -> bool {
    !p.contains("..")
        && !p.contains('\\')
        && !p.chars().any(|c| c.is_control())
        && !p.starts_with("//")
}

/// `/proxy/{cluster}/{ns}/{name}` —— Flink UI 的根（静态资源用相对路径，靠尾斜杠解析）。
pub async fn handle_root(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    method: Method,
    Path((cluster, ns, name)): Path<(String, String, String)>,
    req: axum::extract::Request,
) -> Response {
    let AuthUser { headers, .. } = u;

    proxy_inner(st, headers, method, cluster, ns, name, String::new(), req).await
}

/// `/proxy/{cluster}/{ns}/{name}/{*path}` —— 其余所有路径。
pub async fn handle(
    State(st): State<Arc<AppState>>,
    u: AuthUser,
    method: Method,
    Path((cluster, ns, name, rest_path)): Path<(String, String, String, String)>,
    req: axum::extract::Request,
) -> Response {
    let AuthUser { headers, .. } = u;

    proxy_inner(st, headers, method, cluster, ns, name, rest_path, req).await
}

#[allow(clippy::too_many_arguments)]
async fn proxy_inner(
    st: Arc<AppState>,
    headers: HeaderMap,
    method: Method,
    cluster: String,
    ns: String,
    name: String,
    rest_path: String,
    req: axum::extract::Request,
) -> Response {
    let user = match st.require_user(&headers).await {
        Ok(u) => u,
        Err(e) => return ApiError(e).into_response(),
    };

    // ---- 第 0 道：路径参数与路径本身的合法性
    //
    // 这里三个校验缺一不可（security-audit 的 SSRF 项）：
    // 1. `{cluster}/{ns}/{name}` 必须是 DNS-1123：axum 会对捕获百分号解码，
    //    `name=169.254.169.254%2F` 解码后能把 `http://{name}-rest.{ns}.svc…` 的
    //    **主机部分**顶掉 → 反代变成任意内网 SSRF；
    // 2. `rest_path` 不许出现 `..` / 反斜杠 / 控制字符；
    // 3. 非 GET/HEAD/OPTIONS 一律拒绝（白名单），不再靠"字符串里有 cancel 吗"来判断。
    if !dns1123_ok(&cluster) || !dns1123_ok(&ns) || !dns1123_ok(&name) {
        st.audit(
            &user,
            "proxy.rejected",
            &format!("{cluster}/{ns}/{name}"),
            &cluster,
            &ns,
            "denied",
            Some("非法路径参数（需 DNS-1123）".into()),
            None,
        );
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": { "code": "invalid_target", "message": "cluster/namespace/name 必须是合法的 K8s 名称" }
            })),
        )
            .into_response();
    }
    if !safe_rest_path(&rest_path) {
        st.audit(
            &user,
            "proxy.rejected",
            &format!("{cluster}/{ns}/{name}/{rest_path}"),
            &cluster,
            &ns,
            "denied",
            Some("路径含穿越/反斜杠/控制字符".into()),
            None,
        );
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": { "code": "invalid_path", "message": "路径不合法（不允许 .. / 反斜杠 / 控制字符）" }
            })),
        )
            .into_response();
    }

    // ---- 第 1 道：MCP Token 的 scope 与命名空间白名单
    // 其它读接口都做了这一步，代理曾是唯一漏掉的读路径（可跨 ns 读别人的作业与日志）。
    if let Err(e) = crate::mcp_guard::check_job_scope(&st, &headers, &ns, &name).await {
        return ApiError(e).into_response();
    }

    // ---- 第 2 道：方法白名单（代理是只读反代，写操作去控制台做）
    if !matches!(method, Method::GET | Method::HEAD | Method::OPTIONS) {
        st.audit(
            &user,
            "proxy.blocked",
            &format!("{method} /{rest_path}"),
            &cluster,
            &ns,
            "denied",
            Some("只读反代：写操作请在控制台执行".into()),
            None,
        );
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": {
                    "code": "readonly_proxy",
                    "message": "只读反代：只允许 GET/HEAD/OPTIONS。写操作请在控制台执行（有 RBAC 与二次确认）"
                }
            })),
        )
            .into_response();
    }

    // WebSocket：透传到同一个 JobManager（Flink UI 的实时推送走 /ws）。
    // 这里手工调用提取器：Request 只能消费一次，所以先拆成 parts + body，
    // 不是 WS 握手再把它们拼回去走普通 HTTP 转发。
    let (mut parts, body) = req.into_parts();
    if let Ok(upgrade) = WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
        let query = parts.uri.query().unwrap_or("").to_string();
        let endpoint = match st.rest_for(&cluster, &ns, &name).await {
            Ok(r) => r,
            Err(e) => return ApiError(e).into_response(),
        };
        let upstream = ws_url(endpoint.base(), &rest_path, &query);
        st.audit(
            &user,
            "ui.open",
            &name,
            &cluster,
            &ns,
            "ok",
            Some(format!("ws {upstream}")),
            None,
        );
        return upgrade.on_upgrade(move |socket| bridge(socket, upstream));
    }
    let req = axum::extract::Request::from_parts(parts, body);

    // 老的第二道闸：对**解码后**的 path+query 再看一次
    // （白名单已经拦住一切非 GET，这里只为审计给出更精确的拒绝原因）
    let query = req.uri().query().unwrap_or("");
    let probe = decoded_probe(&rest_path, query);

    if is_write_path(&method, &format!("/{probe}")) {
        st.audit(
            &user,
            "proxy.blocked",
            &format!("{method} /{probe}"),
            &cluster,
            &ns,
            "denied",
            Some("只读反代：写操作请在控制台执行".into()),
            None,
        );
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": {
                    "code": "readonly_proxy",
                    "message": "该操作会修改作业状态，已拦截。请在控制台执行（有 RBAC 与二次确认）"
                }
            })),
        )
            .into_response();
    }

    let rest = match st.rest_for(&cluster, &ns, &name).await {
        Ok(r) => r,
        Err(e) => return ApiError(e).into_response(),
    };
    let mut url = format!("{}/{}", rest.base(), rest_path.trim_start_matches('/'));
    if !query.is_empty() {
        url.push('?');
        url.push_str(query);
    }

    let body = match axum::body::to_bytes(req.into_body(), 4 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => {
            return ApiError(Error::BadRequest(format!("读取请求体失败: {e}"))).into_response()
        }
    };

    let mut outbound = st.http.request(method.clone(), &url);
    if let Some(ct) = headers.get(header::CONTENT_TYPE) {
        if let Ok(v) = ct.to_str() {
            outbound = outbound.header(header::CONTENT_TYPE, v);
        }
    }
    if !body.is_empty() {
        outbound = outbound.body(body.to_vec());
    }

    match outbound.send().await {
        Ok(resp) => {
            let status = resp.status();
            let ctype = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/octet-stream")
                .to_string();
            let location = resp
                .headers()
                .get(header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let bytes: Bytes = resp.bytes().await.unwrap_or_default();

            // **只审计"打开 UI"这一件事**：代理会把 Flink UI 的**每一次 AJAX 轮询**
            // （/jobs/overview、/taskmanagers…）也转发过来。以前每个请求都写一条 ui.open，
            // 实测打开一个 UI 页 3 秒内就灌进 4+ 条审计（200 条里 133 条是 ui.open），
            // 真正的操作记录被冲掉。只在"入口文档"（路径为空/`/` 且返回 HTML）时记一次。
            // 判据只留"返回的是 HTML 文档"：Flink UI 的轮询都是 JSON，
            // 而入口页是 text/html —— 这样既不会漏记"打开 UI"，也不会被轮询刷屏。
            let is_entry_doc = method == axum::http::Method::GET && ctype.starts_with("text/html");
            if is_entry_doc {
                st.audit(
                    &user,
                    "ui.open",
                    &name,
                    &cluster,
                    &ns,
                    "ok",
                    Some(status.to_string()),
                    None,
                );
            }
            let mut builder = Response::builder().status(status.as_u16());
            builder = builder.header(header::CONTENT_TYPE, ctype);
            if let Some(loc) = location {
                builder = builder.header(header::LOCATION, loc);
            }
            builder
                .body(Body::from(bytes))
                .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
        }
        Err(e) => {
            st.audit(
                &user,
                "ui.open",
                &name,
                &cluster,
                &ns,
                "error",
                Some(e.to_string()),
                None,
            );
            ApiError(Error::Upstream {
                target: rest.base().to_string(),
                message: e.to_string(),
            })
            .into_response()
        }
    }
}

/// `http://host:port` + 路径 → `ws://host:port/path?query`
fn ws_url(base: &str, path: &str, query: &str) -> String {
    let base = base
        .replacen("http://", "ws://", 1)
        .replacen("https://", "wss://", 1);
    let mut url = format!(
        "{}/{}",
        base.trim_end_matches('/'),
        path.trim_start_matches('/')
    );
    if !query.is_empty() {
        url.push('?');
        url.push_str(query);
    }
    url
}

/// 双向转发 WebSocket 消息。任一侧关闭或出错就整体结束。
async fn bridge(mut client: WebSocket, upstream: String) {
    let stream = match tokio_tungstenite::connect_async(&upstream).await {
        Ok((s, _)) => s,
        Err(e) => {
            tracing::warn!(upstream = %upstream, error = %e, "ws upstream connect failed");
            let _ = client.send(AxMessage::Close(None)).await;
            return;
        }
    };
    let (mut up_tx, mut up_rx) = stream.split();

    loop {
        tokio::select! {
            // 浏览器 → JM
            msg = client.next() => match msg {
                Some(Ok(m)) => {
                    if let Some(t) = to_upstream(m) {
                        if up_tx.send(t).await.is_err() { break; }
                    } else {
                        break;
                    }
                }
                _ => break,
            },
            // JM → 浏览器
            msg = up_rx.next() => match msg {
                Some(Ok(m)) => {
                    if let Some(a) = to_client(m) {
                        if client.send(a).await.is_err() { break; }
                    } else {
                        break;
                    }
                }
                _ => break,
            },
        }
    }
}

fn to_upstream(m: AxMessage) -> Option<TgMessage> {
    match m {
        AxMessage::Text(t) => Some(TgMessage::Text(t.as_str().into())),
        AxMessage::Binary(b) => Some(TgMessage::Binary(b)),
        AxMessage::Ping(p) => Some(TgMessage::Ping(p)),
        AxMessage::Pong(p) => Some(TgMessage::Pong(p)),
        AxMessage::Close(_) => None, // 关闭由循环退出处理
    }
}

fn to_client(m: TgMessage) -> Option<AxMessage> {
    match m {
        TgMessage::Text(t) => Some(AxMessage::Text(t.as_str().into())),
        TgMessage::Binary(b) => Some(AxMessage::Binary(b)),
        TgMessage::Ping(p) => Some(AxMessage::Ping(p)),
        TgMessage::Pong(p) => Some(AxMessage::Pong(p)),
        TgMessage::Close(_) => None,
        TgMessage::Frame(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_ws_url_from_rest_base() {
        assert_eq!(
            ws_url("http://1.2.3.4:30081", "/ws", ""),
            "ws://1.2.3.4:30081/ws"
        );
        assert_eq!(
            ws_url("http://svc:8081", "ws", "a=1"),
            "ws://svc:8081/ws?a=1"
        );
    }

    #[test]
    fn blocks_all_write_shapes() {
        let p = Method::POST;
        assert!(is_write_path(&p, "/jobs/abc?mode=cancel"));
        assert!(is_write_path(&p, "/jobs/abc/stop"));
        assert!(is_write_path(&p, "/jars/upload"));
        assert!(is_write_path(&p, "/jobs/abc/savepoints"));
        assert!(is_write_path(&Method::DELETE, "/jobs/abc"));
        assert!(!is_write_path(&Method::GET, "/overview"));
        assert!(!is_write_path(&Method::GET, "/jobs/abc/checkpoints"));
    }
}
