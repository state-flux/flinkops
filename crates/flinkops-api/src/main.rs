//! 启动装配：只做"接线"，不含业务逻辑（业务在 routes/*，领域在 flinkops-core）。
use std::collections::HashMap;
use std::sync::Arc;

use flinkops_api::config::{ClusterSource, Config};
use flinkops_api::routes;
use flinkops_api::AppState;
use flinkops_k8s::Cluster;
use flinkops_store::Store;
use tracing::{info, warn};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // TLS：纯 Rust provider（rustls + RustCrypto）。必须在任何 TLS 客户端之前安装，
    // 否则首个握手会 panic（no process-level CryptoProvider）。见 crates/flinkops-tls。
    flinkops_tls::install();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,tower_http=warn".into()),
        )
        .with_target(false)
        .compact()
        .init();

    let cfg = Config::from_env();
    info!(
        bind = %cfg.bind,
        store = %cfg.store_dsn,
        web = %cfg.web_dir,
        clusters = cfg.clusters.len(),
        "starting flinkops"
    );

    // 1) 存储
    let store = Store::connect(&cfg.store_dsn).await?;
    store.migrate().await?;
    info!(backend = store.dialect().as_str(), "metadata store ready");
    store.seed_default_profile().await?;
    // 默认告警规则：表为空时落四条。否则"告警中心"永远是空的、每 60s 空转，
    // 用户以为平台不会报警（真机第一次打开就是这个状态）。
    match store.seed_default_alert_rules().await {
        Ok(0) => {}
        Ok(n) => info!(rules = n, "default alert rules seeded"),
        Err(e) => warn!(error = %e, "seed default alert rules failed"),
    }

    // 1.5) 单实例租约
    //
    // watcher、告警求值、保留期清理、MCP 令牌桶、写操作单飞表全是进程内状态。
    // 起两个副本不会"更 HA"，只会各自 upsert 同一份索引、重复发告警、
    // 让审批令牌被双花。K8s 没有给平台这一层选主，所以自己用一张表把门关上。
    //
    // - 拿到租约才开始干活；拿不到直接退出（退出码 3），让 kubelet 看到
    //   CrashLoopBackOff 而不是"两个实例都在跑但数据不对劲"。
    // - 显式放开用 `FLINKOPS_ALLOW_MULTI_INSTANCE=1`（只读多副本、或你确定
    //   后端 PG 且能容忍重复告警时）。
    let instance_id = format!(
        "{}#{}",
        local_hostname(),
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    );
    let lease_ttl = std::time::Duration::from_secs(cfg.lease_ttl_secs);
    if cfg.allow_multi_instance {
        warn!(
            instance = %instance_id,
            "FLINKOPS_ALLOW_MULTI_INSTANCE=1：已跳过单实例租约，多副本会重复 watch/告警/清理"
        );
    } else {
        let pid = std::process::id() as i64;
        match store
            .acquire_instance_lease(&instance_id, &local_hostname(), pid, lease_ttl)
            .await
        {
            Ok(None) => info!(instance = %instance_id, "instance lease acquired"),
            Ok(Some(holder)) => {
                eprintln!(
                    "\n另一个 FlinkOps 实例正在使用同一份元数据：{}\n\
                     \n\
                     多副本会各自 watch 同一批作业、重复发告警、让审批令牌被用两次。\n\
                     \n\
                     处理方式：\n\
                     \x20 1) 确认只跑一个副本（Helm 的 replicas 保持 1）\n\
                     \x20 2) 如果旧实例已经死了，等 {}s 租约过期后重启即可\n\
                     \x20 3) 只是想要只读多副本？设 FLINKOPS_ALLOW_MULTI_INSTANCE=1 并自担风险\n",
                    holder.holder(),
                    cfg.lease_ttl_secs
                );
                std::process::exit(3);
            }
            Err(e) => {
                // 租约表读不到说明库有问题；继续跑等于放弃一致性保护
                return Err(anyhow::anyhow!("无法获取单实例租约：{e}"));
            }
        }
    }

    // 2) 集群（失败不阻塞启动：至少静态页与只读视图能起来）
    let mut clusters = HashMap::new();
    // 保存接入来源：重连时按原路重建 client
    let mut sources = HashMap::new();
    for (id, src) in &cfg.clusters {
        sources.insert(id.clone(), src.clone());
        let connected = match src {
            ClusterSource::InCluster => Cluster::try_default(id.clone(), cfg.readonly).await,
            ClusterSource::Kubeconfig(path) => {
                Cluster::from_kubeconfig(id.clone(), path, cfg.readonly).await
            }
        };
        match connected {
            Ok(c) => {
                info!(cluster = %id, "cluster connected");
                clusters.insert(id.clone(), Arc::new(c));
            }
            Err(e) => warn!(cluster = %id, error = %e, "cluster unavailable"),
        }
    }

    // 2.5) 合并库里持久化的动态集群（env 优先，同 id 不覆盖）
    if let Ok(stored) = store.list_clusters().await {
        for (id, kind, path, ro) in stored {
            if clusters.contains_key(&id) {
                continue;
            }
            let src = if kind == "kubeconfig" {
                match path {
                    Some(p) => ClusterSource::Kubeconfig(p),
                    None => continue,
                }
            } else {
                ClusterSource::InCluster
            };
            let connected = match &src {
                ClusterSource::InCluster => Cluster::try_default(id.clone(), ro).await,
                ClusterSource::Kubeconfig(p) => Cluster::from_kubeconfig(id.clone(), p, ro).await,
            };
            match connected {
                Ok(c) => {
                    info!(cluster = %id, "cluster restored from store");
                    clusters.insert(id.clone(), Arc::new(c));
                    sources.insert(id.clone(), src);
                }
                Err(e) => warn!(cluster = %id, error = %e, "stored cluster unavailable"),
            }
        }
    }

    let (approvals_tx, _) = tokio::sync::broadcast::channel::<String>(64);
    let state = Arc::new(AppState {
        cfg: cfg.clone(),
        store,
        clusters: tokio::sync::RwLock::new(clusters),
        cluster_sources: tokio::sync::RwLock::new(sources),
        sql_sessions: tokio::sync::RwLock::new(HashMap::new()),
        sessions: tokio::sync::RwLock::new(HashMap::new()),
        rest_cache: tokio::sync::RwLock::new(HashMap::new()),
        throughput_cache: tokio::sync::RwLock::new(HashMap::new()),
        mcp_rate: tokio::sync::RwLock::new(HashMap::new()),
        sso_states: tokio::sync::RwLock::new(HashMap::new()),
        approvals_tx,
        prom_cache: tokio::sync::RwLock::new(None),
        sync_lock: tokio::sync::Mutex::new(()),
        heavy_cache: tokio::sync::RwLock::new(HashMap::new()),
        inflight: std::sync::Mutex::new(HashMap::new()),
        watchers: std::sync::Mutex::new(HashMap::new()),
        heavy_locks: std::sync::Mutex::new(HashMap::new()),
        actual_parallelism: std::sync::Mutex::new(HashMap::new()),
        login_throttle: std::sync::Mutex::new(HashMap::new()),
        last_index_at: std::sync::Mutex::new(None),
        http: reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()?,
    });

    // 3) 启动时同步一次作业索引
    if let Err(e) = routes::jobs::sync_clusters(&state, None, None, true).await {
        warn!(error = %e, "initial sync failed");
    }

    // 3.2) 每个集群挂 watch：作业变化实时进索引（轮询只做兜底对账）
    for (id, c) in state.cluster_entries().await {
        let handles = routes::jobs::spawn_cluster_watcher(state.clone(), id.clone(), c);
        state.replace_watchers(&id, handles);
        info!(cluster = %id, "job watcher started");
    }

    // 3.5) 后台：每 5 分钟对账一次索引（watch 断流期间兜底）
    //
    // 主路径是 watch（秒级）；这里只是"万一 watch 长时间断了"的保险，
    // 所以从 30s 放宽到 300s，减少无谓的全量 list。
    {
        let st = state.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(300));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                match routes::jobs::sync_clusters(&st, None, None, false).await {
                    Ok(0) => {}
                    Ok(n) => tracing::debug!(synced = n, "periodic job index resync"),
                    Err(e) => warn!(error = %e, "periodic sync failed"),
                }
            }
        });
    }

    // 3.6) 后台：租约心跳（TTL 的 1/3 一次）
    //
    // 心跳失败只告警不退出：数据库抖一下就把服务打死，比多实例风险更糟。
    // 真被抢走了会在下一轮 heartbeat 返回 false，日志里能直接看到。
    if !cfg.allow_multi_instance {
        let store = state.store.clone();
        let id = instance_id.clone();
        let every = (cfg.lease_ttl_secs / 3).max(3);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(every));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut warned = false;
            loop {
                tick.tick().await;
                match store.heartbeat_instance_lease(&id).await {
                    Ok(true) => {
                        if warned {
                            info!(instance = %id, "instance lease renewed");
                            warned = false;
                        }
                    }
                    Ok(false) => {
                        if !warned {
                            warn!(
                                instance = %id,
                                "instance lease 已不属于本进程（可能被另一实例抢占）：\
                                 请立即确认是否有多副本在跑，重复的 watcher/告警会互相覆盖"
                            );
                            warned = true;
                        }
                    }
                    Err(e) => warn!(error = %e, "instance lease heartbeat failed"),
                }
            }
        });
    }

    // 4) 后台：审计保留期清理 + DB 体积检查
    {
        let st = state.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(3600));
            loop {
                tick.tick().await;
                // 保留期优先读库（可在设置页热改），没有则用环境变量
                let retention = st
                    .store
                    .get_setting("audit_retention_days")
                    .await
                    .and_then(|v| v.parse::<i64>().ok())
                    .unwrap_or(st.cfg.audit_retention_days);
                let cutoff = (chrono::Utc::now() - chrono::Duration::days(retention))
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                match st.store.purge_audit(&cutoff).await {
                    Ok(n) if n > 0 => info!(deleted = n, "audit retention sweep"),
                    Ok(_) => {}
                    Err(e) => warn!(error = %e, "audit purge failed"),
                }
                match st.store.purge_sessions().await {
                    Ok(n) if n > 0 => info!(deleted = n, "expired sessions purged"),
                    Ok(_) => {}
                    Err(e) => warn!(error = %e, "session purge failed"),
                }
                if let Some(bytes) = st.store.db_bytes() {
                    let max_mb = st
                        .store
                        .get_setting("db_max_mb")
                        .await
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(st.cfg.db_max_mb);
                    let limit = max_mb * 1024 * 1024;
                    if bytes > limit {
                        warn!(bytes, limit, "database over configured max size");
                    }
                }
            }
        });
    }

    // 4.5) 告警求值：每 60s 扫一次作业索引（规则命中才写事件，去重）
    {
        let st = state.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
            loop {
                tick.tick().await;
                let n = routes::alerts::evaluate(&st).await;
                if n > 0 {
                    info!(events = n, "alert rules evaluated");
                }
            }
        });
    }

    // 5) 路由 + 监听
    // 租约释放要在 `state` 被 build 吃掉之后执行，所以先留一份 store 句柄
    let lease_store = state.store.clone();
    let app = routes::build(state);
    let listener = match tokio::net::TcpListener::bind(cfg.bind).await {
        Ok(l) => l,
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
            // 端口冲突是最常见的"IDE 里点两次运行"，这里给可读提示，
            // 而不是丢 30 层 backtrace 让人自己猜。
            eprintln!(
                "\n无法监听 {}：端口已被占用。\n\
                 \n\
                 多半是已经有一个实例在跑（IDE 里重复点运行，或上次没停掉）。\n\
                 \n\
                 排查：\n\
                 \x20 Windows     netstat -ano | findstr :{port}   然后 taskkill /PID <pid> /F\n\
                 \x20 macOS/Linux lsof -i :{port}\n\
                 \n\
                 换端口启动：FLINKOPS_BIND=127.0.0.1:18080\n",
                cfg.bind,
                port = cfg.bind.port()
            );
            std::process::exit(2);
        }
        Err(e) => return Err(anyhow::anyhow!("无法监听 {}: {e}", cfg.bind)),
    };
    info!(addr = %cfg.bind, "listening");

    // 双击启动（便携包 / 安装包）时，控制台里要能一眼看到"去哪儿访问"。
    // 横幅刻意全用 ASCII：Windows 控制台默认代码页不是 UTF-8，中文会变乱码。
    //
    // **绝不打印口令**：以前这里写死 `/ admin`，等于把默认凭据印在日志里
    // （journald / 容器日志 / 截图都会带着走）。现在只说"密码来自哪个变量"，
    // 只有检测到仍在用默认口令时才单独告警一次。
    let default_pwd = cfg.admin_password == "admin";
    let local_url = format!("http://{}:{}", display_host(&cfg.bind), cfg.bind.port());
    println!(
        "\n  FlinkOps {ver} is running\n  \
         open:   {url}\n  \
         login:  {user}  (password from FLINKOPS_ADMIN_PASSWORD)\n  \
         config: .env next to the exe (or env vars)   stop: Ctrl-C\n",
        ver = env!("CARGO_PKG_VERSION"),
        url = local_url,
        user = cfg.admin_user,
    );
    if default_pwd {
        println!(
            "  WARNING: FLINKOPS_ADMIN_PASSWORD is not set, using the built-in default.\n  \
             Change it now: sign in, then set a new password on the Settings page.\n  \
             Details: README -> 首次登录 / First sign-in\n"
        );
    }
    if cfg.open_browser {
        open_browser(&local_url);
    }

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    // 主动放租约：滚动重启时不用等 TTL 过期（否则新 Pod 会直接被 exit(3)）。
    if !cfg.allow_multi_instance {
        let _ = lease_store.release_instance_lease(&instance_id).await;
        info!(instance = %instance_id, "instance lease released");
    }
    Ok(())
}

/// 本机名（租约里只用于"谁在占着"的可读提示）：容器里通常是 Pod 名。
fn local_hostname() -> String {
    for key in ["HOSTNAME", "COMPUTERNAME"] {
        if let Ok(v) = std::env::var(key) {
            let v = v.trim().to_string();
            if !v.is_empty() {
                return v;
            }
        }
    }
    "unknown-host".to_string()
}

/// 展示用的主机名：监听 `0.0.0.0` / `[::]` 时点击用的应该是本机回环地址。
fn display_host(bind: &std::net::SocketAddr) -> String {
    let ip = bind.ip();
    if ip.is_unspecified() {
        return "127.0.0.1".to_string();
    }
    match ip {
        std::net::IpAddr::V6(v6) => format!("[{v6}]"),
        std::net::IpAddr::V4(v4) => v4.to_string(),
    }
}

/// 用系统默认浏览器打开 URL（失败就只记一条 debug，不影响服务）。
fn open_browser(url: &str) {
    #[cfg(target_os = "windows")]
    let spawned = std::process::Command::new("cmd")
        .args(["/C", "start", "", url])
        .spawn();
    #[cfg(target_os = "macos")]
    let spawned = std::process::Command::new("open").arg(url).spawn();
    #[cfg(all(unix, not(target_os = "macos")))]
    let spawned = std::process::Command::new("xdg-open").arg(url).spawn();
    if spawned.is_err() {
        tracing::debug!(url, "could not open a browser automatically");
    }
}

/// 优雅停机：收到 Ctrl-C / SIGTERM 后停止接新连接，等在途请求收尾。
///
/// 没有它时，滚动更新/重启会把正在写审计、正在 apply 的请求直接掐断。
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutdown signal received, draining…");
    // 给后台审计/同步任务一点时间落库
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}
