//! Flink JobManager REST 客户端（WebUI 背后的同一套接口）。
//!
//! 原则：**单作业能查到的实时数据一律走这里**，Prometheus 只补历史。
//! 两个硬约束必须遵守，否则会拖慢生产作业：
//! 1. metrics 必须用 `?get=a,b,c` 批量，禁止空 `get`（会扫全量）；
//! 2. 单个 JobManager 是单线程 async，调用方要限并发（默认 4/作业）+ 2s 超时；
//! 3. 背压端点每次请求会采样 100 次任务线程，30–60s 一次即可。
use std::collections::BTreeMap;
use std::time::Duration;

use flinkops_types::{Error, Result};
use serde::Serialize;
use serde_json::Value;

/// 常用指标名（一次批量取，别分开请求）。
/// Job 级指标：只放 Flink 1.15 → 1.20 都存在的名字。
///
/// 注意：`numRecordsInPerSecond` 这类吞吐指标**不在 job 级**（1.15 的
/// `/jobs/:id/metrics` 里没有），必须按 vertex 聚合，见 `job_throughput`。
pub const LIVE_METRICS: &[&str] = &[
    "numberOfCompletedCheckpoints",
    "numberOfFailedCheckpoints",
    "lastCheckpointDuration",
    "lastCheckpointSize",
    "fullRestarts",
    "uptime",
];

/// 从 metrics 响应里取值。兼容两种线上格式：
/// - Flink ≤1.15 及部分版本：`[{"id":"x","value":"1"}]`
/// - 新版本：`{"id":"jobid","metrics":[{"id":"x","value":"1"}]}`
fn parse_metrics(v: &Value) -> BTreeMap<String, f64> {
    let empty: &[Value] = &[];
    let items: &[Value] = match v {
        Value::Array(a) => a.as_slice(),
        Value::Object(_) => v
            .get("metrics")
            .and_then(|m| m.as_array())
            .map(|a| a.as_slice())
            .unwrap_or(empty),
        _ => empty,
    };
    let mut out = BTreeMap::new();
    for item in items {
        let Some(id) = item.get("id").and_then(|x| x.as_str()) else {
            continue;
        };
        let Some(raw) = item.get("value").and_then(|x| x.as_str()) else {
            continue;
        };
        if let Ok(n) = raw.parse::<f64>() {
            out.insert(id.to_string(), n);
        }
    }
    out
}

/// 累计吞吐（records in / out，按 vertex 求和）。
///
/// `rate_*` 是该顶点 subtask 级 `*PerSecond` 的聚合和：Flink 1.15+ 在 vertex 级
/// `/metrics` 里取不到 `numRecordsIn/Out`（返回 `[]`），只有 subtask 聚合接口稳定可用。
#[derive(Debug, Clone, Copy, Default)]
pub struct Throughput {
    pub records_in: f64,
    pub records_out: f64,
    pub rate_in: f64,
    pub rate_out: f64,
    pub vertices: usize,
}

/// 解析 subtask 聚合格式：`[{"id":"x","min":..,"max":..,"avg":..,"sum":..}]`。
fn parse_agg(v: &Value) -> BTreeMap<String, f64> {
    let empty: &[Value] = &[];
    let items: &[Value] = match v {
        Value::Array(a) => a.as_slice(),
        _ => empty,
    };
    let mut out = BTreeMap::new();
    for item in items {
        let Some(id) = item.get("id").and_then(|x| x.as_str()) else {
            continue;
        };
        let n = item
            .get("sum")
            .and_then(|x| x.as_f64())
            .or_else(|| item.get("avg").and_then(|x| x.as_f64()));
        if let Some(n) = n {
            out.insert(id.to_string(), n);
        }
    }
    out
}

/// checkpoint 结构化报告。
#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointReport {
    pub completed: i64,
    pub failed: i64,
    pub restored: i64,
    pub in_progress: i64,
    /// 最近一次成功 checkpoint 的触发时间（毫秒）
    pub last_completed_ts: Option<i64>,
    pub last_completed_duration_ms: Option<i64>,
    pub last_completed_size: Option<i64>,
    /// 从最新往回数，连续 FAILED 的条数
    pub consecutive_failures: i64,
    /// 最近一次失败的 `failure_message`（归因的原材料）
    pub last_failure_message: Option<String>,
    pub last_failure_ts: Option<i64>,
    /// 时间线（按 id 升序，最新在最后）
    pub history: Vec<CheckpointEntry>,
}

/// 时间线上的一条 checkpoint。
#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointEntry {
    pub id: i64,
    /// COMPLETED | FAILED | IN_PROGRESS
    pub status: String,
    pub is_savepoint: bool,
    /// 触发时间（毫秒）
    pub trigger_ts: Option<i64>,
    pub duration_ms: Option<i64>,
    pub size: Option<i64>,
    /// 失败时的原始信息（截断，避免把整段堆栈塞进 API）
    pub failure_message: Option<String>,
    /// 归因结果：storage / timeout / alignment / state_size / tm_lost /
    /// serialization / disk / unknown（只有 FAILED 才有）
    pub failure_class: Option<String>,
}

impl CheckpointReport {
    /// 最近一次成功 checkpoint 距今秒数。
    pub fn last_completed_age_secs(&self, now_ms: i64) -> Option<f64> {
        let ts = self.last_completed_ts?;
        if ts <= 0 {
            return None;
        }
        Some(((now_ms - ts) as f64 / 1000.0).max(0.0))
    }

    /// 只取最后 `n` 条（时间线接口用，避免一次返回几百条）。
    pub fn tail(&self, n: usize) -> Vec<CheckpointEntry> {
        let skip = self.history.len().saturating_sub(n);
        self.history[skip..].to_vec()
    }
}

fn field_ms(item: &Value, keys: &[&str]) -> Option<i64> {
    keys.iter().find_map(|k| {
        item.get(*k)
            .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse().ok()))
    })
}

/// 解析 `/jobs/:id/checkpoints`。
///
/// `history[]` 的顺序在不同版本上不保证（Flink 文档写"倒序"，实测 1.15 是正序），
/// 所以先按 `id` 排序再从头数连续失败 —— 依赖返回顺序会让判定时对时错。
fn parse_checkpoints(v: &Value) -> CheckpointReport {
    let mut r = CheckpointReport {
        completed: v
            .pointer("/counts/completed")
            .and_then(|x| x.as_i64())
            .unwrap_or(0),
        failed: v
            .pointer("/counts/failed")
            .and_then(|x| x.as_i64())
            .unwrap_or(0),
        restored: v
            .pointer("/counts/restored")
            .and_then(|x| x.as_i64())
            .unwrap_or(0),
        in_progress: v
            .pointer("/counts/in_progress")
            .and_then(|x| x.as_i64())
            .unwrap_or(0),
        ..Default::default()
    };
    if let Some(c) = v.pointer("/latest/completed") {
        r.last_completed_ts = field_ms(c, &["trigger_timestamp", "latest_ack_timestamp"]);
        r.last_completed_duration_ms = field_ms(c, &["end_to_end_duration", "duration"]);
        r.last_completed_size = field_ms(c, &["state_size", "size"]);
    }

    let mut history: Vec<&Value> = v
        .get("history")
        .and_then(|h| h.as_array())
        .map(|a| a.iter().collect())
        .unwrap_or_default();
    history.sort_by_key(|c| c.get("id").and_then(|x| x.as_i64()).unwrap_or(0));

    for c in &history {
        let message = c
            .get("failure_message")
            .or_else(|| c.get("failureMessage"))
            .and_then(|m| m.as_str())
            .filter(|m| !m.trim().is_empty())
            .map(|m| truncate(m.trim(), 500));
        r.history.push(CheckpointEntry {
            id: c.get("id").and_then(|x| x.as_i64()).unwrap_or(0),
            status: c
                .get("status")
                .and_then(|s| s.as_str())
                .unwrap_or("UNKNOWN")
                .to_string(),
            is_savepoint: c
                .get("is_savepoint")
                .and_then(|b| b.as_bool())
                .unwrap_or(false),
            trigger_ts: field_ms(c, &["trigger_timestamp"]),
            duration_ms: field_ms(c, &["end_to_end_duration", "duration"]),
            size: field_ms(c, &["state_size", "size"]),
            // 归因放在 API 层做（core::classify_checkpoint_failure），
            // 这里只保留原始信息，rest crate 不依赖 core。
            failure_message: message,
            failure_class: None,
        });
    }

    for c in history.iter().rev() {
        let status = c.get("status").and_then(|s| s.as_str()).unwrap_or("");
        if status.eq_ignore_ascii_case("FAILED") {
            r.consecutive_failures += 1;
            if r.last_failure_message.is_none() {
                r.last_failure_message = c
                    .get("failure_message")
                    .or_else(|| c.get("failureMessage"))
                    .and_then(|m| m.as_str())
                    .filter(|m| !m.trim().is_empty())
                    .map(|m| truncate(m.trim(), 500));
                r.last_failure_ts = field_ms(c, &["trigger_timestamp"]);
            }
        } else if status.eq_ignore_ascii_case("IN_PROGRESS") {
            if r.consecutive_failures > 0 {
                break; // 正在跑的那次不打断"连续失败"，但也别继续往前数
            }
        } else {
            break;
        }
    }
    r
}

/// 截断字符串（按字符边界，避免把 UTF-8 切断）。
fn truncate(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max).collect();
    out.push('…');
    out
}

/// 解析 subtask 级指标：`[{"id":"0.busyTimeMsPerSecond","value":"950"}]`。
///
/// 保留：`subtasks/metrics` 在部分版本/接口上确实返回逐 subtask 形态，
/// 但 1.15 实测是聚合形态（见 `parse_subtask_stats`）。判倾斜请用统计量那条路。
#[allow(dead_code)]
fn parse_subtask_values(v: &Value) -> BTreeMap<i64, f64> {
    let empty: &[Value] = &[];
    let items: &[Value] = match v {
        Value::Array(a) => a.as_slice(),
        Value::Object(_) => v
            .get("metrics")
            .and_then(|m| m.as_array())
            .map(|a| a.as_slice())
            .unwrap_or(empty),
        _ => empty,
    };
    let mut out = BTreeMap::new();
    for item in items {
        let Some(id) = item.get("id").and_then(|x| x.as_str()) else {
            continue;
        };
        // id 形如 "<subtask>.<metricName>"；指标名本身可能带点，所以只切第一个
        let Some((sub, _)) = id.split_once('.') else {
            continue;
        };
        let Ok(sub) = sub.parse::<i64>() else {
            continue;
        };
        let Some(raw) = item.get("value").and_then(|x| x.as_str()) else {
            continue;
        };
        if let Ok(n) = raw.parse::<f64>() {
            out.insert(sub, n);
        }
    }
    out
}

/// max/median 比值：倾斜度。少于 2 个子任务时没有"倾斜"可言。
///
/// ⚠️ 只在**拿得到逐 subtask 值**时可用（例如火焰图接口）。`subtasks/metrics`
/// 给的是聚合量，那里请用 `skew_from_stats` —— 早期这里被误用，导致倾斜恒为 null。
#[allow(dead_code)]
pub fn skew_ratio(values: &BTreeMap<i64, f64>) -> Option<f64> {
    if values.len() < 2 {
        return None;
    }
    let mut xs: Vec<f64> = values.values().copied().collect();
    xs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let max = *xs.last()?;
    let mid = xs.len() / 2;
    let median = if xs.len().is_multiple_of(2) {
        (xs[mid - 1] + xs[mid]) / 2.0
    } else {
        xs[mid]
    };
    if median <= 0.0 {
        // 一半以上子任务完全没活干：这就是最严重的倾斜。
        // 上限取 100 而不是 f64::MAX——这个值会被 health 直接格式化进用户可见的原因里，
        // MAX 会显示成 1.7976931348623157e308。
        return if max > 0.0 { Some(100.0) } else { None };
    }
    Some((max / median).min(100.0))
}

#[derive(Clone)]
pub struct FlinkRest {
    http: reqwest::Client,
    base: String,
}

/// 跨 subtask 的统计量（Flink 的 `subtasks/metrics` 聚合响应）。
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct SubtaskStats {
    pub min: f64,
    pub max: f64,
    pub avg: f64,
    pub sum: f64,
}

/// 解析 `subtasks/metrics` 的响应，两种形态都认：
/// - 聚合形态：`[{"id":"busyTimeMsPerSecond","min":..,"max":..,"avg":..,"sum":..}]`（1.15 实测）
/// - 逐 subtask 形态：`[{"id":"0.busyTimeMsPerSecond","value":".."}, …]`（部分版本/接口）
fn parse_subtask_stats(v: &Value) -> Option<SubtaskStats> {
    let items = v
        .get("metrics")
        .and_then(|m| m.as_array())
        .or_else(|| v.as_array())?;

    // 形态一：聚合
    if let Some(agg) = items
        .iter()
        .find(|i| i.get("max").is_some() || i.get("avg").is_some() || i.get("sum").is_some())
    {
        let num = |k: &str| agg.get(k).and_then(|x| x.as_f64()).unwrap_or(0.0);
        return Some(SubtaskStats {
            min: num("min"),
            max: num("max"),
            avg: num("avg"),
            sum: num("sum"),
        });
    }

    // 形态二：逐 subtask → 就地聚合
    let mut xs: Vec<f64> = Vec::new();
    for item in items {
        let Some(id) = item.get("id").and_then(|x| x.as_str()) else {
            continue;
        };
        if !id.contains('.') {
            continue;
        }
        if let Some(n) = item
            .get("value")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse::<f64>().ok())
        {
            xs.push(n);
        }
    }
    if xs.is_empty() {
        return None;
    }
    let sum: f64 = xs.iter().sum();
    Some(SubtaskStats {
        min: xs.iter().copied().fold(f64::INFINITY, f64::min),
        max: xs.iter().copied().fold(f64::NEG_INFINITY, f64::max),
        avg: sum / xs.len() as f64,
        sum,
    })
}

/// 由统计量算倾斜度：`max / avg`。
///
/// 为什么不用"max/median"：`subtasks/metrics` 只给聚合量，不给中位数；
/// 而 max/avg 对"少数子任务吃满"同样敏感（比 max/median 略保守，正好少误报）。
/// 全部子任务为 0（空闲）返回 None——那不是倾斜，是没数据。
pub fn skew_from_stats(s: &SubtaskStats) -> Option<f64> {
    if s.max <= 0.0 {
        return None;
    }
    if s.avg <= 0.0 {
        // 有子任务在跑、平均值却是 0：只可能是统计口径问题，按最严重处理
        return Some(100.0);
    }
    Some((s.max / s.avg).min(100.0))
}

#[derive(Debug, Clone)]
pub enum LogTarget {
    JobManagerMain,
    JobManagerStdout,
    TaskManager(String),
}

impl FlinkRest {
    pub fn new(base: impl Into<String>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .connect_timeout(Duration::from_millis(500))
            .pool_max_idle_per_host(8)
            .build()
            .unwrap_or_else(|e| {
                // 不能 unwrap_or_default：那会得到一个"没有超时"的 client，
                // 后端卡住时请求会一直挂着。
                tracing::error!(error = %e, "build reqwest client failed, falling back with 5s timeout");
                reqwest::Client::builder()
                    .timeout(Duration::from_secs(5))
                    .build()
                    .expect("plain client")
            });
        Self {
            http,
            base: base.into().trim_end_matches('/').to_string(),
        }
    }

    /// 用调用方提供的 client（共享连接池，避免每个请求都重新握手）。
    pub fn with_client(base: impl Into<String>, http: reqwest::Client) -> Self {
        Self {
            http,
            base: base.into().trim_end_matches('/').to_string(),
        }
    }

    /// 平台在集群内时，直接用 Operator 生成的 rest Service DNS。
    pub fn for_job(namespace: &str, name: &str) -> Self {
        Self::new(format!(
            "http://{name}-rest.{namespace}.svc.cluster.local:8081"
        ))
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    pub async fn get_json(&self, path: &str) -> Result<Value> {
        let url = format!("{}{}", self.base, path);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| Error::Upstream {
                target: url.clone(),
                message: e.to_string(),
            })?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(Error::Upstream {
                target: url,
                message: format!("{status}: {}", body.chars().take(300).collect::<String>()),
            });
        }
        resp.json::<Value>().await.map_err(|e| Error::Upstream {
            target: url,
            message: format!("decode json: {e}"),
        })
    }

    pub async fn get_text(&self, path: &str) -> Result<String> {
        self.get_text_limited(path, 2 * 1024 * 1024).await
    }

    /// 带字节上限的文本读取：日志文件可能是几百 MB，全量进内存会打爆进程。
    /// 超限时保留**尾部**（排障最关心最近的异常）并加截断标记。
    pub async fn get_text_limited(&self, path: &str, max_bytes: usize) -> Result<String> {
        let url = format!("{}{}", self.base, path);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| Error::Upstream {
                target: url.clone(),
                message: e.to_string(),
            })?;
        let status = resp.status();
        if !status.is_success() {
            return Err(Error::Upstream {
                target: url,
                message: status.to_string(),
            });
        }
        let bytes = resp.bytes().await.map_err(|e| Error::Upstream {
            target: url.clone(),
            message: e.to_string(),
        })?;
        if bytes.len() <= max_bytes {
            return Ok(String::from_utf8_lossy(&bytes).to_string());
        }
        let tail = &bytes[bytes.len() - max_bytes..];
        Ok(format!(
            "[已截断] 日志共 {} 字节，仅显示最后 {} KB\n{}",
            bytes.len(),
            max_bytes / 1024,
            String::from_utf8_lossy(tail)
        ))
    }

    pub async fn post_json(&self, path: &str, body: Value) -> Result<Value> {
        let url = format!("{}{}", self.base, path);
        let resp = self
            .http
            .post(&url)
            .json(&body)
            .send()
            .await
            .map_err(|e| Error::Upstream {
                target: url.clone(),
                message: e.to_string(),
            })?;
        let status = resp.status();
        if !status.is_success() {
            return Err(Error::Upstream {
                target: url,
                message: status.to_string(),
            });
        }
        resp.json::<Value>().await.map_err(|e| Error::Upstream {
            target: url,
            message: format!("decode json: {e}"),
        })
    }

    // ------------------------------------------------------------ jobs

    pub async fn overview(&self) -> Result<Value> {
        self.get_json("/overview").await
    }

    pub async fn job(&self, job_id: &str) -> Result<Value> {
        self.get_json(&format!("/jobs/{job_id}")).await
    }

    pub async fn jobs_overview(&self) -> Result<Value> {
        self.get_json("/jobs/overview").await
    }

    pub async fn job_config(&self, job_id: &str) -> Result<Value> {
        self.get_json(&format!("/jobs/{job_id}/config")).await
    }

    pub async fn exceptions(&self, job_id: &str) -> Result<Value> {
        self.get_json(&format!("/jobs/{job_id}/exceptions")).await
    }

    /// 批量取指标。**必须传非空 ids**。
    pub async fn metrics(&self, job_id: &str, ids: &[&str]) -> Result<BTreeMap<String, f64>> {
        if ids.is_empty() {
            return Err(Error::BadRequest(
                "metrics: ids 不能为空（避免全量扫描）".into(),
            ));
        }
        let joined = ids.join(",");
        let v = self
            .get_json(&format!("/jobs/{job_id}/metrics?get={joined}"))
            .await?;
        Ok(parse_metrics(&v))
    }

    /// 直接触发 savepoint（不走 FlinkStateSnapshot CR）。
    /// 返回 Flink 的 request-id，可用 `/jobs/:id/savepoints/:triggerId` 查进度。
    pub async fn trigger_savepoint(&self, job_id: &str, target_dir: Option<&str>) -> Result<Value> {
        let mut body = serde_json::json!({ "cancel-job": false });
        if let Some(dir) = target_dir {
            body["target-dir"] = serde_json::json!(dir);
        }
        self.post_json(&format!("/jobs/{job_id}/savepoints"), body)
            .await
    }

    /// 取消作业（`PATCH /jobs/:id?mode=cancel`）。
    pub async fn cancel_job(&self, job_id: &str) -> Result<()> {
        let url = format!("{}/jobs/{}?mode=cancel", self.base, job_id);
        let resp = self
            .http
            .patch(&url)
            .send()
            .await
            .map_err(|e| Error::Upstream {
                target: "flink-rest".into(),
                message: format!("{url}: {e}"),
            })?;
        if !resp.status().is_success() {
            let code = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(Error::Upstream {
                target: "flink-rest".into(),
                message: format!(
                    "cancel -> {code}: {}",
                    body.chars().take(200).collect::<String>()
                ),
            });
        }
        Ok(())
    }

    /// 轮询 savepoint 直到完成，返回最终路径（失败返回 None）。
    pub async fn wait_savepoint(
        &self,
        job_id: &str,
        trigger_id: &str,
        timeout_secs: u64,
    ) -> Result<Option<String>> {
        let url = format!("{}/jobs/{}/savepoints/{}", self.base, job_id, trigger_id);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(timeout_secs);
        loop {
            let resp = self
                .http
                .get(&url)
                .send()
                .await
                .map_err(|e| Error::Upstream {
                    target: "flink-rest".into(),
                    message: format!("{url}: {e}"),
                })?;
            let v: Value = resp.json().await.unwrap_or(Value::Null);
            let status = v
                .get("status")
                .and_then(|x| x.get("id"))
                .and_then(|x| x.as_str())
                .unwrap_or("");
            match status {
                "COMPLETED" => {
                    return Ok(v
                        .get("operation")
                        .and_then(|o| o.get("location"))
                        .and_then(|x| x.as_str())
                        .map(String::from))
                }
                "FAILED" => return Ok(None),
                _ => {}
            }
            if std::time::Instant::now() > deadline {
                return Ok(None);
            }
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
    }

    /// checkpoint 统计（counts + 最近一次）。历史明细不在这里。
    pub async fn checkpoints(&self, job_id: &str) -> Result<Value> {
        self.get_json(&format!("/jobs/{job_id}/checkpoints")).await
    }

    /// checkpoint 结构化报告：计数 + 最近一次成功的时间/耗时/大小 + 尾部连续失败。
    ///
    /// 为什么要单独解析：`/checkpoints` 的 `history[]` 里才有 `failure_message`，
    /// 而那正是"checkpoint 为什么坏"的唯一线索。以前平台只取 `counts`，
    /// 于是"连续失败 30 分钟"这件事在界面上完全看不出来。
    pub async fn checkpoints_report(&self, job_id: &str) -> Result<CheckpointReport> {
        let v = self.checkpoints(job_id).await?;
        Ok(parse_checkpoints(&v))
    }

    /// 某个顶点上**跨 subtask 的聚合统计**（min/max/avg/sum）。
    ///
    /// 真机实测（Flink 1.15）：`/vertices/:vid/subtasks/metrics?get=X` 返回的是
    /// **聚合**形态 `[{"id":"busyTimeMsPerSecond","min":..,"max":..,"avg":..,"sum":..}]`，
    /// 不是逐 subtask 的 `"0.busyTimeMsPerSecond"`（要逐个拿得对每个 subtask 单独发请求）。
    /// 早期实现按 `"N.metric"` 解析，于是倾斜度恒为 null —— 倾斜检测等于没上线。
    ///
    /// 这里两种形态都吃：聚合直接用；万一某个版本返回逐 subtask，就地聚合成统计量。
    pub async fn subtask_stats(
        &self,
        job_id: &str,
        vertex_id: &str,
        id: &str,
    ) -> Result<Option<SubtaskStats>> {
        let v = self
            .get_json(&format!(
                "/jobs/{job_id}/vertices/{vertex_id}/subtasks/metrics?get={id}"
            ))
            .await?;
        Ok(parse_subtask_stats(&v))
    }

    /// 顶点级背压（会采样 100 次任务线程，别高频调用）。
    pub async fn backpressure(&self, job_id: &str, vertex_id: &str) -> Result<Value> {
        self.get_json(&format!("/jobs/{job_id}/vertices/{vertex_id}/backpressure"))
            .await
    }

    pub async fn vertices(&self, job_id: &str) -> Result<Value> {
        self.get_json(&format!("/jobs/{job_id}")).await
    }

    /// 作业计划（拓扑）：真机（1.15）返回 `{"plan":{"nodes":[…],"edges":…}}`，
    /// 其中 `nodes[].id` **就是 vertex id**，`nodes[].inputs[]` 描述入边。
    /// 早期实现假设 `nodes` 在顶层，于是"拓扑永远是空的"——别再用顶层取。
    pub async fn plan(&self, job_id: &str) -> Result<Value> {
        let v = self.get_json(&format!("/jobs/{job_id}/plan")).await?;
        Ok(v.get("plan").cloned().unwrap_or(v))
    }

    /// vertex 级指标（吞吐、busy、背压都在这一层）。
    pub async fn vertex_metrics(
        &self,
        job_id: &str,
        vertex_id: &str,
        ids: &[&str],
    ) -> Result<BTreeMap<String, f64>> {
        if ids.is_empty() {
            return Err(Error::BadRequest("vertex metrics: ids 不能为空".into()));
        }
        let joined = ids.join(",");
        let v = self
            .get_json(&format!(
                "/jobs/{job_id}/vertices/{vertex_id}/metrics?get={joined}"
            ))
            .await?;
        Ok(parse_metrics(&v))
    }

    /// 顶点 × subtask 聚合指标（`/vertices/:id/subtasks/metrics`，返回 `sum`）。
    ///
    /// 为什么不直接用 `vertex_metrics`：Flink 1.15 的 vertex 级 `/metrics` 对
    /// `numRecordsIn/numRecordsOut/*PerSecond` 一律返回 `[]`（实测），subtask 聚合
    /// 接口才是稳的。作业顶点通常 1–6 个，串行请求可接受。
    pub async fn vertex_subtask_metrics(
        &self,
        job_id: &str,
        vertex_id: &str,
        ids: &[&str],
    ) -> Result<BTreeMap<String, f64>> {
        if ids.is_empty() {
            return Err(Error::BadRequest("subtask metrics: ids 不能为空".into()));
        }
        let joined = ids.join(",");
        let v = self
            .get_json(&format!(
                "/jobs/{job_id}/vertices/{vertex_id}/subtasks/metrics?get={joined}"
            ))
            .await?;
        Ok(parse_agg(&v))
    }

    /// Job 的累计 + 实时吞吐：取 `/jobs/:id` 的 vertices，再逐 vertex 求 subtask 聚合之和。
    ///
    /// 语义与 Flink UI 一致（job 级没有吞吐指标）：跨顶点求和，链式算子会重复计数，
    /// 只用于"有没有在动"的判断，不做计费口径。
    pub async fn job_throughput(&self, job_id: &str) -> Result<Throughput> {
        let job = self.job(job_id).await?;
        let verts = job
            .get("vertices")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();

        let mut out = Throughput::default();
        for v in verts {
            let Some(vid) = v.get("id").and_then(|x| x.as_str()) else {
                continue;
            };
            match self
                .vertex_subtask_metrics(
                    job_id,
                    vid,
                    &[
                        "numRecordsIn",
                        "numRecordsOut",
                        "numRecordsInPerSecond",
                        "numRecordsOutPerSecond",
                    ],
                )
                .await
            {
                Ok(m) => {
                    out.records_in += m.get("numRecordsIn").copied().unwrap_or(0.0);
                    out.records_out += m.get("numRecordsOut").copied().unwrap_or(0.0);
                    out.rate_in += m.get("numRecordsInPerSecond").copied().unwrap_or(0.0);
                    out.rate_out += m.get("numRecordsOutPerSecond").copied().unwrap_or(0.0);
                    out.vertices += 1;
                }
                // 单个 vertex 取不到不影响整体
                Err(_) => continue,
            }
        }
        Ok(out)
    }

    pub async fn taskmanagers(&self) -> Result<Value> {
        self.get_json("/taskmanagers").await
    }

    // ------------------------------------------------------------ logs

    /// 注意：K8s 上默认只输出 stdout，`/jobmanager/log` 需要 log4j 配了
    /// file appender 才有内容；生产优先用 Pod logs（kubectl logs / Loki）。
    pub async fn log(&self, target: LogTarget) -> Result<String> {
        let path = match target {
            LogTarget::JobManagerMain => "/jobmanager/log".to_string(),
            LogTarget::JobManagerStdout => "/jobmanager/stdout".to_string(),
            LogTarget::TaskManager(id) => format!("/taskmanagers/{id}/stdout"),
        };
        self.get_text(&path).await
    }

    // ------------------------------------------------------------ profiler

    /// FLIP-375（Flink 1.18+）：async-profiler 全进程采样。
    pub async fn profiler_jobmanager(&self, duration_secs: u32) -> Result<Value> {
        self.post_json(
            "/jobmanager/profiler",
            serde_json::json!({ "type": "full", "duration": duration_secs }),
        )
        .await
    }

    pub async fn profiler_taskmanager(&self, tm_id: &str, duration_secs: u32) -> Result<Value> {
        self.post_json(
            &format!("/taskmanagers/{tm_id}/profiler"),
            serde_json::json!({ "type": "full", "duration": duration_secs }),
        )
        .await
    }

    /// 顶点级火焰图（Flink 1.13+，轻量线程栈采样）。
    pub async fn vertex_flamegraph(
        &self,
        job_id: &str,
        vertex_id: &str,
        kind: &str,
    ) -> Result<Value> {
        self.get_json(&format!(
            "/jobs/{job_id}/vertices/{vertex_id}/flamegraph?type={kind}"
        ))
        .await
    }
}

// ---------------------------------------------------------------- SQL Gateway

/// Flink SQL Gateway（1.16+ 的独立进程，默认 8083）。
///
/// 注意：它和 JobManager REST 不是一个东西，base 也不同。
#[derive(Clone)]
pub struct SqlGateway {
    base: String,
    http: reqwest::Client,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SqlResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub row_count: usize,
    pub truncated: bool,
    pub took_ms: u64,
    /// INSERT 类语句提交后 Flink 返回的 jobId
    pub job_id: Option<String>,
}

impl SqlGateway {
    pub fn new(base: impl Into<String>, http: reqwest::Client) -> Self {
        Self {
            base: base.into().trim_end_matches('/').to_string(),
            http,
        }
    }

    async fn post(&self, path: &str, body: serde_json::Value) -> Result<serde_json::Value> {
        let url = format!("{}{}", self.base, path);
        let resp = self
            .http
            .post(&url)
            .json(&body)
            .send()
            .await
            .map_err(|e| Error::Upstream {
                target: "sql-gateway".into(),
                message: format!("{url}: {e}"),
            })?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(Error::Upstream {
                target: "sql-gateway".into(),
                message: format!(
                    "{path} -> {status}: {}",
                    text.chars().take(300).collect::<String>()
                ),
            });
        }
        serde_json::from_str(&text)
            .map_err(|e| Error::Internal(format!("sql-gateway 解码失败: {e}")))
    }

    /// 开一个 SQL 会话，返回 session handle。
    /// 打开一个 SQL 会话。
    ///
    /// `props` 决定这条会话**在哪个集群上跑**：不传（或空对象）时网关用它自己的
    /// 本地上下文，`fetchResults` 必然失败（实测 SQL Gateway 1.16 返回
    /// `SqlGatewayException: Failed to fetchResults`）。远端执行至少要：
    /// `execution.target=remote` + `rest.address` + `rest.port`。
    pub async fn open_session(&self, props: serde_json::Value) -> Result<String> {
        let v = self
            .post("/v1/sessions", serde_json::json!({ "properties": props }))
            .await?;
        v.get("sessionHandle")
            .and_then(|x| x.as_str())
            .map(String::from)
            .ok_or_else(|| Error::Internal("sql-gateway: 响应里没有 sessionHandle".into()))
    }

    /// 提交一条语句，返回 operation handle。
    pub async fn execute(&self, session: &str, sql: &str) -> Result<String> {
        let v = self
            .post(
                &format!("/v1/sessions/{session}/statements"),
                serde_json::json!({ "statement": sql }),
            )
            .await?;
        v.get("operationHandle")
            .and_then(|x| x.as_str())
            .map(String::from)
            .ok_or_else(|| Error::Internal("sql-gateway: 响应里没有 operationHandle".into()))
    }

    /// 取结果：gateway 是分页的，要跟随 nextResultUri 累积到 max_rows。
    pub async fn fetch(&self, session: &str, op: &str, max_rows: usize) -> Result<SqlResult> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(90);
        let mut uri = format!(
            // 不要带 `?rowFormat=JSON`：这个参数是 Flink 1.17+ 才有的，1.16 的
            // FetchResultsHandler 收到它会直接抛异常（实测 500 "Failed to fetchResults"）。
            "{}/v1/sessions/{session}/operations/{op}/result/0",
            self.base
        );
        let mut columns: Vec<String> = Vec::new();
        let mut data: Vec<serde_json::Value> = Vec::new();

        loop {
            let resp = self
                .http
                .get(&uri)
                .send()
                .await
                .map_err(|e| Error::Upstream {
                    target: "sql-gateway".into(),
                    message: format!("{uri}: {e}"),
                })?;
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();

            let v: serde_json::Value = match serde_json::from_str(&text) {
                Ok(v) => v,
                Err(_e) => {
                    return Err(Error::Internal(format!(
                        "sql-gateway 返回非 JSON（{status}）: {}",
                        text.chars().take(200).collect::<String>()
                    )))
                }
            };

            let rt = v.get("resultType").and_then(|x| x.as_str()).unwrap_or("");

            // 还在算
            if status.as_u16() == 202 || rt == "NOT_READY" || rt == "PAYLOAD_NOT_READY" {
                if std::time::Instant::now() > deadline {
                    return Err(Error::Upstream {
                        target: "sql-gateway".into(),
                        message: "结果 90s 未就绪".into(),
                    });
                }
                tokio::time::sleep(std::time::Duration::from_millis(700)).await;
                continue;
            }
            if !status.is_success() {
                // 翻页到末尾 / 结果尚未物化时，1.16 的 gateway 也抛 500。
                // 已经有列元数据就说明这条语句本身是成功的，按"没有更多行"收工，
                // 不要把一次成功的查询变成 502。
                if !columns.is_empty() {
                    break;
                }
                return Err(Error::Upstream {
                    target: "sql-gateway".into(),
                    message: format!(
                        "result -> {status}: {}",
                        text.chars().take(300).collect::<String>()
                    ),
                });
            }

            if columns.is_empty() {
                if let Some(arr) = v.pointer("/results/columns").and_then(|c| c.as_array()) {
                    columns = arr
                        .iter()
                        .map(|c| {
                            c.get("name")
                                .and_then(|n| n.as_str())
                                .unwrap_or("col")
                                .to_string()
                        })
                        .collect();
                }
            }
            if let Some(arr) = v.pointer("/results/data").and_then(|d| d.as_array()) {
                data.extend(arr.iter().cloned());
            }

            if data.len() >= max_rows {
                break;
            }
            match v.get("nextResultUri").and_then(|x| x.as_str()) {
                Some(next) if !next.is_empty() => {
                    uri = if next.starts_with("http") {
                        next.to_string()
                    } else {
                        // **不要在这里再拼 `?rowFormat=JSON`**：那是 1.17+ 的参数，
                        // 1.16 收到会 500。单语句的数据就在第 2 页，拼了就必挂
                        //（多语句因为数据在第 1 页，反而看不出问题 —— 实测踩到）。
                        format!("{}{}", self.base, next)
                    };
                }
                _ => break,
            }
        }

        let truncated = data.len() > max_rows;
        // INSERT 提交后 gateway 返回 {"kind":"INSERT","fields":["<32 位 hex jobId>"]}，
        // 这个 jobId 是后续 suspend / 打快照的凭据，别当普通数据行丢掉。
        let job_id = data.iter().find_map(|row| {
            let m = row.as_object()?;
            if m.get("kind").and_then(|k| k.as_str()) != Some("INSERT") {
                return None;
            }
            let v = m.get("fields")?.as_array()?.first()?.as_str()?;
            if v.len() == 32 && v.chars().all(|c| c.is_ascii_hexdigit()) {
                Some(v.to_string())
            } else {
                None
            }
        });
        let rows: Vec<Vec<serde_json::Value>> = data
            .into_iter()
            .take(max_rows)
            .map(|row| {
                let obj = match &row {
                    serde_json::Value::Object(m) => Some(m),
                    _ => None,
                };
                if let Some(m) = obj {
                    // collect 结果形态：{"kind":"INSERT","fields":["1","2"]}
                    if let Some(fields) = m.get("fields").and_then(|f| f.as_array()) {
                        return fields.clone();
                    }
                    if !columns.is_empty() {
                        return columns
                            .iter()
                            .map(|c| m.get(c).cloned().unwrap_or(serde_json::Value::Null))
                            .collect();
                    }
                    return m.values().cloned().collect();
                }
                match row {
                    serde_json::Value::Array(a) => a,
                    other => vec![other],
                }
            })
            .collect();

        Ok(SqlResult {
            row_count: rows.len(),
            columns,
            rows,
            truncated,
            took_ms: 0,
            job_id,
        })
    }
    pub async fn close_session(&self, session: &str) -> Result<()> {
        let url = format!("{}/v1/sessions/{session}", self.base);
        let _ = self.http.delete(&url).send().await;
        Ok(())
    }
}
// ---------------------------------------------------------------- Catalog 浏览
impl SqlGateway {
    async fn get_json(&self, path: &str) -> Result<serde_json::Value> {
        let url = format!("{}{}", self.base, path);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| Error::Upstream {
                target: "sql-gateway".into(),
                message: format!("{url}: {e}"),
            })?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(Error::Upstream {
                target: "sql-gateway".into(),
                message: format!(
                    "{path} -> {status}: {}",
                    text.chars().take(300).collect::<String>()
                ),
            });
        }
        serde_json::from_str(&text).map_err(|e| Error::Internal(format!("解码失败: {e}")))
    }

    fn pick_names(v: &serde_json::Value, key: &str) -> Vec<String> {
        v.get(key)
            .and_then(|x| x.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|c| c.get("name").and_then(|n| n.as_str()).map(String::from))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// GET /v1/catalogs
    pub async fn catalogs(&self) -> Result<Vec<String>> {
        let v = self.get_json("/v1/catalogs").await?;
        Ok(Self::pick_names(&v, "catalogs"))
    }

    /// GET /v1/sessions/{h}/catalogs/{c}/databases
    pub async fn databases(&self, session: &str, catalog: &str) -> Result<Vec<String>> {
        let path = format!("/v1/sessions/{session}/catalogs/{catalog}/databases");
        let v = self.get_json(&path).await?;
        Ok(Self::pick_names(&v, "databases"))
    }

    /// GET /v1/sessions/{h}/catalogs/{c}/databases/{db}/tables
    pub async fn tables(&self, session: &str, catalog: &str, db: &str) -> Result<Vec<String>> {
        let path = format!("/v1/sessions/{session}/catalogs/{catalog}/databases/{db}/tables");
        let v = self.get_json(&path).await?;
        Ok(Self::pick_names(&v, "tables"))
    }

    /// GET /v1/sessions/{h}/catalogs/{c}/databases/{db}/tables/{t}
    pub async fn table_schema(
        &self,
        session: &str,
        catalog: &str,
        db: &str,
        table: &str,
    ) -> Result<serde_json::Value> {
        let path =
            format!("/v1/sessions/{session}/catalogs/{catalog}/databases/{db}/tables/{table}");
        self.get_json(&path).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Flink 文档写 history 是"倒序"，1.15 实测是正序：判定必须与顺序无关。
    fn payload(order_desc: bool) -> Value {
        let items = vec![
            json!({"id": 1, "status": "COMPLETED", "trigger_timestamp": 1000, "end_to_end_duration": 120, "state_size": 999}),
            json!({"id": 2, "status": "FAILED", "trigger_timestamp": 2000,
                   "failure_message": "S3 upload failed: AccessDenied for bucket x"}),
            json!({"id": 3, "status": "FAILED", "trigger_timestamp": 3000,
                   "failure_message": "Checkpoint expired before completing"}),
        ];
        let history = if order_desc {
            let mut r = items;
            r.reverse();
            r
        } else {
            items
        };
        json!({
            "counts": {"completed": 1, "failed": 2, "restored": 0, "in_progress": 0},
            "latest": {"completed": {"id": 1, "trigger_timestamp": 1000,
                                      "end_to_end_duration": 120, "state_size": 999}},
            "history": history
        })
    }

    #[test]
    fn counts_and_freshness_are_parsed() {
        let r = parse_checkpoints(&payload(true));
        assert_eq!(r.completed, 1);
        assert_eq!(r.failed, 2);
        assert_eq!(r.last_completed_ts, Some(1000));
        assert_eq!(r.last_completed_duration_ms, Some(120));
        assert_eq!(r.last_completed_age_secs(4000), Some(3.0));
    }

    #[test]
    fn consecutive_failures_do_not_depend_on_history_order() {
        assert_eq!(parse_checkpoints(&payload(true)).consecutive_failures, 2);
        assert_eq!(parse_checkpoints(&payload(false)).consecutive_failures, 2);
    }

    #[test]
    fn latest_failure_message_is_kept() {
        let r = parse_checkpoints(&payload(true));
        // 最新一次失败（id=3）优先
        assert_eq!(
            r.last_failure_message.as_deref(),
            Some("Checkpoint expired before completing")
        );
        assert_eq!(r.last_failure_ts, Some(3000));
    }

    #[test]
    fn timeline_is_sorted_and_can_be_tailed() {
        let r = parse_checkpoints(&payload(true));
        assert_eq!(r.history.len(), 3);
        assert_eq!(r.history.first().map(|e| e.id), Some(1), "时间线按 id 升序");
        assert_eq!(r.history.last().map(|e| e.id), Some(3));
        let tail = r.tail(2);
        assert_eq!(tail.len(), 2);
        assert_eq!(tail[0].id, 2);
        assert!(tail[0].failure_message.is_some());
        assert_eq!(r.tail(10).len(), 3, "要的比有的多就全给");
    }

    #[test]
    fn in_progress_checkpoint_does_not_break_consecutive_count() {
        let v = json!({
            "counts": {"completed": 5, "failed": 1},
            "history": [
                {"id": 1, "status": "FAILED", "trigger_timestamp": 100},
                {"id": 2, "status": "IN_PROGRESS", "trigger_timestamp": 200}
            ]
        });
        let r = parse_checkpoints(&v);
        assert_eq!(r.consecutive_failures, 1, "正在跑的那次不算失败");
    }

    #[test]
    fn subtask_stats_parse_both_shapes() {
        // 1.15 实测的聚合形态
        let agg =
            json!([{"id":"busyTimeMsPerSecond","min":10.0,"max":900.0,"avg":300.0,"sum":900.0}]);
        let s = parse_subtask_stats(&agg).expect("聚合形态要能解析");
        assert_eq!(s.max, 900.0);
        assert_eq!(s.avg, 300.0);
        assert_eq!(skew_from_stats(&s), Some(3.0));

        // 逐 subtask 形态：就地聚合
        let per = json!([
            {"id":"0.busyTimeMsPerSecond","value":"100"},
            {"id":"1.busyTimeMsPerSecond","value":"300"},
            {"id":"2.busyTimeMsPerSecond","value":"800"}
        ]);
        let s = parse_subtask_stats(&per).expect("逐 subtask 形态也要能解析");
        assert_eq!(s.max, 800.0);
        assert_eq!(s.min, 100.0);
        assert_eq!(s.avg, 400.0);
        assert_eq!(skew_from_stats(&s), Some(2.0));

        // 全空闲：不是倾斜，是没数据
        let idle = json!([{"id":"busyTimeMsPerSecond","min":0.0,"max":0.0,"avg":0.0,"sum":0.0}]);
        assert_eq!(skew_from_stats(&parse_subtask_stats(&idle).unwrap()), None);
        assert!(parse_subtask_stats(&json!([])).is_none());
    }

    #[test]
    fn skew_ratio_flags_a_hot_subtask() {
        let vals: BTreeMap<i64, f64> = [(0, 100.0), (1, 100.0), (2, 900.0)].into_iter().collect();
        // max=900, median=100 → 9.0
        assert_eq!(skew_ratio(&vals), Some(9.0));
        assert_eq!(
            skew_ratio(&BTreeMap::from([(0, 5.0)])),
            None,
            "单个子任务无倾斜"
        );
        // 一半子任务完全空闲：直接判最严重（上限 100，不能再是 f64::MAX）
        let idle = BTreeMap::from([(0, 0.0), (1, 0.0), (2, 50.0)]);
        assert_eq!(skew_ratio(&idle), Some(100.0));
    }

    #[test]
    fn subtask_values_parse_index_prefix() {
        let v = json!([
            {"id": "0.busyTimeMsPerSecond", "value": "10"},
            {"id": "1.busyTimeMsPerSecond", "value": "20"},
            {"id": "not-a-number.x", "value": "1"}
        ]);
        let m = parse_subtask_values(&v);
        assert_eq!(m.get(&0), Some(&10.0));
        assert_eq!(m.get(&1), Some(&20.0));
        assert_eq!(m.len(), 2);
    }

    #[test]
    fn long_failure_message_is_truncated_on_char_boundary() {
        let long = "错".repeat(600);
        let v = json!({
            "counts": {"completed": 0, "failed": 1},
            "history": [{"id": 1, "status": "FAILED", "failure_message": long}]
        });
        let r = parse_checkpoints(&v);
        let msg = r.last_failure_message.expect("应保留失败信息");
        assert!(msg.chars().count() <= 501, "截断后不超过 501 字符");
        assert!(msg.ends_with('…'));
    }
}
