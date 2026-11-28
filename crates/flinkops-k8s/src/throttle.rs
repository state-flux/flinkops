//! apiserver 侧限流：**并发 + 速率**双闸。
//!
//! 为什么必须有：平台有watch、有批量扫描（漂移、成本、配额）、有前端 30s 轮询，
//! 一旦集群里作业上千、或者用户开了"批量 savepoint"，瞬时请求量会把 apiserver 的
//! 优先队列打满——K8s 对普通 client 的默认 QPS 是 5、burst 10，超了就是限流/503，
//! 而 503 在平台上的表现是"列表空了一下"、"某次操作没生效"，非常难排查。
//!
//! 实现刻意简单（信号量 + 最小间隔），不引 tokio 定时器依赖：
//! - `max_concurrent`：同时在途的请求数（防止把连接池/服务端线程打满）；
//! - `min_interval`：两次请求之间的最小间隔（≈ 1/qps）。
//!
//! 计数只用于观测（`stats()`），不进关键路径。
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, Semaphore};

#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThrottleStats {
    /// 累计放行的请求数
    pub total: u64,
    /// 其中被"最小间隔"拖慢过的次数
    pub delayed: u64,
    /// 当前在途
    pub inflight: u64,
    /// 观察到的最大在途
    pub peak_inflight: u64,
}

pub struct Throttle {
    sem: Arc<Semaphore>,
    min_interval: Duration,
    last: Mutex<Option<Instant>>,
    total: AtomicU64,
    delayed: AtomicU64,
    inflight: AtomicU64,
    peak: AtomicU64,
}

impl Throttle {
    /// `qps <= 0` 表示不限速（只限并发）。
    pub fn new(max_concurrent: usize, qps: f64) -> Self {
        let min_interval = if qps > 0.0 {
            Duration::from_secs_f64(1.0 / qps)
        } else {
            Duration::ZERO
        };
        Self {
            sem: Arc::new(Semaphore::new(max_concurrent.max(1))),
            min_interval,
            last: Mutex::new(None),
            total: AtomicU64::new(0),
            delayed: AtomicU64::new(0),
            inflight: AtomicU64::new(0),
            peak: AtomicU64::new(0),
        }
    }

    /// 默认：并发 8、QPS 40（远低于 apiserver 的承载能力，又够平台自己用）
    pub fn standard() -> Self {
        Self::new(8, 40.0)
    }

    /// 取一个许可；drop 时自动归还并发额度。
    pub async fn acquire(&self) -> Permit<'_> {
        let permit = self
            .sem
            .clone()
            .acquire_owned()
            .await
            .expect("throttle semaphore closed");
        if self.min_interval > Duration::ZERO {
            // 预约下一个发送时刻：持有锁的时间只够算一个时间点，不含 sleep
            let wait = {
                let mut last = self.last.lock().await;
                let now = Instant::now();
                let send_at = match *last {
                    Some(prev) if prev + self.min_interval > now => prev + self.min_interval,
                    _ => now,
                };
                *last = Some(send_at);
                send_at.saturating_duration_since(now)
            };
            if wait > Duration::ZERO {
                self.delayed.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(wait).await;
            }
        }
        let cur = self.inflight.fetch_add(1, Ordering::Relaxed) + 1;
        self.peak.fetch_max(cur, Ordering::Relaxed);
        self.total.fetch_add(1, Ordering::Relaxed);
        Permit {
            _sem: permit,
            inflight: &self.inflight,
        }
    }

    pub fn stats(&self) -> ThrottleStats {
        ThrottleStats {
            total: self.total.load(Ordering::Relaxed),
            delayed: self.delayed.load(Ordering::Relaxed),
            inflight: self.inflight.load(Ordering::Relaxed),
            peak_inflight: self.peak.load(Ordering::Relaxed),
        }
    }
}

/// 许可：持有期间占用一个并发额度，drop 时归还。
pub struct Permit<'a> {
    /// 只为"drop 时归还"，不在别处读；加下划线前缀同时说明意图
    _sem: tokio::sync::OwnedSemaphorePermit,
    inflight: &'a AtomicU64,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.inflight.fetch_sub(1, Ordering::Relaxed);
        // sem 在 drop 时归还
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;

    #[tokio::test]
    async fn unlimited_qps_only_caps_concurrency() {
        let t = Throttle::new(2, 0.0);
        let peak = Arc::new(AtomicU64::new(0));
        let mut set = Vec::new();
        for _ in 0..10 {
            let t = &t;
            let peak = peak.clone();
            set.push(async move {
                let permit = t.acquire().await;
                let cur = t.inflight.load(Ordering::Relaxed);
                peak.fetch_max(cur, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(5)).await;
                drop(permit);
            });
        }
        futures::future::join_all(set).await;
        let s = t.stats();
        assert_eq!(s.total, 10, "所有请求都要放行");
        assert!(
            s.peak_inflight <= 2,
            "并发不得超过 2，实际 {}",
            s.peak_inflight
        );
        assert_eq!(s.inflight, 0, "全部归还");
        assert_eq!(s.delayed, 0, "不限速时不该有 delay");
    }

    #[tokio::test]
    async fn qps_limit_delays_requests() {
        // 50 qps → 间隔 20ms；5 个请求至少要被拖慢 3 次（第 2 个起）
        let t = Throttle::new(8, 50.0);
        let start = Instant::now();
        for _ in 0..5 {
            let _p = t.acquire().await;
        }
        let s = t.stats();
        assert_eq!(s.total, 5);
        assert!(s.delayed >= 3, "应被限速拖慢，delayed={}", s.delayed);
        assert!(
            start.elapsed() >= Duration::from_millis(60),
            "总耗时 {} 太短，限速没生效",
            start.elapsed().as_millis()
        );
    }

    #[tokio::test]
    async fn permits_are_returned_even_on_early_drop() {
        let t = Throttle::new(1, 0.0);
        {
            let _p = t.acquire().await;
        }
        // 并发额度已归还，第二次不会卡死
        let _p = tokio::time::timeout(Duration::from_secs(1), t.acquire())
            .await
            .expect("许可没归还，acquire 卡住了");
        assert_eq!(t.stats().inflight, 1);
    }
}
