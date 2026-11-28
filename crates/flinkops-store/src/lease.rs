//! 单实例租约。
//!
//! **为什么必须有**：watcher、告警求值、保留期清理、MCP 令牌桶、写操作单飞表，
//! 这些状态全在进程内。起两个副本不会互相 "HA"，只会各自 watch 各自 upsert
//! 同一份索引、重复发告警、重复清理。K8s 侧没有 leader election 兜底
//! （那是 flink-kubernetes-operator 自己的 `kubernetes.operator.leader-election.*`，
//! 不是平台的），所以平台用一张租约表把自己约束成单例。
//!
//! 语义：
//! - 只有持有者能刷新 `heartbeat_at`；
//! - `heartbeat_at` 超过 TTL 视为持有者已死（进程崩了、节点没了），可被抢占；
//! - 抢占是 CAS（`WHERE heartbeat_at = <读到的值>`），两个实例同时抢只有一个成功；
//! - 时钟回拨（heartbeat 在未来）不算过期，避免"新实例一启动就把自己顶掉"。
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::*;

/// 租约只有一条：平台整体是单例，不按集群/命名空间分租约。
pub const LEASE_ID: &str = "flinkops";

#[derive(Debug, Clone)]
pub struct InstanceLease {
    pub id: String,
    pub instance_id: String,
    pub host: String,
    pub pid: i64,
    pub started_at: String,
    pub heartbeat_at: String,
}

impl InstanceLease {
    /// 心跳是否过期。解析不了就按过期处理（宁可抢占，也不让僵尸实例永久占位），
    /// 但"时间在将来"（时钟回拨/漂移）按新鲜处理。
    pub fn is_stale(&self, ttl: Duration, now: DateTime<Utc>) -> bool {
        let Ok(ts) = DateTime::parse_from_rfc3339(&self.heartbeat_at) else {
            return true;
        };
        let age_ms = now
            .signed_duration_since(ts.with_timezone(&Utc))
            .num_milliseconds();
        age_ms > ttl.as_millis() as i64
    }

    /// 给"拒绝启动"用的可读描述。
    pub fn holder(&self) -> String {
        format!(
            "{} (host={}, pid={}, 心跳={})",
            self.instance_id, self.host, self.pid, self.heartbeat_at
        )
    }
}

fn map_lease(row: &sqlx::any::AnyRow) -> Option<InstanceLease> {
    Some(InstanceLease {
        id: row.try_get("id").ok()?,
        instance_id: row.try_get("instance_id").ok()?,
        host: crate::text_col_opt(row, "host").unwrap_or_default(),
        pid: row.try_get::<i64, _>("pid").unwrap_or(0),
        started_at: crate::text_col_opt(row, "started_at").unwrap_or_default(),
        heartbeat_at: row.try_get("heartbeat_at").ok()?,
    })
}

impl Store {
    pub async fn instance_lease(&self) -> Result<Option<InstanceLease>> {
        let row = sqlx::query(&self.sql("SELECT * FROM flinkops_instance_leases WHERE id=?"))
            .bind(LEASE_ID)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| Error::Internal(format!("get instance lease: {e}")))?;
        Ok(row.as_ref().and_then(map_lease))
    }

    /// 抢租约。
    ///
    /// - `Ok(None)` → 抢到（或本来就是我持有，已顺手续期）
    /// - `Ok(Some(lease))` → 别人正在持有，调用方应拒绝启动
    ///
    /// 注意：抢占失败时**重新读一次**再返回，这样报错里带的是真实持有者，
    /// 而不是我们自己刚读到的过期快照。
    pub async fn acquire_instance_lease(
        &self,
        instance_id: &str,
        host: &str,
        pid: i64,
        ttl: Duration,
    ) -> Result<Option<InstanceLease>> {
        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        let Some(cur) = self.instance_lease().await? else {
            // 表里没有记录：插入。PK 冲突说明另一个实例刚好也插了 → 读回来报冲突。
            let inserted = sqlx::query(&self.sql(
                "INSERT INTO flinkops_instance_leases
                 (id, instance_id, host, pid, started_at, heartbeat_at)
                 VALUES (?,?,?,?,?,?)",
            ))
            .bind(LEASE_ID)
            .bind(instance_id)
            .bind(host)
            .bind(pid)
            .bind(&now_s)
            .bind(&now_s)
            .execute(&self.pool)
            .await;
            return match inserted {
                Ok(_) => Ok(None),
                Err(_) => Ok(self.instance_lease().await?),
            };
        };

        if cur.instance_id == instance_id {
            let _ = self.heartbeat_instance_lease(instance_id).await;
            return Ok(None);
        }
        if !cur.is_stale(ttl, now) {
            return Ok(Some(cur));
        }

        // 抢占：只有"我读到的那次心跳"仍是库里的值时才允许接管
        let taken = sqlx::query(&self.sql(
            "UPDATE flinkops_instance_leases
             SET instance_id=?, host=?, pid=?, started_at=?, heartbeat_at=?
             WHERE id=? AND heartbeat_at=?",
        ))
        .bind(instance_id)
        .bind(host)
        .bind(pid)
        .bind(&now_s)
        .bind(&now_s)
        .bind(LEASE_ID)
        .bind(&cur.heartbeat_at)
        .execute(&self.pool)
        .await
        .map_err(|e| Error::Internal(format!("takeover instance lease: {e}")))?;

        if taken.rows_affected() > 0 {
            Ok(None)
        } else {
            Ok(self.instance_lease().await?)
        }
    }

    /// 续期。返回 `false` 表示租约已经不属于我（被别人抢走）——调用方要大声报警。
    pub async fn heartbeat_instance_lease(&self, instance_id: &str) -> Result<bool> {
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let r = sqlx::query(&self.sql(
            "UPDATE flinkops_instance_leases SET heartbeat_at=? WHERE id=? AND instance_id=?",
        ))
        .bind(&now)
        .bind(LEASE_ID)
        .bind(instance_id)
        .execute(&self.pool)
        .await
        .map_err(|e| Error::Internal(format!("heartbeat instance lease: {e}")))?;
        Ok(r.rows_affected() > 0)
    }

    /// 优雅停机时主动释放，让滚动重启不用等 TTL 过期。
    pub async fn release_instance_lease(&self, instance_id: &str) -> Result<()> {
        sqlx::query(&self.sql("DELETE FROM flinkops_instance_leases WHERE id=? AND instance_id=?"))
            .bind(LEASE_ID)
            .bind(instance_id)
            .execute(&self.pool)
            .await
            .map_err(|e| Error::Internal(format!("release instance lease: {e}")))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lease_at(instance_id: &str, heartbeat: &str) -> InstanceLease {
        InstanceLease {
            id: LEASE_ID.into(),
            instance_id: instance_id.into(),
            host: "h".into(),
            pid: 1,
            started_at: heartbeat.into(),
            heartbeat_at: heartbeat.into(),
        }
    }

    #[test]
    fn fresh_heartbeat_is_not_stale() {
        let now = Utc::now();
        let l = lease_at("a", &now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        assert!(!l.is_stale(Duration::from_secs(30), now));
    }

    #[test]
    fn old_heartbeat_is_stale() {
        let now = Utc::now();
        let old = (now - chrono::Duration::seconds(120))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        assert!(lease_at("a", &old).is_stale(Duration::from_secs(30), now));
    }

    /// 时钟回拨：心跳时间在将来，不能被判成"过期"而被抢占。
    #[test]
    fn future_heartbeat_is_treated_as_fresh() {
        let now = Utc::now();
        let future = (now + chrono::Duration::seconds(300))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        assert!(!lease_at("a", &future).is_stale(Duration::from_secs(30), now));
    }

    #[test]
    fn unparsable_heartbeat_is_stale() {
        assert!(lease_at("a", "not-a-time").is_stale(Duration::from_secs(30), Utc::now()));
    }
}
