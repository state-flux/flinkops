//! 告警规则与事件。

#![allow(unused_imports)]
use super::*;

impl Store {
    /// 首次启动时落四条默认规则。
    ///
    /// 为什么必须 seed：规则表为空时 `evaluate()` 第一行就 `return 0`，
    /// 于是"告警中心"永远是空的、后台每 60s 空转——用户会以为"平台不报警"，
    /// 而真实原因是没人给他建规则（真机第一次打开就是这个状态）。
    /// 只在**表为空**时插入，用户删光规则后重启不会再冒出来。
    pub async fn seed_default_alert_rules(&self) -> Result<usize> {
        let existing: i64 =
            sqlx::query_scalar(&self.sql("SELECT COUNT(*) FROM flinkops_alert_rules"))
                .fetch_one(&self.pool)
                .await
                .map_err(|e| Error::Internal(format!("count alert rules: {e}")))?;
        if existing > 0 {
            return Ok(0);
        }
        let now = flinkops_types::now_rfc3339();
        // `enabled` 逐条给：真机第一次 seed 出来 30 条事件（26 条是 restartNonce 超阈值），
        // 那不是"告警"，是噪音——默认只开两条真会出事的，其余留作可选模板。
        let defaults: [(&str, &str, &str, i64, &str, bool); 4] = [
            (
                "default-job-not-running",
                "作业不是 RUNNING（FAILED / SUSPENDED / 反复重启）",
                "job_not_running",
                0,
                "critical",
                true,
            ),
            (
                "default-slots-over",
                "并行度超过槽位总量",
                "slots_over",
                0,
                "warn",
                true,
            ),
            (
                "default-restarts-high",
                "被人工重启次数偏多（restartNonce 是累计值，不是崩溃重启）",
                "restarts_high",
                10,
                "info",
                false,
            ),
            (
                "default-nodeport-exposed",
                "REST 用 NodePort 暴露（平台在集群内时可改 ClusterIP）",
                "nodeport_exposed",
                0,
                "info",
                false,
            ),
        ];
        let mut n = 0;
        for (id, name, kind, threshold, severity, enabled) in defaults {
            let r = sqlx::query(&self.sql(
                "INSERT INTO flinkops_alert_rules (id, name, kind, threshold, severity, enabled, created_at)
                 VALUES (?,?,?,?,?,?,?)",
            ))
            .bind(id)
            .bind(name)
            .bind(kind)
            .bind(threshold)
            .bind(severity)
            .bind(if enabled { 1 } else { 0 })
            .bind(&now)
            .execute(&self.pool)
            .await;
            match r {
                Ok(_) => n += 1,
                // 并发启动/重复 seed：主键冲突忽略即可
                Err(_) => continue,
            }
        }
        Ok(n)
    }
    pub async fn list_rules(&self) -> Result<Vec<serde_json::Value>> {
        let rows = sqlx::query(&self.sql("SELECT * FROM flinkops_alert_rules ORDER BY created_at"))
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Error::Internal(format!("list rules: {e}")))?;
        Ok(rows
            .into_iter()
            .map(|r| {
                serde_json::json!({
                    "id": r.try_get::<String, _>("id").unwrap_or_default(),
                    "name": r.try_get::<String, _>("name").unwrap_or_default(),
                    "kind": r.try_get::<String, _>("kind").unwrap_or_default(),
                    "threshold": r.try_get::<Option<i64>, _>("threshold").ok().flatten(),
                    "severity": r.try_get::<String, _>("severity").unwrap_or_default(),
                    "enabled": r.try_get::<i64, _>("enabled").unwrap_or(1) == 1,
                    "createdAt": r.try_get::<String, _>("created_at").unwrap_or_default(),
                })
            })
            .collect())
    }

    pub async fn save_rule(&self, rule: &serde_json::Value) -> Result<()> {
        let id = rule
            .get("id")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        let name = rule
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        let kind = rule
            .get("kind")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        let threshold = rule.get("threshold").and_then(|v| v.as_i64());
        let severity = rule
            .get("severity")
            .and_then(|v| v.as_str())
            .unwrap_or("warn");
        let enabled = rule
            .get("enabled")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let now = flinkops_types::now_rfc3339();

        let updated = sqlx::query(&self.sql("UPDATE flinkops_alert_rules SET name=?, kind=?, threshold=?, severity=?, enabled=? WHERE id=?"),
        )
        .bind(name).bind(kind).bind(threshold).bind(severity).bind(if enabled { 1i64 } else { 0 })
        .bind(&id)
        .execute(&self.pool).await
        .map_err(|e| Error::Internal(format!("update rule: {e}")))?;

        if updated.rows_affected() == 0 {
            sqlx::query(&self.sql("INSERT INTO flinkops_alert_rules (id, name, kind, threshold, severity, enabled, created_at) VALUES (?,?,?,?,?,?,?)"))
                .bind(&id).bind(name).bind(kind).bind(threshold).bind(severity)
                .bind(if enabled { 1i64 } else { 0 }).bind(&now)
                .execute(&self.pool).await
                .map_err(|e| Error::Internal(format!("insert rule: {e}")))?;
        }
        Ok(())
    }

    pub async fn delete_rule(&self, id: &str) -> Result<()> {
        sqlx::query(&self.sql("DELETE FROM flinkops_alert_rules WHERE id = ?"))
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(|e| Error::Internal(format!("delete rule: {e}")))?;
        Ok(())
    }

    pub async fn list_events(&self, state: Option<&str>) -> Result<Vec<serde_json::Value>> {
        let rows = match state {
            Some(s) => sqlx::query(&self.sql(
                "SELECT * FROM flinkops_alert_events WHERE state = ? ORDER BY ts DESC LIMIT 200",
            ))
            .bind(s)
            .fetch_all(&self.pool)
            .await,
            None => {
                sqlx::query(
                    &self.sql("SELECT * FROM flinkops_alert_events ORDER BY ts DESC LIMIT 200"),
                )
                .fetch_all(&self.pool)
                .await
            }
        }
        .map_err(|e| Error::Internal(format!("list events: {e}")))?;
        Ok(rows
            .into_iter()
            .map(|r| {
                serde_json::json!({
                    "id": r.try_get::<String, _>("id").unwrap_or_default(),
                    "ruleId": r.try_get::<String, _>("rule_id").unwrap_or_default(),
                    "ruleName": r.try_get::<String, _>("rule_name").unwrap_or_default(),
                    "kind": r.try_get::<String, _>("kind").unwrap_or_default(),
                    "cluster": r.try_get::<String, _>("cluster").unwrap_or_default(),
                    "namespace": r.try_get::<String, _>("ns").unwrap_or_default(),
                    "job": r.try_get::<String, _>("job").unwrap_or_default(),
                    "severity": r.try_get::<String, _>("severity").unwrap_or_default(),
                    "message": r.try_get::<String, _>("message").unwrap_or_default(),
                    "state": r.try_get::<String, _>("state").unwrap_or_default(),
                    "ts": r.try_get::<String, _>("ts").unwrap_or_default(),
                })
            })
            .collect())
    }

    /// 去重写入：同一 rule+job 已 OPEN 就刷新时间，否则插入新事件。
    ///
    /// 返回 `true` 表示**新开了一条 OPEN**（调用方据此决定要不要往外推通知）——
    /// 以前没有返回值，通知只能在"每次都推"和"不推"之间二选一。
    pub async fn upsert_event(&self, e: &serde_json::Value) -> Result<bool> {
        let rule_id = e.get("ruleId").and_then(|v| v.as_str()).unwrap_or_default();
        let job = e.get("job").and_then(|v| v.as_str()).unwrap_or_default();
        let now = flinkops_types::now_rfc3339();

        let existing = sqlx::query(&self.sql(
            "SELECT id FROM flinkops_alert_events WHERE rule_id = ? AND job = ? AND state = 'OPEN'",
        ))
        .bind(rule_id)
        .bind(job)
        .fetch_optional(&self.pool)
        .await
        .map_err(|err| Error::Internal(format!("lookup event: {err}")))?;

        if let Some(row) = existing {
            let id: String = row.try_get("id").unwrap_or_default();
            sqlx::query(&self.sql("UPDATE flinkops_alert_events SET ts=?, message=? WHERE id=?"))
                .bind(&now)
                .bind(
                    e.get("message")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default(),
                )
                .bind(&id)
                .execute(&self.pool)
                .await
                .map_err(|err| Error::Internal(format!("refresh event: {err}")))?;
            return Ok(false);
        }

        let id = uuid::Uuid::new_v4().to_string();
        sqlx::query(&self.sql("INSERT INTO flinkops_alert_events (id, rule_id, rule_name, kind, cluster, ns, job, severity, message, state, ts) VALUES (?,?,?,?,?,?,?,?,?,?,?)"))
            .bind(&id)
            .bind(rule_id)
            .bind(e.get("ruleName").and_then(|v| v.as_str()).unwrap_or_default())
            .bind(e.get("kind").and_then(|v| v.as_str()).unwrap_or_default())
            .bind(e.get("cluster").and_then(|v| v.as_str()).unwrap_or_default())
            .bind(e.get("namespace").and_then(|v| v.as_str()).unwrap_or_default())
            .bind(job)
            .bind(e.get("severity").and_then(|v| v.as_str()).unwrap_or("warn"))
            .bind(e.get("message").and_then(|v| v.as_str()).unwrap_or_default())
            .bind("OPEN")
            .bind(&now)
            .execute(&self.pool).await
            .map_err(|err| Error::Internal(format!("insert event: {err}")))?;
        Ok(true)
    }

    /// 外部告警写入（Alertmanager webhook）。
    ///
    /// id 由 `fingerprint` 推导 → 同一条告警重复投递是 **upsert**，不会刷出一屏重复事件。
    /// 返回 `true` 表示"这是一条新开的 OPEN"（用于往外推通知）；`resolved` 会把对应 OPEN 关掉。
    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_external_alert(
        &self,
        fingerprint: &str,
        name: &str,
        cluster: &str,
        ns: &str,
        job: &str,
        severity: &str,
        message: &str,
        firing: bool,
    ) -> Result<bool> {
        let id = format!("am:{fingerprint}");
        let now = flinkops_types::now_rfc3339();
        if !firing {
            let r = sqlx::query(&self.sql(
                "UPDATE flinkops_alert_events SET state='CLOSED', ts=? WHERE id=? AND state='OPEN'",
            ))
            .bind(&now)
            .bind(&id)
            .execute(&self.pool)
            .await
            .map_err(|e| Error::Internal(format!("resolve external alert: {e}")))?;
            return Ok(r.rows_affected() > 0);
        }
        // 先读原状态再决定"算不算新开"：读必须在 UPDATE 之前，
        // 否则更新完就永远是 OPEN，判断退化成常量。
        let prev: Option<String> =
            sqlx::query(&self.sql("SELECT state FROM flinkops_alert_events WHERE id=?"))
                .bind(&id)
                .fetch_optional(&self.pool)
                .await
                .ok()
                .flatten()
                .and_then(|r| r.try_get::<String, _>("state").ok());

        if let Some(prev_state) = prev {
            // **不能**带 `state='OPEN'` 条件：一条告警 resolved 之后再 firing 时，
            // UPDATE 命中 0 行会掉进 INSERT → 主键冲突，抖动告警就此永久丢失。
            sqlx::query(&self.sql(
                "UPDATE flinkops_alert_events SET ts=?, message=?, severity=?, state='OPEN' WHERE id=?",
            ))
            .bind(&now)
            .bind(message)
            .bind(severity)
            .bind(&id)
            .execute(&self.pool)
            .await
            .map_err(|e| Error::Internal(format!("refresh external alert: {e}")))?;
            // 原来就是 OPEN → 不是新开（不重复推通知）；原来是 CLOSED → 重新打开，要推
            return Ok(prev_state != "OPEN");
        }
        sqlx::query(&self.sql(
            "INSERT INTO flinkops_alert_events
             (id, rule_id, rule_name, kind, cluster, ns, job, severity, message, state, ts)
             VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        ))
        .bind(&id)
        .bind(fingerprint)
        .bind(name)
        .bind("alertmanager")
        .bind(cluster)
        .bind(ns)
        .bind(job)
        .bind(severity)
        .bind(message)
        .bind("OPEN")
        .bind(&now)
        .execute(&self.pool)
        .await
        .map_err(|e| Error::Internal(format!("insert external alert: {e}")))?;
        Ok(true)
    }

    /// 关闭某规则本轮**没有命中**的 OPEN 事件（告警自愈）。
    ///
    /// 之前只有 nodeport_exposed 会关事件，作业恢复后 `job_not_running` 之类的
    /// OPEN 记录会永远挂着，首页活跃告警越积越多。
    pub async fn close_stale_events(
        &self,
        rule_id: &str,
        hits: &[(String, String)],
    ) -> Result<usize> {
        let now = flinkops_types::now_rfc3339();
        let rows = sqlx::query(&self.sql("SELECT id, cluster, job FROM flinkops_alert_events WHERE rule_id = ? AND state = 'OPEN'"),
        )
        .bind(rule_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| Error::Internal(format!("list open events: {e}")))?;
        let keep: std::collections::HashSet<(String, String)> = hits.iter().cloned().collect();
        let mut n = 0usize;
        for row in rows {
            let id: String = row.try_get("id").unwrap_or_default();
            let cluster: String = row.try_get("cluster").unwrap_or_default();
            let job: String = row.try_get("job").unwrap_or_default();
            if keep.contains(&(cluster.clone(), job.clone())) {
                continue;
            }
            sqlx::query(
                &self.sql("UPDATE flinkops_alert_events SET state='CLOSED', ts=? WHERE id=?"),
            )
            .bind(&now)
            .bind(&id)
            .execute(&self.pool)
            .await
            .map_err(|e| Error::Internal(format!("close event: {e}")))?;
            n += 1;
        }
        Ok(n)
    }

    /// 关闭某个规则在某集群下的全部 OPEN 事件（规则不再适用时用，例如平台改成
    /// in-cluster 后不再建议改 ClusterIP）。
    pub async fn close_events(&self, rule_id: &str, cluster: Option<&str>) -> Result<usize> {
        let now = flinkops_types::now_rfc3339();
        let r = match cluster {
            Some(c) => {
                sqlx::query(&self.sql("UPDATE flinkops_alert_events SET state='CLOSED', ts=? WHERE rule_id=? AND cluster=? AND state='OPEN'"),
                )
                .bind(&now)
                .bind(rule_id)
                .bind(c)
                .execute(&self.pool)
                .await
            }
            None => {
                sqlx::query(&self.sql("UPDATE flinkops_alert_events SET state='CLOSED', ts=? WHERE rule_id=? AND state='OPEN'"),
                )
                .bind(&now)
                .bind(rule_id)
                .execute(&self.pool)
                .await
            }
        }
        .map_err(|e| Error::Internal(format!("close events: {e}")))?;
        Ok(r.rows_affected() as usize)
    }

    pub async fn ack_event(&self, id: &str) -> Result<()> {
        sqlx::query(&self.sql("UPDATE flinkops_alert_events SET state = 'ACK' WHERE id = ?"))
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(|e| Error::Internal(format!("ack event: {e}")))?;
        Ok(())
    }

    // ---------------------------------------------------------- sessions
}
