//! 作业变更版本（revision）。
//!
//! **为什么需要独立一张表**：回滚曾经靠"从 `flinkops_audit` 的 detail 文本里
//! `split_whitespace` 找 `image=`"——把运维的救命路径建在自由文本格式上，
//! 改一句文案就断链，按 500 条截断后更是什么都找不到。
//!
//! 这里存的是**结构化事实**：每次成功变更的 spec 指纹、差异、镜像、并行度，
//! 按 `(cluster, ns, name, rev)` 递增。回滚查这张表，审计只负责"谁在什么时候干了什么"。
use super::*;

/// 一次变更的输入。
#[derive(Debug, Clone)]
pub struct JobRevisionDraft {
    pub cluster: String,
    pub ns: String,
    pub name: String,
    /// upgrade | rollback | restore | scale | image | delete
    pub action: String,
    pub image: Option<String>,
    pub upgrade_mode: Option<String>,
    pub parallelism: Option<i64>,
    pub tm_replicas: Option<i64>,
    /// 变更后 spec 的规范化指纹（sha256），用来判断"是不是真的变了"
    pub spec_hash: String,
    /// `flinkops_core::diff` 的输出（JSON 文本），给审批与复盘看
    pub diff_json: Option<String>,
    pub actor: String,
    /// ok | error
    pub result: String,
}

#[derive(Debug, Clone)]
pub struct JobRevision {
    pub id: String,
    pub cluster: String,
    pub ns: String,
    pub name: String,
    pub rev: i64,
    pub action: String,
    pub image: Option<String>,
    pub upgrade_mode: Option<String>,
    pub parallelism: Option<i64>,
    pub tm_replicas: Option<i64>,
    pub spec_hash: String,
    pub diff_json: Option<String>,
    pub actor: String,
    pub result: String,
    pub created_at: String,
}

fn map_revision(row: &sqlx::any::AnyRow) -> Option<JobRevision> {
    Some(JobRevision {
        id: row.try_get("id").ok()?,
        cluster: row.try_get("cluster").ok()?,
        ns: row.try_get("ns").ok()?,
        name: row.try_get("name").ok()?,
        rev: row.try_get("rev").ok()?,
        action: row.try_get("action").ok()?,
        image: crate::text_col_opt(row, "image"),
        upgrade_mode: crate::text_col_opt(row, "upgrade_mode"),
        parallelism: row.try_get("parallelism").ok(),
        tm_replicas: row.try_get("tm_replicas").ok(),
        spec_hash: crate::text_col(row, "spec_hash"),
        diff_json: crate::text_col_opt(row, "diff_json"),
        actor: crate::text_col_opt(row, "actor").unwrap_or_default(),
        result: crate::text_col_opt(row, "result").unwrap_or_default(),
        created_at: row.try_get("created_at").ok()?,
    })
}

impl Store {
    /// 写一条 revision，返回它的 `rev`。
    ///
    /// rev 用"读当前最大值 +1"，因为三种库对窗口函数/序列的支持不一致，
    /// 而写 revision 是低频人工动作（不在热路径），一次 SELECT + INSERT 足够。
    /// 冲突时（并发两次写）由主键把后写者挡掉，调用方重试即可。
    pub async fn record_job_revision(&self, d: &JobRevisionDraft) -> Result<i64> {
        let next: i64 = sqlx::query_scalar(&self.sql(
            "SELECT COALESCE(MAX(rev), 0) + 1 FROM flinkops_job_revisions
             WHERE cluster=? AND ns=? AND name=?",
        ))
        .bind(&d.cluster)
        .bind(&d.ns)
        .bind(&d.name)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| Error::Internal(format!("next job rev: {e}")))?;

        let now = flinkops_types::now_rfc3339();
        sqlx::query(&self.sql(
            "INSERT INTO flinkops_job_revisions
             (id, cluster, ns, name, rev, action, image, upgrade_mode, parallelism, tm_replicas,
              spec_hash, diff_json, actor, result, created_at)
             VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        ))
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(&d.cluster)
        .bind(&d.ns)
        .bind(&d.name)
        .bind(next)
        .bind(&d.action)
        .bind(&d.image)
        .bind(&d.upgrade_mode)
        .bind(d.parallelism)
        .bind(d.tm_replicas)
        .bind(&d.spec_hash)
        .bind(&d.diff_json)
        .bind(&d.actor)
        .bind(&d.result)
        .bind(&now)
        .execute(&self.pool)
        .await
        .map_err(|e| Error::Internal(format!("record job revision: {e}")))?;
        Ok(next)
    }

    pub async fn list_job_revisions(
        &self,
        cluster: &str,
        ns: &str,
        name: &str,
        limit: i64,
    ) -> Result<Vec<JobRevision>> {
        let rows = sqlx::query(&self.sql(
            "SELECT * FROM flinkops_job_revisions
             WHERE cluster=? AND ns=? AND name=?
             ORDER BY rev DESC LIMIT ?",
        ))
        .bind(cluster)
        .bind(ns)
        .bind(name)
        .bind(limit.clamp(1, 200))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| Error::Internal(format!("list job revisions: {e}")))?;
        Ok(rows.iter().filter_map(map_revision).collect())
    }

    /// 上一次**成功**变更用过的镜像（且与当前不同）。
    ///
    /// 这是回滚的唯一数据源：不再解析审计文本。
    pub async fn previous_image(
        &self,
        cluster: &str,
        ns: &str,
        name: &str,
        current_image: &str,
    ) -> Result<Option<String>> {
        let rows = sqlx::query(&self.sql(
            "SELECT * FROM flinkops_job_revisions
             WHERE cluster=? AND ns=? AND name=? AND result='ok'
             ORDER BY rev DESC LIMIT 50",
        ))
        .bind(cluster)
        .bind(ns)
        .bind(name)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| Error::Internal(format!("previous image: {e}")))?;
        Ok(rows
            .iter()
            .filter_map(map_revision)
            .filter_map(|r| r.image)
            .find(|img| !img.is_empty() && img != current_image))
    }

    /// 该作业一共有多少条 revision（详情页徽标用）。
    pub async fn job_revision_count(&self, cluster: &str, ns: &str, name: &str) -> Result<i64> {
        let n: i64 = sqlx::query_scalar(&self.sql(
            "SELECT COUNT(*) FROM flinkops_job_revisions WHERE cluster=? AND ns=? AND name=?",
        ))
        .bind(cluster)
        .bind(ns)
        .bind(name)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| Error::Internal(format!("count job revisions: {e}")))?;
        Ok(n)
    }
}
