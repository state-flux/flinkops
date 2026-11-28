//! 单实例租约 + 作业变更版本表的集成测试（真 SQLite 文件，进程内）。
//!
//! 这两块是"生产可托付"的基础设施，失败模式都很隐蔽：
//! - 租约抢错了 → 两个实例同时 watch、同时发告警；
//! - revision 写错了 → 回滚拿不到上一个镜像（运维最后一条退路）。
use std::time::Duration;

use flinkops_store::{JobRevisionDraft, Store};

async fn store() -> Store {
    let path = std::env::temp_dir().join(format!("flinkops-lease-{}.db", uuid::Uuid::new_v4()));
    let dsn = format!(
        "sqlite:///{}?mode=rwc",
        path.display().to_string().replace('\\', "/")
    );
    let s = Store::connect(&dsn).await.expect("connect");
    s.migrate().await.expect("migrate");
    s
}

#[tokio::test]
async fn first_instance_takes_the_lease_and_second_is_rejected() {
    let s = store().await;
    let ttl = Duration::from_secs(30);

    assert!(
        s.acquire_instance_lease("a", "host-a", 1, ttl)
            .await
            .unwrap()
            .is_none(),
        "空表时第一个实例应拿到租约"
    );
    let holder = s
        .acquire_instance_lease("b", "host-b", 2, ttl)
        .await
        .unwrap()
        .expect("第二个实例必须被拒");
    assert_eq!(holder.instance_id, "a");
    assert!(holder.holder().contains("host-a"), "报错里要能看出是谁占着");

    // 自己再抢一次 = 续期，不是冲突
    assert!(s
        .acquire_instance_lease("a", "host-a", 1, ttl)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn stale_lease_can_be_taken_over_and_old_holder_cannot_renew() {
    let s = store().await;
    // TTL 设成 0，让"刚写下的心跳"立刻算过期，模拟持有着进程崩溃
    s.acquire_instance_lease("dead", "host-dead", 9, Duration::from_millis(1))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;

    assert!(
        s.acquire_instance_lease("alive", "host-alive", 10, Duration::from_millis(1))
            .await
            .unwrap()
            .is_none(),
        "过期租约必须能被接管（否则崩一个实例就永久堵死）"
    );
    assert!(
        !s.heartbeat_instance_lease("dead").await.unwrap(),
        "被抢走的实例续期必须失败，让调用方大声报警"
    );
    assert!(s.heartbeat_instance_lease("alive").await.unwrap());
}

#[tokio::test]
async fn release_lets_a_rolling_restart_start_immediately() {
    let s = store().await;
    let ttl = Duration::from_secs(300); // 长 TTL：靠 release 而不是超时
    assert!(s
        .acquire_instance_lease("old", "h", 1, ttl)
        .await
        .unwrap()
        .is_none());
    assert!(s
        .acquire_instance_lease("new", "h", 2, ttl)
        .await
        .unwrap()
        .is_some());
    s.release_instance_lease("old").await.unwrap();
    assert!(
        s.acquire_instance_lease("new", "h", 2, ttl)
            .await
            .unwrap()
            .is_none(),
        "释放后新实例应立即拿到租约，不用等 TTL 过期"
    );
}

fn draft(action: &str, image: &str, rev_hint: &str) -> JobRevisionDraft {
    JobRevisionDraft {
        cluster: "prod".into(),
        ns: "flink".into(),
        name: "orders".into(),
        action: action.into(),
        image: Some(image.into()),
        upgrade_mode: Some("savepoint".into()),
        parallelism: Some(4),
        tm_replicas: Some(2),
        spec_hash: rev_hint.into(),
        diff_json: Some(r#"[{"path":"image","before":"a","after":"b"}]"#.into()),
        actor: "alice".into(),
        result: "ok".into(),
    }
}

#[tokio::test]
async fn revisions_increment_and_previous_image_skips_current() {
    let s = store().await;
    assert_eq!(
        s.record_job_revision(&draft("upgrade", "img:v1", "h1"))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        s.record_job_revision(&draft("upgrade", "img:v2", "h2"))
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        s.job_revision_count("prod", "flink", "orders")
            .await
            .unwrap(),
        2
    );

    // 当前是 v2 → 回滚目标应是 v1（不是"最近一条"，那是自己）
    let prev = s
        .previous_image("prod", "flink", "orders", "img:v2")
        .await
        .unwrap();
    assert_eq!(prev.as_deref(), Some("img:v1"));

    // 当前是 v1（比如已经回滚过）→ 目标应是 v2
    let prev = s
        .previous_image("prod", "flink", "orders", "img:v1")
        .await
        .unwrap();
    assert_eq!(prev.as_deref(), Some("img:v2"));

    let list = s
        .list_job_revisions("prod", "flink", "orders", 10)
        .await
        .unwrap();
    assert_eq!(list.len(), 2);
    assert_eq!(list[0].rev, 2, "最新的排最前");
    assert_eq!(list[0].actor, "alice");
    assert!(list[0].diff_json.is_some());
}

#[tokio::test]
async fn failed_revisions_are_not_rollback_targets() {
    let s = store().await;
    s.record_job_revision(&draft("upgrade", "img:bad", "h1"))
        .await
        .unwrap();
    let mut failed = draft("rollback", "img:bad2", "h2");
    failed.result = "error".into();
    s.record_job_revision(&failed).await.unwrap();

    // 当前是 img:bad2（一次失败的尝试）→ 只能回到成功的 img:bad
    let prev = s
        .previous_image("prod", "flink", "orders", "img:bad2")
        .await
        .unwrap();
    assert_eq!(prev.as_deref(), Some("img:bad"), "失败变更不能当回滚目标");
}

#[tokio::test]
async fn revisions_of_different_jobs_do_not_mix() {
    let s = store().await;
    s.record_job_revision(&draft("upgrade", "img:a", "h1"))
        .await
        .unwrap();
    let mut other = draft("upgrade", "img:b", "h2");
    other.name = "payments".into();
    s.record_job_revision(&other).await.unwrap();

    assert_eq!(
        s.job_revision_count("prod", "flink", "orders")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        s.previous_image("prod", "flink", "orders", "img:a")
            .await
            .unwrap(),
        None,
        "另一个作业的镜像不能成为回滚目标"
    );
}
