//! 外部告警（Alertmanager）的生命周期回归测试。
//!
//! 这里钉死一个曾经的 bug：`UPDATE … WHERE id=? AND state='OPEN'` 让
//! "resolved 之后再次 firing" 的告警走 INSERT → 主键冲突 → 事件永远打不开，
//! 抖动型告警就此彻底丢失（而且只在日志里留一条 insert 失败）。
use flinkops_store::Store;

async fn store() -> Store {
    let path = std::env::temp_dir().join(format!("flinkops-alert-{}.db", uuid::Uuid::new_v4()));
    let dsn = format!(
        "sqlite:///{}?mode=rwc",
        path.display().to_string().replace('\\', "/")
    );
    let s = Store::connect(&dsn).await.expect("connect");
    s.migrate().await.expect("migrate");
    s
}

async fn open_events(s: &Store) -> Vec<serde_json::Value> {
    s.list_events(Some("OPEN")).await.expect("list events")
}

#[tokio::test]
async fn firing_refresh_resolve_then_firing_again() {
    let s = store().await;
    let fp = "fp-1";

    // 1) 第一次 firing → 新开
    assert!(
        s.upsert_external_alert(
            fp,
            "FlinkCheckpointFailing",
            "prod",
            "flink",
            "orders",
            "critical",
            "连续失败 5 次",
            true
        )
        .await
        .unwrap(),
        "首次上报应算新开"
    );
    assert_eq!(open_events(&s).await.len(), 1);

    // 2) 重复上报（Alertmanager 会每 15s 推一次）→ 不是新开，也不该多出一行
    assert!(
        !s.upsert_external_alert(
            fp,
            "FlinkCheckpointFailing",
            "prod",
            "flink",
            "orders",
            "critical",
            "连续失败 6 次",
            true
        )
        .await
        .unwrap(),
        "重复上报不应重复推通知"
    );
    assert_eq!(open_events(&s).await.len(), 1);

    // 3) resolved → 关闭
    assert!(
        s.upsert_external_alert(
            fp,
            "FlinkCheckpointFailing",
            "prod",
            "flink",
            "orders",
            "critical",
            "恢复",
            false
        )
        .await
        .unwrap(),
        "关闭一条 OPEN 应返回 true"
    );
    assert!(open_events(&s).await.is_empty());

    // 4) 再次 firing → **必须能重新打开**（历史上的主键冲突就发生在这里）
    assert!(
        s.upsert_external_alert(
            fp,
            "FlinkCheckpointFailing",
            "prod",
            "flink",
            "orders",
            "critical",
            "又失败了",
            true
        )
        .await
        .unwrap(),
        "重新触发应算新开（要再推一次通知）"
    );
    let rows = open_events(&s).await;
    assert_eq!(rows.len(), 1, "重新打开不应产生第二行：{rows:?}");
    assert_eq!(rows[0]["message"], "又失败了", "内容要刷新到最新");
}

#[tokio::test]
async fn resolving_an_unknown_alert_does_not_create_a_row() {
    let s = store().await;
    assert!(
        !s.upsert_external_alert("never-seen", "X", "prod", "flink", "j", "warn", "x", false)
            .await
            .unwrap(),
        "没见过 firing 的 resolved 不该算关闭成功"
    );
    assert!(open_events(&s).await.is_empty());
}

#[tokio::test]
async fn different_fingerprints_do_not_collide() {
    let s = store().await;
    for (i, fp) in ["a", "b", "c"].iter().enumerate() {
        assert!(s
            .upsert_external_alert(
                fp,
                "X",
                "prod",
                "flink",
                "j",
                "warn",
                &format!("m{i}"),
                true
            )
            .await
            .unwrap());
    }
    assert_eq!(open_events(&s).await.len(), 3);
}
