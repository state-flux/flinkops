//! 漂移治理：**spec 与 operator 实际应用过的 spec 不一致** = 有人绕过平台改了 CRD。
//!
//! operator 会把"它认为的期望状态"写进 `status.reconciliationStatus.lastReconciledSpec`
//! （有时还有 `lastStableSpec`），是一整段 JSON 字符串。平台一直在 git 里改 CRD 的场景很少，
//! 真正多的是 `kubectl edit`、脚本、另一个 GitOps 工具在同一条 CR 上打架。
//!
//! 这里做两件事：
//! 1. **结构摘要**（`digest`）：把 spec 里"业务字段"规范化后取哈希，用于快速比对；
//! 2. **字段级差异**：复用 `crate::diff`，告诉人具体哪个字段变了。
//!
//! 刻意忽略的字段（否则每次重启都报漂移）：
//! `restartNonce`、`savepointTriggerNonce`、`checkpointTriggerNonce`、
//! `savepointRedeployNonce`、`autoscalerResetNonce`、`job.state`（平台自己会改）。
use flinkops_types::{DriftReport, SpecDiff};
use serde_json::Value;

/// 这些键一改就是"平台/operator 自己的动作"，不算漂移。
pub const VOLATILE_KEYS: &[&str] = &[
    "restartNonce",
    "savepointTriggerNonce",
    "checkpointTriggerNonce",
    "savepointRedeployNonce",
    "autoscalerResetNonce",
];

/// 把 spec 复制一份，去掉易变字段（递归处理 job 段）。
pub fn normalize(spec: &Value) -> Value {
    let mut out = spec.clone();
    if let Some(obj) = out.as_object_mut() {
        for k in VOLATILE_KEYS {
            obj.remove(*k);
        }
        if let Some(job) = obj.get_mut("job").and_then(|j| j.as_object_mut()) {
            for k in VOLATILE_KEYS {
                job.remove(*k);
            }
        }
    }
    out
}

/// 结构摘要：规范化 JSON 的 sha256（十六进制）。
///
/// 自己实现规范化与哈希，不引额外依赖：core 只依赖 serde_json。
pub fn digest(spec: &Value) -> String {
    let normalized = normalize(spec);
    sha256_hex(&canonical(&normalized))
}

fn canonical(v: &Value) -> String {
    match v {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let inner: Vec<String> = keys
                .into_iter()
                .map(|k| {
                    format!(
                        "{}:{}",
                        serde_json::to_string(k).unwrap_or_default(),
                        canonical(&map[k])
                    )
                })
                .collect();
            format!("{{{}}}", inner.join(","))
        }
        Value::Array(items) => format!(
            "[{}]",
            items.iter().map(canonical).collect::<Vec<_>>().join(",")
        ),
        other => other.to_string(),
    }
}

fn sha256_hex(input: &str) -> String {
    // 极简 sha256（FIPS 180-4），避免为一次哈希加依赖
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let mut data = input.as_bytes().to_vec();
    let bit_len = (data.len() as u64) * 8;
    data.push(0x80);
    while data.len() % 64 != 56 {
        data.push(0);
    }
    data.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in data.chunks(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let (mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh) =
            (h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]);
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }
    h.iter().map(|x| format!("{x:08x}")).collect()
}

/// 比对：当前 spec vs operator 记录的 lastReconciledSpec。
///
/// `last_reconciled` 允许是 JSON 字符串（operator 就是这么写的）或已解析的 Value。
/// 返回 `None` 表示**无法判定**（operator 没写、或解析失败）——
/// 这种情况必须如实说"不知道"，不能默认"没有漂移"。
pub fn compare(spec: &Value, last_reconciled: Option<&Value>) -> Option<DriftReport> {
    let raw = last_reconciled?;
    let parsed = match raw {
        Value::String(s) if !s.trim().is_empty() => serde_json::from_str::<Value>(s).ok()?,
        Value::String(_) => return None,
        other => Some(other.clone())?,
    };
    // **拆壳**：Flink Kubernetes Operator 写的是
    //   {"resource_metadata": {...}, "spec": {...}}
    // 早期实现直接拿这个外壳与当前 spec 比，于是顶层键完全不相交 →
    // 每个字段都被判成"新增"（实测 ant-* 系列作业全是 `— → 值` 的假漂移）。
    let parsed = match parsed.as_object().and_then(|m| m.get("spec")) {
        Some(Value::Object(inner)) => Value::Object(inner.clone()),
        Some(Value::String(s)) => serde_json::from_str::<Value>(s).unwrap_or(parsed),
        _ => parsed,
    };
    let before = normalize(&parsed);
    // 空对象 / null 等于"operator 没写"：老版本 operator（或尚未 reconcile 的新作业）
    // 会写 `lastReconciledSpec: {}`。按字段比会把**每一个字段**都判成"新增"，
    // 于是 UI 上出现"存在漂移"且全是 `— → 值`（实测 ant-* 系列作业就是这样）。
    // 这种情况必须如实返回 None（无法判定），而不是制造一堆假漂移。
    if before.as_object().is_some_and(|m| m.is_empty()) {
        return None;
    }
    let after = normalize(spec);
    let raw_diffs: Vec<SpecDiff> = crate::diff(&before, &after);
    // 只保留**有效差异**：operator 的 lastReconciledSpec 里塞着一堆 `null` 默认值
    // （`imagePullPolicy: null`、`ingress: null`、`logConfiguration: null` …），
    // 它们和"当前 spec 没这个字段"配对时会被 diff 当成变更 —— 两侧都空，没有信息量。
    // 不过滤的话，实测 4 个作业会各报 11~16 条"漂移"，全是噪音。
    let meaningful = |v: &Option<String>| -> bool {
        v.as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty() && s != "null")
    };
    // 还要滤掉"模板骨架"与 operator 自己的记账字段：它们不代表有人改过配置。
    //   *  `podTemplate.apiVersion` / `podTemplate.kind`（`v1` / `Pod` 样板）
    //   *  `job.initialSavepointPath`（operator 启动后自己写的）
    let boilerplate = |path: &str| -> bool {
        path.ends_with(".apiVersion")
            || path.ends_with(".kind")
            || path == "job.initialSavepointPath"
    };
    let diffs: Vec<SpecDiff> = raw_diffs
        .into_iter()
        .filter(|d| meaningful(&d.before) || meaningful(&d.after))
        .filter(|d| !boilerplate(&d.path))
        .collect();

    // 结构不匹配的保护：`lastReconciledSpec` 的顶层键与当前 spec **完全不相交**，
    // 说明 operator 记录的是另一套结构（老版本 / 别的 CRD），此时逐字段比较只会
    // 得到"每个字段都是新增"。这种情况如实返回"无法判定"，不要制造满屏假漂移。
    let keys_of = |v: &Value| -> std::collections::BTreeSet<String> {
        v.as_object()
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default()
    };
    let (bk, ak) = (keys_of(&before), keys_of(&after));
    if !bk.is_empty() && !ak.is_empty() && bk.is_disjoint(&ak) {
        return None;
    }

    Some(DriftReport {
        drifted: !diffs.is_empty(),
        fields: diffs,
        current_digest: digest(spec),
        reconciled_digest: digest(&parsed),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn spec() -> Value {
        json!({
            "image": "repo/flink:1.19.1",
            "flinkVersion": "v1_19",
            "restartNonce": 3,
            "flinkConfiguration": { "taskmanager.numberOfTaskSlots": "2" },
            "taskManager": { "replicas": 2 },
            "job": { "jarURI": "s3://b/j.jar", "parallelism": 4, "upgradeMode": "savepoint", "state": "running" }
        })
    }

    /// 回归：`lastReconciledSpec` 结构与 spec 完全不同（老 operator）→ 全字段"新增"
    /// 不该报成"存在漂移"，而应"无法判定"。
    #[test]
    fn mismatched_reconciled_shape_is_unknown_not_drift() {
        let other = json!({ "someOtherShape": { "a": 1 } });
        assert!(compare(&spec(), Some(&other)).is_none());
    }
    /// 回归：operator 的 `lastReconciledSpec` 带 `{resource_metadata, spec}` 外壳，
    /// 必须先拆壳再比 —— 不拆就会把每个字段都判成"新增"（实测的假漂移）。
    #[test]
    fn unwraps_operator_reconciled_wrapper() {
        let wrapped = json!({
            "resource_metadata": { "apiVersion": "flink.apache.org/v1beta1", "firstDeployment": false },
            "spec": spec()
        });
        let r = compare(&spec(), Some(&wrapped)).expect("应能判定");
        assert!(!r.drifted, "{:?}", r.fields);
        assert_eq!(r.fields.len(), 0);

        // 外壳里真的改了 image，仍然要报漂移且给出 before/after
        let mut changed = spec();
        changed["image"] = json!("repo/flink:1.20.0");
        let wrapped2 = json!({ "resource_metadata": {}, "spec": changed });
        let r2 = compare(&spec(), Some(&wrapped2)).expect("应能判定");
        assert!(r2.drifted);
        assert_eq!(r2.fields[0].path, "image");
        assert_eq!(r2.fields[0].before.as_deref(), Some("repo/flink:1.20.0"));
        assert_eq!(r2.fields[0].after.as_deref(), Some("repo/flink:1.19.1"));
    }
    /// 回归：operator 写的是空的 `lastReconciledSpec: {}` → 无法判定（不是"全字段漂移"）。
    #[test]
    fn empty_reconciled_spec_is_unknown_not_drift() {
        let r = compare(&spec(), Some(&json!({})));
        assert!(r.is_none(), "{r:?}");
        // 字符串形式也一样
        assert!(compare(&spec(), Some(&json!("{}"))).is_none());
    }
    #[test]
    fn same_spec_has_no_drift() {
        let r = compare(
            &spec(),
            Some(&json!(serde_json::to_string(&spec()).unwrap())),
        )
        .unwrap();
        assert!(!r.drifted);
        assert!(r.fields.is_empty());
        assert_eq!(r.current_digest, r.reconciled_digest);
    }

    /// restartNonce 是平台自己 bump 的，不能算漂移（否则每次重启都报）。
    #[test]
    fn volatile_nonces_are_ignored() {
        let mut reconciled = spec();
        reconciled["restartNonce"] = json!(1);
        reconciled["job"]["savepointTriggerNonce"] = json!(7);
        let r = compare(&spec(), Some(&reconciled)).unwrap();
        assert!(!r.drifted, "{:?}", r.fields);
    }

    #[test]
    fn someone_edited_replicas_with_kubectl() {
        let mut reconciled = spec();
        reconciled["taskManager"]["replicas"] = json!(4);
        let r = compare(&spec(), Some(&reconciled)).unwrap();
        assert!(r.drifted);
        assert!(r.fields.iter().any(|f| f.path == "taskManager.replicas"));
        assert_ne!(r.current_digest, r.reconciled_digest);
    }

    #[test]
    fn image_drift_is_reported() {
        let mut reconciled = spec();
        reconciled["image"] = json!("repo/flink:1.18.0");
        let r = compare(&spec(), Some(&reconciled)).unwrap();
        assert_eq!(r.fields.len(), 1);
        assert_eq!(r.fields[0].path, "image");
        assert_eq!(r.fields[0].before.as_deref(), Some("repo/flink:1.18.0"));
    }

    /// operator 没写 lastReconciledSpec：必须返回 None（"不知道"），不能假装没漂移。
    #[test]
    fn missing_reference_is_unknown_not_clean() {
        assert!(compare(&spec(), None).is_none());
        assert!(compare(&spec(), Some(&json!(""))).is_none());
        assert!(compare(&spec(), Some(&json!("not-json"))).is_none());
    }

    /// 老 operator 把 spec 写成对象而不是字符串，也要能吃。
    #[test]
    fn object_form_is_accepted() {
        let r = compare(&spec(), Some(&spec())).unwrap();
        assert!(!r.drifted);
    }

    #[test]
    fn digest_is_order_insensitive_but_value_sensitive() {
        let a = json!({ "b": 1, "a": 2 });
        let b = json!({ "a": 2, "b": 1 });
        assert_eq!(digest(&a), digest(&b));
        let c = json!({ "a": 2, "b": 2 });
        assert_ne!(digest(&a), digest(&c));
    }

    /// 手写的 sha256 必须对着标准向量验一次：否则"错的哈希"照样能用于比较，
    /// 但摘要一旦被写进变更单/工单，就没人能复核了。
    #[test]
    fn sha256_matches_standard_vectors() {
        assert_eq!(
            sha256_hex("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        // 跨块（>64 字节）也要对
        assert_eq!(
            sha256_hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
    }
}
