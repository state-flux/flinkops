# 上游对照（upstream keys）

**目的**：把平台里用到的配置键钉在 **operator / Flink 源码**上，而不是凭记忆。

原因很实在：operator 对**不认识的键是静默忽略**的。键名拼错、或者用了别的版本才有的键，
现象都是"配了没生效"，日志里也不会有一行 ERROR。这类问题靠人工 review 抓不住，
只能靠"表 + 生成器 + 测试"。

## 现状

| 表 | 内容 | 来源 |
|---|---|---|
| `OPERATOR_KEYS` | `kubernetes.operator.*` **85 条**，每条带常量名、默认值、弃用别名、`文件:行号` | `KubernetesOperatorConfigOptions.java` |
| `FLINK_OPTION_REFS` | operator 源码里**引用到的 Flink 选项常量 17 条**（说明它自己依赖哪些 `state.*` / `execution.checkpointing.*` / `high-availability.*`） | `DefaultValidator` / `FlinkConfigManager` / `SnapshotObserver` / `FlinkConfigBuilder` … |
| `CHECKPOINT_KEYS` | 12 条 checkpoint 键（平台校验/消费的那些） | Flink 选项语义 |
| `STATE_KEYS` | 12 条 state backend / HA / restart 键 | Flink 选项语义 |

生成物：`crates/flinkops-core/src/upstream.rs`（**不要手改**，会被覆盖）。

## 怎么用

```rust
use flinkops_core::upstream;

upstream::is_known_operator_key("kubernetes.operator.reconcile.interval"); // true
upstream::operator_key("kubernetes.operator.reconciler.reschedule.interval"); // 命中弃用别名，也能查到
upstream::operator_group("kubernetes.operator.savepoint.cleanup.enabled"); // Some("savepoint")
upstream::classify("state.checkpoints.dir"); // KeyGroup::Checkpoint
upstream::looks_like_typo("kubernetes.operator.reconcile.intervall"); // Some("kubernetes.operator.reconcile.interval")
```

平台侧已经接了两条校验规则：

| 规则 | 级别 | 触发 |
|---|---|---|
| `OPERATOR_KEY_UNKNOWN` | warn | `kubernetes.operator.*` 不在表里（含弃用别名），并给出最接近的键 |
| `CONFIG_KEY_LIKELY_TYPO` | warn | `execution.checkpointing.*` / `state.*` 与表内某个键**高度相似**（公共前缀 ≥ 12 且 ≥ 较长者的 90%） |

第二条刻意只报"疑似拼错"、不报"未知"：Flink 这些前缀下有上百个键，本平台只建模了自己校验的那批，
`state.backend.rocksdb.localdir` 这种合法键必须放过（有测试守着）。

## 怎么重新生成（换 operator 版本时）

```bash
# 1) 指向新的 operator 源码树
export OPERATOR_SRC=/path/to/flink-kubernetes-operator

# 2) 抽键 → 生成 Rust 表
node scripts/upstream/extract.cjs
node scripts/upstream/gen-rust.cjs

# 3) 表自身的自检（前缀/出处/分组覆盖/别名/抽查键）
cargo test -p flinkops-core upstream
```

对比新旧两次 `_raw-keys.json` 的 diff，就知道 operator 这版加了/删了/改名了哪些键——
新增的键如果平台有对应功能，再决定要不要接到 UI/校验里。

## 约定

- **只收录有出处的键**。查不到键名的常量（例如 Flink 侧我们没源码可核的）在
  `FLINK_OPTION_REFS` 里 `key: null`，宁缺勿猜。
- 生成器的分组表（`operator_group` 的前缀映射）如果漏了某个前缀，
  `every_key_falls_into_a_group` 测试会直接列出未分组的键——这次就抓到了 13 个。
- 表里的默认值是**源码表达式原文**（如 `Duration.ofSeconds(60)`），不求值：
  求值会引入"我们以为 operator 的默认值是 X"的二次假设。
