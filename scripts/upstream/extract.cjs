// 从 operator 源码抽配置键（逐条带出处）。两种来源：
//  1) KubernetesOperatorConfigOptions.java 里的 operatorConfig("x") —— 权威键名 + 默认值
//  2) operator 源码里对 Flink 选项常量的引用（CheckpointingOptions.* 等）—— 说明"operator 依赖哪些
//     state.* / execution.checkpointing.* 键"，键名字符串在 Flink 侧，这里给出 Java 常量名与出处
// 用法：node data/_extract-upstream-keys.cjs > data/_upstream-keys.json
const fs = require("fs");
const path = require("path");

const ROOT =
  process.env.OPERATOR_SRC ||
  "C:/Users/15144/Downloads/flink-kubernetes-operator-main/flink-kubernetes-operator-main";

const readLines = (p) => fs.readFileSync(p, "utf8").split(/\r?\n/);

// ---------------- 1) operator 自己的键
const OP_FILE =
  "flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/config/KubernetesOperatorConfigOptions.java";

function extractOperatorKeys() {
  const lines = readLines(path.join(ROOT, OP_FILE));
  const out = [];
  const keyRe =
    /(?:operatorConfig|operatorConfigKey|defaultConfigKey|ConfigOptions\.key)\(\s*"([^"]+)"\s*\)/;
  const prefixRe = /K8S_OP_CONF_PREFIX\s*\+\s*"([^"]+)"/;

  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i];
    const isDef =
      /public static final ConfigOption</.test(line) || /=\s*.*operatorConfig\(/.test(line);
    if (!isDef) continue;

    // 把这条语句读完（到以 ; 结尾的行）
    let block = "";
    let j = i;
    for (; j < Math.min(i + 40, lines.length); j += 1) {
      block += lines[j] + "\n";
      if (/;\s*$/.test(lines[j])) break;
    }

    const km = block.match(keyRe) || block.match(prefixRe);
    if (!km) continue;
    let name = km[1];
    if (!name.startsWith("kubernetes.operator.")) name = "kubernetes.operator." + name;
    if (name.endsWith(".")) continue; // DEFAULT_CONF_PREFIX 这类前缀常量

    // 默认值：.defaultValue(X) 里取到匹配括号
    let def = null;
    const di = block.indexOf(".defaultValue(");
    if (di >= 0) {
      let depth = 0;
      let start = di + ".defaultValue(".length;
      for (let k = start; k < block.length; k += 1) {
        const ch = block[k];
        if (ch === "(") depth += 1;
        else if (ch === ")") {
          if (depth === 0) {
            def = block.slice(start, k).replace(/\s+/g, " ").trim();
            break;
          }
          depth -= 1;
        }
      }
    }
    const deprecatedAliases = [...block.matchAll(/withDeprecatedKeys\(([^)]*)\)/g)].flatMap((m) =>
      [...m[1].matchAll(/"([^"]+)"/g)].map((x) => x[1]),
    );

    const varName = (block.match(/([A-Z][A-Z0-9_]+)\s*=\s*\n?\s*/) || [])[1] || null;
    out.push({
      name,
      constant: varName,
      default: def,
      deprecatedAliases,
      origin: `${OP_FILE}:${i + 1}`,
    });
    i = j;
  }
  return out;
}

// ---------------- 2) operator 依赖的 Flink 选项（常量引用）
const FLINK_CLASSES = {
  CheckpointingOptions: "flink",
  ExecutionCheckpointingOptions: "execution.checkpointing",
  JobManagerOptions: "jobmanager",
  StateBackendOptions: "state.backend",
  HighAvailabilityOptions: "high-availability",
  RestartStrategyOptions: "restart-strategy",
};

function extractFlinkRefs() {
  const dirs = ["flink-kubernetes-operator/src/main/java", "flink-kubernetes-operator-api/src/main/java"];
  const found = new Map();
  const re = new RegExp(`\\b(${Object.keys(FLINK_CLASSES).join("|")})\\.([A-Z][A-Z0-9_]+)`, "g");
  for (const dir of dirs) {
    const walk = (d) => {
      for (const f of fs.readdirSync(d, { withFileTypes: true })) {
        const p = path.join(d, f.name);
        if (f.isDirectory()) walk(p);
        else if (f.name.endsWith(".java")) {
          const lines = readLines(p);
          lines.forEach((line, idx) => {
            for (const m of line.matchAll(re)) {
              const id = `${m[1]}.${m[2]}`;
              if (!found.has(id)) {
                found.set(id, {
                  constant: id,
                  group: FLINK_CLASSES[m[1]],
                  origin: `${path.relative(ROOT, p).replace(/\\/g, "/")}:${idx + 1}`,
                });
              }
            }
          });
        }
      }
    };
    walk(path.join(ROOT, dir));
  }
  return [...found.values()].sort((a, b) => a.constant.localeCompare(b.constant));
}

const operator = extractOperatorKeys().sort((a, b) => a.name.localeCompare(b.name));
const flinkRefs = extractFlinkRefs();
const outPath = path.join(__dirname, "_raw-keys.json");
fs.writeFileSync(outPath, JSON.stringify({ operator, flinkRefs }, null, 2), "utf8");
console.log(`写入 ${outPath}：operator ${operator.length} / flinkRefs ${flinkRefs.length}`);
