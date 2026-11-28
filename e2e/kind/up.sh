#!/usr/bin/env bash
# 起一个 kind 集群 + flink-kubernetes-operator + 两个示例作业，用于 E2E。
#
# 需要：docker、kind、kubectl、helm。
#   bash e2e/kind/up.sh          # 创建
#   bash e2e/kind/down.sh        # 销毁
# 集群名：flinkops-e2e（可通过 E2E_CLUSTER_NAME 覆盖）
set -euo pipefail

CLUSTER_NAME="${E2E_CLUSTER_NAME:-flinkops-e2e}"
OP_VERSION="${FLINK_OPERATOR_VERSION:-1.17.0}"
FLINK_IMAGE="${FLINK_IMAGE:-flink:1.19.1}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "==> kind 集群：$CLUSTER_NAME"
if ! kind get clusters | grep -qx "$CLUSTER_NAME"; then
  cat <<EOF | kind create cluster --name "$CLUSTER_NAME" --config=-
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    # Flink 的 REST 要能从宿主机访问（平台在集群外跑时走 NodePort）
    extraPortMappings:
      - { containerPort: 30081, hostPort: 30081, protocol: TCP }
  - role: worker
EOF
else
  echo "    已存在，跳过创建"
fi
kubectl config use-context "kind-$CLUSTER_NAME" >/dev/null

echo "==> 安装 flink-kubernetes-operator $OP_VERSION"
helm repo add flink-operator-repo https://downloads.apache.org/flink/flink-kubernetes-operator-"$OP_VERSION"/ >/dev/null 2>&1 || true
helm repo update >/dev/null
helm upgrade --install flink-kubernetes-operator flink-operator-repo/flink-kubernetes-operator \
  --namespace flink-kubernetes-operator --create-namespace \
  --set watchNamespaces="{flink}" --wait --timeout 5m

kubectl create namespace flink --dry-run=client -o yaml | kubectl apply -f -

echo "==> 示例作业（两次提交，用于测幂等/漂移）"
kubectl -n flink apply -f "$HERE/top-speed.yaml"
kubectl -n flink wait --for=condition=Available deployment/flink-kubernetes-operator \
  -n flink-kubernetes-operator --timeout=180s || true

echo "==> 等待 TopSpeed 进入 RUNNING（最多 5 分钟）"
for i in $(seq 1 60); do
  state="$(kubectl -n flink get flinkdeployment topspeed -o jsonpath='{.status.jobStatus.state}' 2>/dev/null || true)"
  life="$(kubectl -n flink get flinkdeployment topspeed -o jsonpath='{.status.lifecycleState}' 2>/dev/null || true)"
  echo "    [$i] jobStatus=$state lifecycle=$life"
  [[ "$state" == "RUNNING" ]] && break
  sleep 5
done

echo
echo "集群就绪。下一步："
echo "  FLINKOPS_CLUSTERS=e2e=\$HOME/.kube/config FLINKOPS_STORE=sqlite:///tmp/flinkops-e2e.db?mode=rwc \\"
echo "    FLINKOPS_BIND=127.0.0.1:8091 ./target/debug/flinkops"
echo "  E2E_BASE_URL=http://127.0.0.1:8091 E2E_CLUSTER=e2e E2E_NS=flink E2E_JOB=topspeed \\"
echo "    node e2e/http/smoke.mjs && (cd e2e && npx playwright test)"
