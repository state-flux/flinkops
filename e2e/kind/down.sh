#!/usr/bin/env bash
# 销毁 E2E 集群（幂等）。
set -euo pipefail
CLUSTER_NAME="${E2E_CLUSTER_NAME:-flinkops-e2e}"
if kind get clusters | grep -qx "$CLUSTER_NAME"; then
  kind delete cluster --name "$CLUSTER_NAME"
  echo "已删除 kind 集群 $CLUSTER_NAME"
else
  echo "kind 集群 $CLUSTER_NAME 不存在"
fi
