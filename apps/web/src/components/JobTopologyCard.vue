<script setup lang="ts">
// 作业拓扑卡：顶点 + 边（数据来自 `/jobs/:id/plan`，后端已把 plan 摊平并做 60s 缓存）。
//
// 从 JobDetail.vue 抽出来（7.10 前端拆分）：这个卡自带加载/空态/截断逻辑，
// 留在详情页里会让那个文件继续膨胀到 2000+ 行。
import { computed } from "vue";
import { useQuery } from "@tanstack/vue-query";
import Card from "./Card.vue";
import { t } from "../lib/i18n";
import { request } from "../api/client";

type Vertex = {
  id?: string;
  name?: string;
  parallelism?: number;
  recordsInPerSecond?: number | null;
  recordsOutPerSecond?: number | null;
};
type Edge = { from?: string; to?: string; shipStrategy?: string; exchange?: string };

const props = defineProps<{ cluster: string; ns: string; name: string; active: boolean }>();

const q = useQuery({
  queryKey: computed(() => ["topology", props.cluster, props.ns, props.name]),
  queryFn: () =>
    request<{ vertices?: Vertex[]; edges?: Edge[]; note?: string }>(
      `/api/jobs/${props.cluster}/${props.ns}/${props.name}/topology`,
    ),
  enabled: computed(() => props.active),
  refetchInterval: 60_000,
});

const topo = computed(
  () => (q.data?.value ?? {}) as { vertices?: Vertex[]; edges?: Edge[]; note?: string },
);
const vertices = computed(() => topo.value.vertices ?? []);
const edges = computed(() => topo.value.edges ?? []);
const shortId = (id?: string) => (id ? id.slice(0, 8) : "—");
const num = (v?: number | null) => (v == null ? "—" : Math.round(v));
</script>

<template>
  <Card :title="t('jd.topoTitle')" :hint="t('jd.topoHint')" :pad="false">
    <table class="w-full text-xs">
      <thead class="text-fg-2">
        <tr>
          <th class="px-3 py-2 text-left">{{ t("jd.topo.col.vertex") }}</th>
          <th class="px-3 py-2 text-right">{{ t("jd.topo.col.par") }}</th>
          <th class="px-3 py-2 text-right">in/s</th>
          <th class="px-3 py-2 text-right">out/s</th>
        </tr>
      </thead>
      <tbody>
        <tr
          v-for="v in vertices"
          :key="String(v.id)"
          class="border-t border-line-2/50"
          :title="String(v.id)"
        >
          <td class="px-3 py-1.5">
            <span class="font-mono text-3xs text-fg-2">{{ shortId(v.id) }}</span>
            <span class="ml-2 text-fg-1">{{ v.name || "—" }}</span>
          </td>
          <td class="px-3 py-1.5 text-right font-mono">{{ v.parallelism ?? "—" }}</td>
          <td class="px-3 py-1.5 text-right font-mono">{{ num(v.recordsInPerSecond) }}</td>
          <td class="px-3 py-1.5 text-right font-mono">{{ num(v.recordsOutPerSecond) }}</td>
        </tr>
        <tr v-if="!vertices.length">
          <td colspan="4" class="px-3 py-4 text-center text-fg-2">
            {{ topo.note || t("common.loading") }}
          </td>
        </tr>
      </tbody>
    </table>
    <div v-if="edges.length" class="border-t border-line-2/50 px-3 py-2 text-3xs text-fg-2">
      {{ t("jd.topo.edges", { n: String(edges.length) }) }}：
      <span v-for="(e, i) in edges" :key="i" class="ml-1 font-mono">
        {{ shortId(e.from) }}→{{ shortId(e.to) }}({{ e.shipStrategy ?? "?" }})
      </span>
    </div>
  </Card>
</template>
