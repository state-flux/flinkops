<script setup lang="ts">
// 成本与资源治理：按 request 计费的月度成本、超配金额、闲置清单。
//
// 口径写在页面上（按 request、730h/月、单价可覆盖）：报表最怕"数字对了但没人知道怎么算的"。
import { computed, ref } from "vue";
import { useQuery } from "@tanstack/vue-query";
import PageHead from "../components/PageHead.vue";
import Card from "../components/Card.vue";
import Kpi from "../components/Kpi.vue";
import { t } from "../lib/i18n";
import { notify } from "../lib/notify";
import { request } from "../api/client";

type Price = {
  cpuCoreMonth: number;
  memGibMonth: number;
  storageGbMonth?: number;
  currency: string;
};
type Row = {
  cluster: string;
  namespace: string;
  name: string;
  state: string;
  jmCpu: number;
  jmMemGib: number;
  tmCpu: number;
  tmReplicas: number;
  tmMemGib: number;
  slotsTotal?: number | null;
  slotsUsed?: number | null;
};
type Summary = {
  totalMonthly: number;
  totalCpuCores: number;
  totalMemGib: number;
  overprovisionMonthly: number;
  billedJobs: number;
  overprovisionJobs: number;
  byCluster: Record<string, number>;
  byNamespace: Record<string, number>;
  topJobs: [Row, number][];
  idleJobs: Row[];
  price: Price;
  hoursPerMonth: number;
};

const priceCpu = ref<string>("");
const priceMem = ref<string>("");

const q = useQuery({
  queryKey: computed(() => ["cost", priceCpu.value, priceMem.value]),
  queryFn: () => {
    const p = new URLSearchParams();
    if (priceCpu.value.trim()) p.set("cpuCoreMonth", priceCpu.value.trim());
    if (priceMem.value.trim()) p.set("memGibMonth", priceMem.value.trim());
    return request<Summary>(`/api/cost?${p}`);
  },
});

const s = computed<Summary | null>(() => (q.data?.value as Summary) ?? null);
const cur = computed(() => s.value?.price.currency ?? "¥");
const fmt = (v?: number) =>
  v == null ? "—" : `${cur.value}${v.toLocaleString(undefined, { maximumFractionDigits: 0 })}`;

function applyPrice() {
  if (priceCpu.value && !(Number(priceCpu.value) >= 0)) {
    notify(t("cost.badPrice"), "warn");
    return;
  }
  void q.refetch();
}

const nsRows = computed(() =>
  Object.entries(s.value?.byNamespace ?? {})
    .sort((a, b) => b[1] - a[1])
    .map(([k, v]) => {
      const [cluster, ns] = k.split("/");
      return { cluster, namespace: ns, cost: v };
    }),
);
</script>

<template>
  <PageHead :title="t('page.cost')" :sub="t('cost.sub')">
    <!-- PageHead 只渲染具名插槽 #actions；放默认插槽里是**不会显示**的（踩过） -->
    <template #actions>
      <span class="text-xs text-fg-2">{{ t("cost.priceCpu") }}</span>
      <input
        v-model="priceCpu"
        class="w-24 rounded-lg border border-line bg-surface-2 px-2 py-1 text-xs"
        :placeholder="String(s?.price.cpuCoreMonth ?? 100)"
        :aria-label="t('cost.priceCpu')"
      />
      <span class="text-xs text-fg-2">{{ t("cost.priceMem") }}</span>
      <input
        v-model="priceMem"
        class="w-24 rounded-lg border border-line bg-surface-2 px-2 py-1 text-xs"
        :placeholder="String(s?.price.memGibMonth ?? 20)"
        :aria-label="t('cost.priceMem')"
      />
      <button
        class="rounded-lg border border-line bg-surface-3 px-2.5 py-1 text-xs hover:bg-hover"
        @click="applyPrice"
      >
        {{ t("cost.apply") }}
      </button>
      <a href="/settings" class="text-xs text-fg-2 hover:text-primary">{{
        t("cost.toSettings")
      }}</a>
    </template>
  </PageHead>

  <div v-if="q.isLoading.value" class="text-xs text-fg-2">{{ t("common.loading") }}</div>
  <div v-else-if="q.isError.value" class="text-xs text-danger">
    {{ (q.error.value as Error)?.message ?? t("jd.loadFailed") }}
  </div>
  <template v-else-if="s">
    <div class="grid gap-3" style="grid-template-columns: repeat(4, minmax(0, 1fr))">
      <Kpi
        :label="t('cost.total')"
        :value="fmt(s.totalMonthly)"
        :hint="t('cost.totalHint', { h: String(s.hoursPerMonth) })"
      />
      <Kpi
        :label="t('cost.over')"
        :value="fmt(s.overprovisionMonthly)"
        :hint="
          t('cost.overCoverage', {
            n: String(s.overprovisionJobs ?? 0),
            m: String(s.billedJobs ?? 0),
          })
        "
        tone="warn"
      />
      <Kpi :label="t('cost.cpu')" :value="`${s.totalCpuCores}`" :hint="t('cost.cpuHint')" />
      <Kpi :label="t('cost.mem')" :value="`${s.totalMemGib} GiB`" :hint="t('cost.memHint')" />
    </div>

    <div class="mt-3 grid gap-3" style="grid-template-columns: 1.2fr 1fr">
      <Card :title="t('cost.top')" :hint="t('cost.topHint')" :pad="false">
        <table class="w-full text-xs">
          <thead class="text-fg-2">
            <tr>
              <th class="px-3 py-2 text-left">{{ t("cost.col.job") }}</th>
              <th class="px-3 py-2 text-right">{{ t("cost.col.cpu") }}</th>
              <th class="px-3 py-2 text-right">{{ t("cost.col.mem") }}</th>
              <th class="px-3 py-2 text-right">{{ t("cost.col.cost") }}</th>
            </tr>
          </thead>
          <tbody>
            <tr
              v-for="[r, cost] in s.topJobs"
              :key="`${r.cluster}/${r.namespace}/${r.name}`"
              class="border-t border-line-2/50"
            >
              <td class="px-3 py-1.5">
                <a
                  class="text-fg-1 hover:text-primary"
                  :href="`/jobs/${r.cluster}/${r.namespace}/${r.name}`"
                  >{{ r.name }}</a
                >
                <span class="ml-1 text-3xs text-fg-2">{{ r.cluster }}/{{ r.namespace }}</span>
              </td>
              <td class="px-3 py-1.5 text-right font-mono">
                {{ r.jmCpu + r.tmCpu * r.tmReplicas }}
              </td>
              <td class="px-3 py-1.5 text-right font-mono">
                {{ (r.jmMemGib + r.tmMemGib * r.tmReplicas).toFixed(0) }}
              </td>
              <td class="px-3 py-1.5 text-right font-mono">{{ fmt(cost) }}</td>
            </tr>
            <tr v-if="!s.topJobs.length">
              <td colspan="4" class="px-3 py-4 text-center text-fg-2">{{ t("cost.empty") }}</td>
            </tr>
          </tbody>
        </table>
      </Card>

      <Card :title="t('cost.byNs')" :hint="t('cost.byNsHint')" :pad="false">
        <table class="w-full text-xs">
          <tbody>
            <tr
              v-for="r in nsRows"
              :key="`${r.cluster}/${r.namespace}`"
              class="border-t border-line-2/50"
            >
              <td class="px-3 py-1.5">
                {{ r.cluster }} / <span class="font-mono">{{ r.namespace }}</span>
              </td>
              <td class="px-3 py-1.5 text-right font-mono">{{ fmt(r.cost) }}</td>
            </tr>
            <tr v-if="!nsRows.length">
              <td class="px-3 py-4 text-center text-fg-2">{{ t("cost.empty") }}</td>
            </tr>
          </tbody>
        </table>
      </Card>
    </div>

    <Card class="mt-3" :title="t('cost.idle')" :hint="t('cost.idleHint')" :pad="false">
      <table class="w-full text-xs">
        <thead class="text-fg-2">
          <tr>
            <th class="px-3 py-2 text-left">{{ t("cost.col.job") }}</th>
            <th class="px-3 py-2 text-left">state</th>
            <th class="px-3 py-2 text-right">{{ t("cost.col.slots") }}</th>
            <th class="px-3 py-2 text-right">{{ t("cost.col.action") }}</th>
          </tr>
        </thead>
        <tbody>
          <tr
            v-for="r in s.idleJobs"
            :key="`${r.cluster}/${r.namespace}/${r.name}`"
            class="border-t border-line-2/50"
          >
            <td class="px-3 py-1.5">
              <a
                class="text-fg-1 hover:text-primary"
                :href="`/jobs/${r.cluster}/${r.namespace}/${r.name}`"
                >{{ r.name }}</a
              >
            </td>
            <td class="px-3 py-1.5">{{ r.state }}</td>
            <td class="px-3 py-1.5 text-right font-mono">
              {{ r.slotsUsed ?? "—" }} / {{ r.slotsTotal ?? "—" }}
            </td>
            <td class="px-3 py-1.5 text-right text-fg-2">{{ t("cost.idleAction") }}</td>
          </tr>
          <tr v-if="!s.idleJobs.length">
            <td colspan="4" class="px-3 py-4 text-center text-fg-2">{{ t("cost.noIdle") }}</td>
          </tr>
        </tbody>
      </table>
    </Card>

    <p class="mt-3 text-3xs text-fg-2">{{ t("cost.caliber", { h: String(s.hoursPerMonth) }) }}</p>
  </template>
</template>
