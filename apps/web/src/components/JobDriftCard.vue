<script setup lang="ts">
// 漂移卡：spec 与 operator 记录的 lastReconciledSpec 的差异（有人绕过平台改过 CRD？）
//
// 三态是刻意的：`drifted: null` = operator 没写基线，**无法判定**。
// 把"不知道"显示成"没漂移"会让运维放心得太早。
import { computed } from "vue";
import { useQuery } from "@tanstack/vue-query";
import Card from "./Card.vue";
import Badge from "./Badge.vue";
import { t } from "../lib/i18n";
import { request } from "../api/client";

type DriftField = { path?: string; before?: string; after?: string };

const props = defineProps<{ cluster: string; ns: string; name: string; active: boolean }>();

const q = useQuery({
  queryKey: computed(() => ["drift", props.cluster, props.ns, props.name]),
  queryFn: () =>
    request<{ drifted?: boolean | null; fields?: DriftField[]; note?: string }>(
      `/api/jobs/${props.cluster}/${props.ns}/${props.name}/drift`,
    ),
  enabled: computed(() => props.active),
  refetchInterval: 60_000,
});

const info = computed(() => {
  const raw = q.data?.value;
  if (raw == null) return null;
  return {
    drifted: raw.drifted === true ? true : raw.drifted === false ? false : null,
    fields: raw.fields ?? [],
    note: raw.note ?? "",
  };
});
</script>

<template>
  <Card v-if="info" :title="t('jd.driftTitle')" :hint="t('jd.driftHint')">
    <div class="flex flex-wrap items-center gap-2 text-xs">
      <Badge :tone="info.drifted === true ? 'warn' : info.drifted === false ? 'ok' : 'idle'">
        {{
          info.drifted === true
            ? t("jd.driftYes")
            : info.drifted === false
              ? t("jd.driftNo")
              : t("jd.driftUnknown")
        }}
      </Badge>
      <span v-if="info.note" class="text-fg-2">{{ info.note }}</span>
    </div>
    <div v-if="info.fields.length" class="mt-2 flex flex-col gap-1 text-xs">
      <div v-for="f in info.fields" :key="String(f.path)" class="flex items-start gap-2">
        <code class="shrink-0 rounded border border-line bg-surface-2 px-1 font-mono text-3xs">{{
          f.path
        }}</code>
        <span class="text-fg-2">{{ f.before ?? "—" }} → {{ f.after ?? "—" }}</span>
      </div>
    </div>
  </Card>
</template>
