<template>
  <div class="page-shell home-page">
    <PageHeader
      title="控制台概览"
      subtitle="Addax Server 控制面基座已就绪，后续阶段将逐步迁入采集治理、实时日志与告警审计页面。"
    >
      <v-btn
        variant="tonal"
        color="primary"
        prepend-icon="mdi-refresh"
        :loading="loading"
        @click="loadHealth"
      >
        刷新状态
      </v-btn>
    </PageHeader>

    <v-alert v-if="error" type="error" variant="tonal" density="compact" class="mb-4">
      {{ error }}
    </v-alert>

    <v-row dense class="mb-4">
      <v-col cols="12" sm="6" md="3">
        <v-card class="ds-card stat-card" elevation="0">
          <v-card-text>
            <div class="stat-label">服务状态</div>
            <div class="stat-value">
              <v-chip
                size="small"
                variant="tonal"
                :color="health?.status === 'ok' ? 'success' : 'warning'"
              >
                {{ health?.status === 'ok' ? '运行正常' : loading ? '探测中' : '未知' }}
              </v-chip>
            </div>
          </v-card-text>
        </v-card>
      </v-col>
      <v-col cols="12" sm="6" md="3">
        <v-card class="ds-card stat-card" elevation="0">
          <v-card-text>
            <div class="stat-label">服务端版本</div>
            <div class="stat-value ds-mono">{{ health?.version || '-' }}</div>
          </v-card-text>
        </v-card>
      </v-col>
      <v-col cols="12" sm="6" md="3">
        <v-card class="ds-card stat-card" elevation="0">
          <v-card-text>
            <div class="stat-label">在线 Worker</div>
            <div class="stat-value ds-mono">{{ health?.workerCount ?? '-' }}</div>
          </v-card-text>
        </v-card>
      </v-col>
      <v-col cols="12" sm="6" md="3">
        <v-card class="ds-card stat-card" elevation="0">
          <v-card-text>
            <div class="stat-label">认证模式</div>
            <div class="stat-value">
              <v-chip
                size="small"
                variant="tonal"
                :color="authStore.authEnabled ? 'primary' : 'warning'"
              >
                {{ authStore.authEnabled ? 'JWT / RBAC' : '免认证' }}
              </v-chip>
            </div>
          </v-card-text>
        </v-card>
      </v-col>
    </v-row>

    <v-card class="ds-card" elevation="0">
      <v-card-text>
        <h2 class="ds-section-title mb-2">当前会话与迁移进度</h2>
        <div class="summary-grid">
          <div class="summary-row">
            <span class="summary-key">运行时间</span>
            <span class="ds-mono">{{ formatUptime(health?.uptimeSec) }}</span>
          </div>
          <div class="summary-row">
            <span class="summary-key">当前账号</span>
            <span>
              <template v-if="authStore.authEnabled && authStore.isLoggedIn">
                {{ authStore.displayName || authStore.username }}
                （{{ roleText }}）
              </template>
              <template v-else-if="!authStore.authEnabled"> 系统免认证模式（管理员权限） </template>
              <template v-else>未登录</template>
            </span>
          </div>
          <div class="summary-row">
            <span class="summary-key">当前阶段</span>
            <span>Phase 1 · 工程基座、构建集成与认证适配</span>
          </div>
        </div>

        <v-divider class="my-4" />

        <div class="phase-actions">
          <v-btn
            v-if="authStore.authEnabled && authStore.isLoggedIn"
            variant="outlined"
            color="primary"
            prepend-icon="mdi-account-circle-outline"
            to="/account"
          >
            管理我的账号
          </v-btn>
          <span class="phase-hint">
            Phase 2 将迁入数据源、目标端、采集表治理、契约校验与 SSE 实时日志；Phase 3 将迁入错误中心、告警配置与用户审计。
          </span>
        </div>
      </v-card-text>
    </v-card>
  </div>
</template>

<script setup lang="ts">
  import { computed, onMounted, ref } from 'vue';
  import PageHeader from '@/components/PageHeader.vue';
  import { systemService, type HealthResponse } from '@/service/system-service';
  import { useAuthStore } from '@/stores/auth';
  import { roleLabel } from '@/utils/roles';

  const authStore = useAuthStore();
  const loading = ref(false);
  const error = ref('');
  const health = ref<HealthResponse | null>(null);

  const roleText = computed(() => roleLabel(authStore.role));

  const formatUptime = (sec?: number) => {
    if (sec == null) return '-';
    const d = Math.floor(sec / 86400);
    const h = Math.floor((sec % 86400) / 3600);
    const m = Math.floor((sec % 3600) / 60);
    const s = sec % 60;
    if (d > 0) return `${d}d ${h}h ${m}m`;
    if (h > 0) return `${h}h ${m}m ${s}s`;
    if (m > 0) return `${m}m ${s}s`;
    return `${s}s`;
  };

  const loadHealth = async () => {
    loading.value = true;
    error.value = '';
    try {
      health.value = await systemService.health();
    } catch (err: any) {
      error.value = err?.message || '获取服务状态失败';
    } finally {
      loading.value = false;
    }
  };

  onMounted(loadHealth);
</script>

<style scoped>
  .stat-card {
    height: 100%;
  }

  .stat-label {
    font-size: 12px;
    color: var(--ds-text-3);
    margin-bottom: 8px;
  }

  .stat-value {
    font-size: 18px;
    font-weight: 600;
    color: rgb(var(--v-theme-on-surface));
  }

  .summary-grid {
    display: flex;
    flex-direction: column;
    gap: 10px;
  }

  .summary-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 16px;
    font-size: 14px;
  }

  .summary-key {
    color: var(--ds-text-2);
  }

  .phase-actions {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 12px;
  }

  .phase-hint {
    font-size: 13px;
    color: var(--ds-text-2);
  }
</style>

<route lang="json">
{
  "meta": {
    "title": "概览",
    "icon": "mdi-view-dashboard-outline"
  }
}
</route>
