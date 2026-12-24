<script setup>
import { computed, onMounted, ref } from 'vue'
import { ElMessage } from 'element-plus'
import { Refresh, Search } from '@element-plus/icons-vue'
import { apiError, authReportsApi } from '../api'
import { t } from '../i18n'

const loading = ref(false)
const q = ref('')
const searchedQ = ref('')
const items = ref([])
const total = ref(0)
const page = ref(0)
const pageSize = 50
const hasMore = ref(false)
let listSeq = 0

const hasNext = computed(() => hasMore.value)
const emptyText = computed(() =>
  searchedQ.value ? t('没有匹配的验证码上报') : t('暂无验证码上报'),
)

function displayUser(row) {
  const name = [row.issued_first_name, row.issued_last_name]
    .filter(Boolean)
    .join(' ')
    .trim()
  if (row.issued_username) return `@${row.issued_username}`
  if (name) return name
  return row.issued_user_id ? `#${row.issued_user_id}` : '-'
}

function channelLabel(channel) {
  if (channel === 'sms') return 'SMS'
  if (channel === 'device') return '设备'
  return channel || '-'
}

function shortHash(value) {
  if (!value) return '-'
  return `${value.slice(0, 10)}…${value.slice(-6)}`
}

async function loadReports(targetPage = page.value) {
  const seq = ++listSeq
  loading.value = true
  try {
    const { data } = await authReportsApi.list({
      q: searchedQ.value,
      limit: pageSize,
      offset: targetPage * pageSize,
    })
    if (seq !== listSeq) {
      return
    }
    items.value = data.items || []
    total.value = data.total || 0
    hasMore.value = Boolean(data.has_more)
    page.value = targetPage
  } catch (error) {
    if (seq === listSeq) {
      ElMessage.error(apiError(error, t('验证码上报查询失败')))
    }
  } finally {
    if (seq === listSeq) {
      loading.value = false
    }
  }
}

function search() {
  searchedQ.value = q.value.trim()
  loadReports(0)
}

function prevPage() {
  if (loading.value || page.value === 0) {
    return
  }
  loadReports(page.value - 1)
}

function nextPage() {
  if (loading.value || !hasNext.value) {
    return
  }
  loadReports(page.value + 1)
}

onMounted(() => {
  loadReports()
})
</script>

<template>
  <div class="app-container">
    <el-form :inline="true" @submit.prevent="search">
      <el-form-item :label="$t('上报')">
        <el-input
          v-model="q"
          :placeholder="$t('用户 / Auth Key / 手机号哈希 / 验证码哈希 / MNC')"
          clearable
          style="max-width: 380px"
        />
      </el-form-item>
      <el-form-item>
        <el-button type="primary" :icon="Search" native-type="submit">
          {{ $t('搜索') }}
        </el-button>
        <el-button :icon="Refresh" :loading="loading" @click="loadReports()">
          {{ $t('刷新') }}
        </el-button>
      </el-form-item>
    </el-form>

    <div class="summary">
      <span>{{ $t('上报总数') }}：{{ total }}</span>
    </div>

    <el-table v-loading="loading" :data="items" :empty-text="emptyText" stripe border>
      <el-table-column prop="created_at" :label="$t('上报时间')" width="170" />
      <el-table-column :label="$t('账号')" min-width="160">
        <template #default="{ row }">
          <div>{{ displayUser(row) }}</div>
          <div class="sub" v-if="row.issued_user_id">#{{ row.issued_user_id }}</div>
        </template>
      </el-table-column>
      <el-table-column prop="client_type" :label="$t('客户端')" width="110">
        <template #default="{ row }">{{ row.client_type || '-' }}</template>
      </el-table-column>
      <el-table-column :label="$t('渠道')" width="90">
        <template #default="{ row }">
          <el-tag size="small" :type="row.channel === 'sms' ? 'warning' : 'success'">
            {{ channelLabel(row.channel) }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="mnc" :label="$t('MNC')" width="90">
        <template #default="{ row }">{{ row.mnc || '-' }}</template>
      </el-table-column>
      <el-table-column :label="$t('Auth Key')" width="170">
        <template #default="{ row }">
          <span class="mono" :title="row.auth_key_id">{{ row.auth_key_id || '-' }}</span>
        </template>
      </el-table-column>
      <el-table-column prop="session_id" :label="$t('Session ID')" width="120" />
      <el-table-column :label="$t('手机号哈希')" width="170">
        <template #default="{ row }">
          <span class="mono" :title="row.phone_hash">{{ shortHash(row.phone_hash) }}</span>
        </template>
      </el-table-column>
      <el-table-column :label="$t('验证码哈希')" width="170">
        <template #default="{ row }">
          <span class="mono" :title="row.code_hash">{{ shortHash(row.code_hash) }}</span>
        </template>
      </el-table-column>
    </el-table>

    <div class="pager">
      <el-button size="small" :disabled="loading || page === 0" @click="prevPage">
        {{ $t('上一页') }}
      </el-button>
      <span class="pager-text">{{ $t('第 {n} 页', { n: page + 1 }) }}</span>
      <el-button size="small" :disabled="loading || !hasNext" @click="nextPage">
        {{ $t('下一页') }}
      </el-button>
    </div>
  </div>
</template>

<style scoped>
.summary {
  display: flex;
  flex-wrap: wrap;
  gap: 12px 24px;
  margin-bottom: 12px;
  font-size: 13px;
  color: var(--el-text-color-secondary);
}

.sub {
  font-size: 12px;
  color: var(--el-text-color-secondary);
}

.mono {
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 12px;
}

.pager {
  margin-top: 12px;
  display: flex;
  align-items: center;
  gap: 12px;
}

.pager-text {
  font-size: 12px;
  color: var(--el-text-color-secondary);
}
</style>
