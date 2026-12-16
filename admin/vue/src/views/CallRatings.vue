<script setup>
import { computed, onMounted, ref } from 'vue'
import { ElMessage } from 'element-plus'
import { Refresh, Search } from '@element-plus/icons-vue'
import { apiError, callsApi } from '../api'
import { t } from '../i18n'

const loading = ref(false)
const q = ref('')
const searchedQ = ref('')
const items = ref([])
const total = ref(0)
const average = ref(0)
const page = ref(0)
const pageSize = 50
const hasMore = ref(false)
let listSeq = 0

const hasNext = computed(() => hasMore.value)
const emptyText = computed(() =>
  searchedQ.value ? t('没有匹配的通话评价') : t('暂无通话评价'),
)

function displayName(first, last, username, phone, id) {
  const name = [first, last].filter(Boolean).join(' ').trim()
  if (name) return name
  if (username) return `@${username}`
  if (phone) return phone
  return `#${id}`
}

function formatDuration(sec) {
  if (!sec) return '0秒'
  const h = Math.floor(sec / 3600)
  const m = Math.floor((sec % 3600) / 60)
  const s = sec % 60
  if (h > 0) return `${h}小时${m}分${s}秒`
  if (m > 0) return `${m}分${s}秒`
  return `${s}秒`
}

async function loadRatings(targetPage = page.value) {
  const seq = ++listSeq
  loading.value = true
  try {
    const { data } = await callsApi.ratings({
      q: searchedQ.value,
      limit: pageSize,
      offset: targetPage * pageSize,
    })
    if (seq !== listSeq) {
      return
    }
    items.value = data.items || []
    total.value = data.total || 0
    average.value = data.average || 0
    hasMore.value = Boolean(data.has_more)
    page.value = targetPage
  } catch (error) {
    if (seq === listSeq) {
      ElMessage.error(apiError(error, t('通话评价查询失败')))
    }
  } finally {
    if (seq === listSeq) {
      loading.value = false
    }
  }
}

function search() {
  searchedQ.value = q.value.trim()
  loadRatings(0)
}

function prevPage() {
  if (loading.value || page.value === 0) {
    return
  }
  loadRatings(page.value - 1)
}

function nextPage() {
  if (loading.value || !hasNext.value) {
    return
  }
  loadRatings(page.value + 1)
}

onMounted(() => {
  loadRatings()
})
</script>

<template>
  <div class="app-container">
    <el-form :inline="true" @submit.prevent="search">
      <el-form-item :label="$t('评价')">
        <el-input
          v-model="q"
          :placeholder="$t('用户 / 姓名 / 手机号 / 通话ID / 内容')"
          clearable
          style="max-width: 340px"
        />
      </el-form-item>
      <el-form-item>
        <el-button type="primary" :icon="Search" native-type="submit">
          {{ $t('搜索') }}
        </el-button>
        <el-button :icon="Refresh" :loading="loading" @click="loadRatings()">
          {{ $t('刷新') }}
        </el-button>
      </el-form-item>
    </el-form>

    <div class="summary">
      <span>{{ $t('评价总数') }}：{{ total }}</span>
      <span>{{ $t('平均评分') }}：{{ average || '-' }}</span>
    </div>

    <el-table v-loading="loading" :data="items" :empty-text="emptyText" stripe border>
      <el-table-column :label="$t('用户')" min-width="180">
        <template #default="{ row }">
          <div>{{ displayName(row.user_first_name, row.user_last_name, row.user_username, row.user_phone, row.user_id) }}</div>
          <div class="sub">{{ row.user_username ? '@' + row.user_username : row.user_phone || '#' + row.user_id }}</div>
        </template>
      </el-table-column>
      <el-table-column :label="$t('对方')" min-width="180">
        <template #default="{ row }">
          <div>{{ displayName(row.peer_first_name, row.peer_last_name, row.peer_username, row.peer_phone, row.peer_id) }}</div>
          <div class="sub">{{ row.peer_username ? '@' + row.peer_username : row.peer_phone || '#' + row.peer_id }}</div>
        </template>
      </el-table-column>
      <el-table-column :label="$t('评分')" width="170">
        <template #default="{ row }">
          <el-rate :model-value="row.rating" disabled />
        </template>
      </el-table-column>
      <el-table-column :label="$t('评价内容')" min-width="220">
        <template #default="{ row }">
          <span class="comment" :title="row.comment">{{ row.comment || '-' }}</span>
        </template>
      </el-table-column>
      <el-table-column :label="$t('类型')" width="90">
        <template #default="{ row }">
          <el-tag size="small" :type="row.video ? 'success' : 'info'">
            {{ row.video ? $t('视频') : $t('语音') }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="$t('时长')" width="120">
        <template #default="{ row }">{{ formatDuration(row.duration) }}</template>
      </el-table-column>
      <el-table-column prop="call_id" :label="$t('通话ID')" width="190" />
      <el-table-column prop="call_date" :label="$t('通话时间')" width="170" />
      <el-table-column prop="created_at" :label="$t('提交时间')" width="170" />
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

.comment {
  display: -webkit-box;
  -webkit-line-clamp: 3;
  -webkit-box-orient: vertical;
  overflow: hidden;
  white-space: pre-wrap;
  word-break: break-word;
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
