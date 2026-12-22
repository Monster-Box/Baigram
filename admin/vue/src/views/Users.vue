<script setup>
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { Refresh, Search } from '@element-plus/icons-vue'
import { apiError, usersApi } from '../api'
import { t } from '../i18n'
import { can } from '../permissions'

const loading = ref(false)
const q = ref('')
const searchedQ = ref('')
const users = ref([])
const page = ref(0)
const pageSize = 50
const hasMore = ref(false)
const drawer = ref(false)
const detail = ref(null)
const detailLoading = ref(false)
const auths = ref([])
const busy = ref(false)
let detailSeq = 0
let listSeq = 0

const writable = computed(() => can('users', true))
const hasNext = computed(() => hasMore.value)
const emptyText = computed(() =>
  searchedQ.value ? t('没有匹配的用户') : t('请输入 ID / 用户名 / 名字 / 姓氏 / 手机号 搜索用户'),
)
const drawerSize = ref(window.innerWidth < 768 ? '100%' : '70%')

function syncDrawerSize() {
  drawerSize.value = window.innerWidth < 768 ? '100%' : '70%'
}

async function loadUsers(targetPage = page.value) {
  if (!searchedQ.value) {
    listSeq++
    loading.value = false
    users.value = []
    hasMore.value = false
    page.value = 0
    return
  }
  const seq = ++listSeq
  loading.value = true
  try {
    const { data } = await usersApi.list({
      q: searchedQ.value,
      limit: pageSize,
      offset: targetPage * pageSize,
    })
    if (seq !== listSeq) {
      return
    }
    users.value = data.items || []
    hasMore.value = Boolean(data.has_more)
    page.value = targetPage
  } catch (error) {
    if (seq === listSeq) {
      ElMessage.error(apiError(error, t('用户查询失败')))
    }
  } finally {
    if (seq === listSeq) {
      loading.value = false
    }
  }
}

function search() {
  searchedQ.value = q.value.trim()
  loadUsers(0)
}

function prevPage() {
  if (loading.value || page.value === 0) {
    return
  }
  loadUsers(page.value - 1)
}

function nextPage() {
  if (loading.value || !hasNext.value) {
    return
  }
  loadUsers(page.value + 1)
}

async function openUser(row) {
  const seq = ++detailSeq
  drawer.value = true
  detail.value = row
  auths.value = []
  detailLoading.value = true
  try {
    const { data } = await usersApi.detail(row.id)
    if (seq !== detailSeq) {
      return
    }
    detail.value = data.user
    auths.value = data.authorizations || []
  } catch (error) {
    if (seq === detailSeq) {
      ElMessage.error(apiError(error, t('设备读取失败')))
    }
  } finally {
    if (seq === detailSeq) {
      detailLoading.value = false
    }
  }
}

async function setPremium(value) {
  if (busy.value || !detail.value) {
    return
  }
  busy.value = true
  try {
    await usersApi.setPremium(detail.value.id, value)
    detail.value = { ...detail.value, premium: value }
    ElMessage.success(t('已更新'))
  } catch (error) {
    ElMessage.error(apiError(error, t('更新失败')))
  } finally {
    busy.value = false
  }
}

async function revokeOne(row) {
  if (busy.value) {
    return
  }
  try {
    await ElMessageBox.confirm(
      t('确认踢掉设备 {device} / {ip}？', {
        device: row.device_model || 'Unknown',
        ip: row.ip || 'Unknown',
      }),
      t('踢出设备'),
      { type: 'warning' },
    )
  } catch {
    return
  }
  busy.value = true
  try {
    await usersApi.revoke(detail.value.id, {
      hash: row.hash,
      command_id: crypto.randomUUID(),
    })
    ElMessage.success(t('已踢出'))
    await openUser(detail.value)
  } catch (error) {
    ElMessage.error(apiError(error, t('撤销失败')))
  } finally {
    busy.value = false
  }
}

async function revokeOthers(keep) {
  if (busy.value) {
    return
  }
  const payload = keep ? { all: true, keep_hash: keep.hash } : { all: true }
  busy.value = true
  let count = 0
  let truncated = false
  try {
    const { data } = await usersApi.revoke(detail.value.id, { ...payload, dry_run: true })
    count = data.count || 0
    truncated = Boolean(data.truncated)
  } catch (error) {
    busy.value = false
    ElMessage.error(apiError(error, t('撤销失败')))
    return
  }

  const title = keep ? t('踢出其他设备') : t('踢出全部设备')
  const body = keep
    ? t('确认踢掉除保留设备外的 {count} 台设备？', { count })
    : t('确认踢掉该用户的全部 {count} 台设备？', { count })
  try {
    await ElMessageBox.confirm(truncated ? `${body}\n${t('设备过多，列表已截断')}` : body, title, {
      type: 'warning',
    })
  } catch {
    busy.value = false
    return
  }

  try {
    await usersApi.revoke(detail.value.id, { ...payload, command_id: crypto.randomUUID() })
    ElMessage.success(t('已踢出'))
    await openUser(detail.value)
  } catch (error) {
    ElMessage.error(apiError(error, t('撤销失败')))
  } finally {
    busy.value = false
  }
}

onMounted(() => {
  syncDrawerSize()
  window.addEventListener('resize', syncDrawerSize)
})

onBeforeUnmount(() => {
  window.removeEventListener('resize', syncDrawerSize)
})
</script>

<template>
  <div class="app-container">
    <el-form :inline="true" @submit.prevent="search">
      <el-form-item :label="$t('用户')">
        <el-input
          v-model="q"
          :placeholder="$t('ID / 用户名 / 名字 / 姓氏 / 手机号')"
          clearable
          style="max-width: 320px"
        />
      </el-form-item>
      <el-form-item>
        <el-button type="primary" :icon="Search" native-type="submit">
          {{ $t('搜索') }}
        </el-button>
        <el-button :icon="Refresh" :loading="loading" @click="loadUsers()">
          {{ $t('刷新') }}
        </el-button>
      </el-form-item>
    </el-form>

    <el-table
      v-loading="loading"
      :data="users"
      :empty-text="emptyText"
      stripe
      border
      @row-click="openUser"
    >
      <el-table-column prop="id" label="ID" width="100" />
      <el-table-column prop="phone" :label="$t('手机号')" width="160" />
      <el-table-column prop="username" :label="$t('用户名')" width="160" />
      <el-table-column prop="first_name" :label="$t('名字')" min-width="120" />
      <el-table-column prop="last_name" :label="$t('姓氏')" min-width="120" />
      <el-table-column prop="created_at" :label="$t('注册时间')" width="180" />
    </el-table>

    <div v-if="searchedQ" class="pager">
      <el-button size="small" :disabled="loading || page === 0" @click="prevPage">
        {{ $t('上一页') }}
      </el-button>
      <span class="pager-text">{{ $t('第 {n} 页', { n: page + 1 }) }}</span>
      <el-button size="small" :disabled="loading || !hasNext" @click="nextPage">
        {{ $t('下一页') }}
      </el-button>
    </div>

    <el-drawer
      v-model="drawer"
      :size="drawerSize"
      :title="detail ? $t('用户 {id}', { id: detail.id }) : $t('用户详情')"
    >
      <div v-loading="detailLoading">
        <div v-if="detail" class="user-meta">
          <p><b>{{ $t('手机号') }}：</b>{{ detail.phone }}</p>
          <p><b>{{ $t('用户名') }}：</b>{{ detail.username || '-' }}</p>
          <p>
            <b>{{ $t('名字') }}：</b>{{ detail.first_name }}
            {{ detail.last_name }}
          </p>
          <p>
            <b>{{ $t('高级会员') }}：</b>
            <el-tag :type="detail.premium ? 'success' : 'info'" size="small">
              {{ detail.premium ? $t('是') : $t('否') }}
            </el-tag>
            <el-switch
              v-if="writable"
              :model-value="detail.premium"
              :loading="busy"
              style="margin-left: 12px"
              @change="setPremium"
            />
          </p>
          <p><b>{{ $t('注册时间') }}：</b>{{ detail.created_at }}</p>
        </div>

        <div v-if="writable" class="actions">
          <el-button type="danger" :loading="busy" @click="revokeOthers(null)">
            {{ $t('踢出全部设备') }}
          </el-button>
        </div>

        <el-table :data="auths" border stripe>
          <el-table-column :label="$t('设备')" min-width="180">
            <template #default="{ row }">
              {{ row.device_model || 'Unknown' }}
              <el-tag v-if="row.password_pending" size="small" type="warning">
                {{ $t('待验证') }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column prop="platform" :label="$t('平台')" width="110" />
          <el-table-column prop="system_version" :label="$t('系统')" width="130" />
          <el-table-column prop="app_version" :label="$t('版本')" width="110" />
          <el-table-column prop="ip" :label="$t('IP')" width="150" />
          <el-table-column prop="active_at" :label="$t('最近活跃')" width="170" />
          <el-table-column prop="created_at" :label="$t('登录时间')" width="170" />
          <el-table-column v-if="writable" :label="$t('操作')" width="190" fixed="right">
            <template #default="{ row }">
              <el-button size="small" :disabled="busy" @click="revokeOthers(row)">
                {{ $t('保留此台') }}
              </el-button>
              <el-button size="small" type="danger" :disabled="busy" @click="revokeOne(row)">
                {{ $t('踢出') }}
              </el-button>
            </template>
          </el-table-column>
        </el-table>
      </div>
    </el-drawer>
  </div>
</template>

<style scoped>
.user-meta p {
  margin: 4px 0;
}

.actions {
  margin: 16px 0;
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
