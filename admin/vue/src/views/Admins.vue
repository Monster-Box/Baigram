<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import {
  Delete,
  Edit,
  Key,
  Plus,
  Refresh,
  Search,
} from '@element-plus/icons-vue'
import { adminsApi, apiError, clearToken } from '../api'
import { account, loadAccount } from '../permissions'
import { fmtTime, t } from '../i18n'

const router = useRouter()
const loading = ref(false)
const saving = ref(false)
const busyId = ref(0)
const items = ref([])
const modules = ref([])
const total = ref(0)
const query = reactive({ q: '', role: '', page: 1, limit: 20 })
const visible = ref(false)
const editingId = ref(0)
const formRef = ref()
const form = reactive(emptyForm())
const credential = reactive({ visible: false, username: '', password: '' })
const isSelf = computed(() => editingId.value === account.value?.id)
const rules = {
  username: [
    { required: true, message: t('请输入账号'), trigger: 'blur' },
    {
      pattern: /^[A-Za-z0-9_.@-]{3,64}$/,
      message: t('3–64 位字母、数字或 _ . @ -'),
      trigger: 'blur',
    },
  ],
  password: [{ validator: validatePassword, trigger: 'blur' }],
}

function emptyForm() {
  return {
    username: '',
    password: '',
    role: 'admin',
    disabled: false,
    permissions: Object.fromEntries(
      modules.value.map((module) => [
        module.key,
        { read: false, write: false },
      ]),
    ),
  }
}

function validatePassword(rule, value, callback) {
  const length = new TextEncoder().encode(value || '').length
  if (value && (length < 8 || length > 72)) {
    callback(new Error(t('密码长度必须为 8–72 字节')))
    return
  }
  callback()
}

async function load() {
  loading.value = true
  try {
    const { data } = await adminsApi.list({
      q: query.q.trim(),
      role: query.role,
      page: query.page,
      size: query.limit,
    })
    items.value = data.items || []
    total.value = data.total || 0
  } catch (error) {
    ElMessage.error(apiError(error, t('加载后台账号失败')))
  } finally {
    loading.value = false
  }
}

function search() {
  query.page = 1
  load()
}

function open(row) {
  editingId.value = row?.id || 0
  let grants = {}
  if (row) {
    grants =
      typeof row.permissions === 'string'
        ? JSON.parse(row.permissions || '{}')
        : row.permissions || {}
  }
  const permissions = {}
  for (const module of modules.value) {
    const grant = grants?.[module.key]
    permissions[module.key] = {
      read: Boolean(grant?.read),
      write: Boolean(grant?.read && grant?.write),
    }
  }
  Object.assign(form, emptyForm(), {
    username: row?.username || '',
    role: row?.role || 'admin',
    disabled: Boolean(row?.disabled),
    permissions,
  })
  visible.value = true
}

function reset() {
  editingId.value = 0
  Object.assign(form, emptyForm())
  formRef.value?.clearValidate()
}

function beforeClose(done) {
  if (!saving.value) {
    done()
  }
}

function setRead(module, checked) {
  if (!checked) {
    form.permissions[module].write = false
  }
}

function showCredential(username, password) {
  credential.username = username
  credential.password = password
  credential.visible = true
}

async function save() {
  if (saving.value) {
    return
  }
  saving.value = true
  try {
    const valid = await formRef.value.validate().catch(() => false)
    if (!valid) {
      return
    }
    const payload = { ...form, username: form.username.trim() }
    const selfPasswordChanged = isSelf.value && Boolean(form.password)
    const { data } = editingId.value
      ? await adminsApi.update(editingId.value, payload)
      : await adminsApi.create(payload)
    visible.value = false
    ElMessage.success(t('账号已保存'))
    if (data.initial_password) {
      showCredential(payload.username, data.initial_password)
    }
    if (selfPasswordChanged) {
      clearToken()
      await router.replace('/login')
      return
    }
    await loadAccount()
    await load()
  } catch (error) {
    ElMessage.error(apiError(error, t('保存后台账号失败')))
  } finally {
    saving.value = false
  }
}

async function resetPassword(row) {
  try {
    await ElMessageBox.confirm(
      t(
        '为账号「{name}」生成新密码？该账号当前登录会话将失效，已绑定的两步验证保持不变。',
        { name: row.username },
      ),
      t('重置密码'),
      {
        type: 'warning',
        confirmButtonText: t('确认重置'),
        cancelButtonText: t('取消'),
      },
    )
  } catch {
    return
  }
  busyId.value = row.id
  try {
    const { data } = await adminsApi.update(row.id, { reset_pw: true })
    showCredential(row.username, data.initial_password)
  } catch (error) {
    ElMessage.error(apiError(error, t('重置密码失败')))
  } finally {
    busyId.value = 0
  }
}

async function remove(row) {
  try {
    await ElMessageBox.confirm(
      t('确认删除后台账号「{name}」？该账号将无法继续访问后台。', {
        name: row.username,
      }),
      t('删除账号'),
      {
        type: 'warning',
        confirmButtonText: t('确认删除'),
        cancelButtonText: t('取消'),
      },
    )
  } catch {
    return
  }
  busyId.value = row.id
  try {
    await adminsApi.remove(row.id)
    ElMessage.success(t('账号已删除'))
    if (items.value.length === 1 && query.page > 1) {
      query.page -= 1
    }
    await load()
  } catch (error) {
    ElMessage.error(apiError(error, t('删除账号失败')))
  } finally {
    busyId.value = 0
  }
}

onMounted(async () => {
  try {
    const { data } = await adminsApi.permissions()
    modules.value = data.items || []
    await load()
  } catch (error) {
    ElMessage.error(apiError(error, t('加载权限配置失败')))
  }
})
</script>

<template>
  <div class="app-container">
    <el-form :inline="true" :model="query" @submit.prevent="search">
      <el-form-item :label="$t('账号')">
        <el-input v-model="query.q" :placeholder="$t('搜索账号')" clearable />
      </el-form-item>
      <el-form-item :label="$t('角色')">
        <el-select v-model="query.role" class="role-select" clearable>
          <el-option :label="$t('管理员')" value="super" />
          <el-option :label="$t('普通用户')" value="admin" />
        </el-select>
      </el-form-item>
      <el-form-item>
        <el-button type="primary" :icon="Search" native-type="submit">
          {{ $t('搜索') }}
        </el-button>
      </el-form-item>
    </el-form>

    <el-row class="mb8" :gutter="10">
      <el-col :span="12">
        <el-button
          type="primary"
          plain
          :icon="Plus"
          @click="open()"
        >
          {{ $t('新增账号') }}
        </el-button>
      </el-col>
      <el-col :span="12" class="text-right">
        <el-button :icon="Refresh" :loading="loading" @click="load">
          {{ $t('刷新') }}
        </el-button>
      </el-col>
    </el-row>

    <el-table v-loading="loading" :data="items" stripe border>
      <el-table-column prop="id" label="ID" width="80" />
      <el-table-column prop="username" :label="$t('账号')" min-width="160" />
      <el-table-column :label="$t('角色')" width="120">
        <template #default="{ row }">
          <el-tag :type="row.role === 'super' ? 'danger' : 'info'">
            {{ row.role === 'super' ? $t('管理员') : $t('普通用户') }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="$t('状态')" width="90">
        <template #default="{ row }">
          <el-tag :type="row.disabled ? 'danger' : 'success'">
            {{ row.disabled ? $t('已禁用') : $t('正常') }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="$t('两步验证')" width="110">
        <template #default="{ row }">
          {{ row.totp_enabled ? $t('已绑定') : $t('未绑定') }}
        </template>
      </el-table-column>
      <el-table-column :label="$t('创建时间')" width="180">
        <template #default="{ row }">
          {{ fmtTime(row.created_at) }}
        </template>
      </el-table-column>
      <el-table-column :label="$t('操作')" width="290" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" :icon="Edit" @click="open(row)">
            {{ $t('编辑') }}
          </el-button>
          <el-button
            v-if="row.id !== account?.id"
            link
            type="warning"
            :icon="Key"
            :loading="busyId === row.id"
            @click="resetPassword(row)"
          >
            {{ $t('重置密码') }}
          </el-button>
          <el-button
            v-if="row.id !== account?.id"
            link
            type="danger"
            :icon="Delete"
            :loading="busyId === row.id"
            @click="remove(row)"
          >
            {{ $t('删除') }}
          </el-button>
        </template>
      </el-table-column>
    </el-table>

    <el-row class="mt20" justify="end">
      <el-pagination
        v-model:current-page="query.page"
        v-model:page-size="query.limit"
        :total="total"
        :page-sizes="[20, 50, 100]"
        layout="total, sizes, prev, pager, next, jumper"
        background
        @change="load"
      />
    </el-row>

    <el-dialog
      v-model="visible"
      :title="editingId ? $t('编辑后台账号') : $t('新增后台账号')"
      width="720px"
      :close-on-click-modal="false"
      :before-close="beforeClose"
      @closed="reset"
    >
      <el-form ref="formRef" :model="form" :rules="rules" label-width="90px">
        <el-form-item :label="$t('账号')" prop="username">
          <el-input v-model="form.username" maxlength="64" autocomplete="off" />
        </el-form-item>
        <el-form-item :label="$t('密码')" prop="password">
          <el-input
            v-model="form.password"
            type="password"
            show-password
            autocomplete="new-password"
            :placeholder="
              editingId
                ? $t('留空保持原密码')
                : $t('留空生成随机初始密码，保存后仅显示一次')
            "
          />
        </el-form-item>
        <el-form-item :label="$t('角色')">
          <el-radio-group v-model="form.role" :disabled="isSelf">
            <el-radio value="super">{{ $t('管理员') }}</el-radio>
            <el-radio value="admin">{{ $t('普通用户') }}</el-radio>
          </el-radio-group>
        </el-form-item>
        <el-form-item :label="$t('状态')">
          <el-switch
            v-model="form.disabled"
            :active-value="false"
            :inactive-value="true"
            :active-text="$t('启用')"
            :inactive-text="$t('禁用')"
            :disabled="isSelf"
          />
        </el-form-item>
        <el-form-item :label="$t('使用权限')">
          <el-alert
            v-if="form.role === 'super'"
            :title="$t('管理员拥有全部权限，并可管理其他后台账号。')"
            type="warning"
            :closable="false"
          />
          <el-alert
            v-else-if="!modules.length"
            :title="$t('当前版本暂无可分配的功能权限；普通账号登录后仅能访问首页和账号安全设置。')"
            type="info"
            :closable="false"
          />
          <el-table
            v-else
            v-loading="false"
            :data="modules"
            stripe
            border
            max-height="340"
          >
            <el-table-column :label="$t('菜单 / 功能')" min-width="170">
              <template #default="{ row }">{{ $t(row.label) }}</template>
            </el-table-column>
            <el-table-column :label="$t('允许查看')" width="120" align="center">
              <template #default="{ row }">
                <el-checkbox
                  v-model="form.permissions[row.key].read"
                  :aria-label="$t(row.label) + ' ' + $t('允许查看')"
                  @change="setRead(row.key, $event)"
                />
              </template>
            </el-table-column>
            <el-table-column :label="$t('允许操作')" width="120" align="center">
              <template #default="{ row }">
                <el-checkbox
                  v-model="form.permissions[row.key].write"
                  :disabled="!form.permissions[row.key].read"
                  :aria-label="$t(row.label) + ' ' + $t('允许操作')"
                />
              </template>
            </el-table-column>
          </el-table>
        </el-form-item>
        <el-form-item v-if="form.role !== 'super' && modules.length">
          <el-text type="info">
            {{ $t('查看权限控制菜单和读取；操作权限控制新增、编辑、删除等写入。普通用户不能管理后台账号。') }}
          </el-text>
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button :disabled="saving" @click="visible = false">
          {{ $t('取消') }}
        </el-button>
        <el-button type="primary" :loading="saving" @click="save">
          {{ $t('保存') }}
        </el-button>
      </template>
    </el-dialog>

    <el-dialog
      v-model="credential.visible"
      :title="$t('请保存初始密码')"
      width="480px"
      :close-on-click-modal="false"
      @closed="credential.password = ''"
    >
      <el-alert
        :title="$t('随机密码仅在此显示，请安全保存后交给账号使用者。')"
        type="warning"
        :closable="false"
        class="mb8"
      />
      <el-form label-width="70px">
        <el-form-item :label="$t('账号')">
          <el-input :model-value="credential.username" readonly />
        </el-form-item>
        <el-form-item :label="$t('密码')">
          <el-input :model-value="credential.password" readonly />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button type="primary" @click="credential.visible = false">
          {{ $t('已保存') }}
        </el-button>
      </template>
    </el-dialog>
  </div>
</template>

<style scoped>
.role-select {
  width: 150px;
}
</style>
