<script setup>
import { onMounted, reactive, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { Delete, Edit, Plus, Refresh, Search } from '@element-plus/icons-vue'
import { apiError, appsApi } from '../api'
import { fmtTime, t } from '../i18n'

const loading = ref(false)
const saving = ref(false)
const busyId = ref(0)
const items = ref([])
const total = ref(0)
const query = reactive({ q: '', page: 1, limit: 20 })
const visible = ref(false)
const editingId = ref(0)
const formRef = ref()
const form = reactive(emptyForm())

const rules = {
  api_id: [{ validator: validateAPIID, trigger: 'blur' }],
  api_hash: [{ validator: validateAPIHash, trigger: 'blur' }],
}

function emptyForm() {
  return {
    api_id: 0,
    api_hash: '',
    title: '',
    short_name: '',
    platform: '',
    user_id: 0,
    description: '',
  }
}

function validateAPIID(rule, value, callback) {
  if (editingId.value && (!value || value <= 0)) {
    callback(new Error(t('编辑时必须填写 api_id')))
    return
  }
  callback()
}

function validateAPIHash(rule, value, callback) {
  const hash = (value || '').trim()
  if (hash && !/^[0-9a-fA-F]{32}$/.test(hash)) {
    callback(new Error(t('api_hash 必须是 32 位十六进制')))
    return
  }
  callback()
}

async function load() {
  loading.value = true
  try {
    const { data } = await appsApi.list({
      q: query.q.trim(),
      page: query.page,
      size: query.limit,
    })
    items.value = data.items || []
    total.value = data.total || 0
  } catch (error) {
    ElMessage.error(apiError(error, t('加载应用凭据失败')))
  } finally {
    loading.value = false
  }
}

function search() {
  query.page = 1
  load()
}

function open(row) {
  editingId.value = row?.api_id || 0
  Object.assign(form, emptyForm(), {
    api_id: row?.api_id || 0,
    api_hash: row?.api_hash || '',
    title: row?.title || '',
    short_name: row?.short_name || '',
    platform: row?.platform || '',
    user_id: row?.user_id || 0,
    description: row?.description || '',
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
    const payload = {
      original_id: editingId.value,
      api_id: Number(form.api_id) || 0,
      api_hash: form.api_hash.trim().toLowerCase(),
      title: form.title.trim(),
      short_name: form.short_name.trim(),
      platform: form.platform.trim(),
      user_id: Number(form.user_id) || 0,
      description: form.description.trim(),
    }
    const { data } = await appsApi.save(payload)
    visible.value = false
    ElMessage.success(
      t('应用已保存：api_id {id}', { id: data.api_id ?? payload.api_id }),
    )
    await load()
  } catch (error) {
    ElMessage.error(apiError(error, t('保存应用凭据失败')))
  } finally {
    saving.value = false
  }
}

async function remove(row) {
  try {
    await ElMessageBox.confirm(
      t('确认删除应用凭据「{id}」？使用该凭据的客户端将无法再登录。', {
        id: row.api_id,
      }),
      t('删除应用凭据'),
      {
        type: 'warning',
        confirmButtonText: t('确认删除'),
        cancelButtonText: t('取消'),
      },
    )
  } catch {
    return
  }
  busyId.value = row.api_id
  try {
    await appsApi.remove(row.api_id)
    ElMessage.success(t('应用凭据已删除'))
    if (items.value.length === 1 && query.page > 1) {
      query.page -= 1
    }
    await load()
  } catch (error) {
    ElMessage.error(apiError(error, t('删除应用凭据失败')))
  } finally {
    busyId.value = 0
  }
}

onMounted(load)
</script>

<template>
  <div class="app-container">
    <el-form :inline="true" :model="query" @submit.prevent="search">
      <el-form-item :label="$t('应用')">
        <el-input
          v-model="query.q"
          :placeholder="$t('搜索 api_id、用户 ID、标题或简称')"
          clearable
        />
      </el-form-item>
      <el-form-item>
        <el-button type="primary" :icon="Search" native-type="submit">
          {{ $t('搜索') }}
        </el-button>
      </el-form-item>
    </el-form>

    <el-row class="mb8" :gutter="10">
      <el-col :span="12">
        <el-button type="primary" plain :icon="Plus" @click="open()">
          {{ $t('新增应用') }}
        </el-button>
      </el-col>
      <el-col :span="12" class="text-right">
        <el-button :icon="Refresh" :loading="loading" @click="load">
          {{ $t('刷新') }}
        </el-button>
      </el-col>
    </el-row>

    <el-table v-loading="loading" :data="items" stripe border>
      <el-table-column prop="api_id" label="api_id" width="130" />
      <el-table-column label="api_hash" min-width="280">
        <template #default="{ row }">
          <code class="hash">{{ row.api_hash }}</code>
        </template>
      </el-table-column>
      <el-table-column prop="title" :label="$t('标题')" min-width="140" />
      <el-table-column prop="short_name" :label="$t('简称')" min-width="120" />
      <el-table-column prop="platform" :label="$t('平台')" width="110" />
      <el-table-column prop="user_id" :label="$t('用户 ID')" width="110" />
      <el-table-column :label="$t('创建时间')" width="180">
        <template #default="{ row }">
          {{ fmtTime(row.created_at) }}
        </template>
      </el-table-column>
      <el-table-column :label="$t('操作')" width="180" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" :icon="Edit" @click="open(row)">
            {{ $t('编辑') }}
          </el-button>
          <el-button
            link
            type="danger"
            :icon="Delete"
            :loading="busyId === row.api_id"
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
      :title="editingId ? $t('编辑应用凭据') : $t('新增应用凭据')"
      width="640px"
      :close-on-click-modal="false"
      :before-close="beforeClose"
      @closed="reset"
    >
      <el-form ref="formRef" :model="form" :rules="rules" label-width="100px">
        <el-form-item :label="$t('api_id')" prop="api_id">
          <el-input-number
            v-model="form.api_id"
            :min="0"
            :step="1"
            :controls="false"
            class="full"
            :placeholder="$t('留空自动生成')"
          />
        </el-form-item>
        <el-form-item :label="$t('api_hash')" prop="api_hash">
          <el-input
            v-model="form.api_hash"
            maxlength="32"
            :placeholder="$t('留空自动生成，32 位十六进制')"
          />
        </el-form-item>
        <el-form-item :label="$t('标题')">
          <el-input v-model="form.title" maxlength="128" />
        </el-form-item>
        <el-form-item :label="$t('简称')">
          <el-input v-model="form.short_name" maxlength="64" />
        </el-form-item>
        <el-form-item :label="$t('平台')">
          <el-input v-model="form.platform" maxlength="32" />
        </el-form-item>
        <el-form-item :label="$t('用户 ID')">
          <el-input-number
            v-model="form.user_id"
            :min="0"
            :step="1"
            :controls="false"
            class="full"
          />
        </el-form-item>
        <el-form-item :label="$t('说明')">
          <el-input v-model="form.description" type="textarea" :rows="3" maxlength="512" />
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
  </div>
</template>

<style scoped>
.hash {
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 12px;
  word-break: break-all;
}

.full {
  width: 100%;
}
</style>
