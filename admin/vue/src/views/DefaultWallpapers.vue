<script setup>
import { computed, onBeforeUnmount, onMounted, reactive, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { Delete, Plus, Refresh } from '@element-plus/icons-vue'
import { apiError, wallpapersApi } from '../api'
import { t } from '../i18n'
import { can } from '../permissions'

const items = ref([])
const loading = ref(false)
const saving = ref(false)
const deletingId = ref(0)
const visible = ref(false)
const file = ref(null)
const uploadRef = ref()
const previews = reactive({})
const writable = computed(() => can('wallpapers', true))
const form = reactive(emptyForm())

function emptyForm() {
  return {
    slug: '',
    dark: false,
    pattern: false,
    blur: false,
    background_color: null,
    second_background_color: null,
    intensity: null,
    rotation: null,
  }
}

function resetForm() {
  Object.assign(form, emptyForm())
  file.value = null
  uploadRef.value?.clearFiles()
}

function revokePreviews() {
  for (const key of Object.keys(previews)) {
    URL.revokeObjectURL(previews[key])
    delete previews[key]
  }
}

async function load() {
  loading.value = true
  try {
    const { data } = await wallpapersApi.list()
    items.value = data.items || []
    revokePreviews()
    for (const item of items.value) {
      if (item.has_preview) {
        loadPreview(item.id)
      }
    }
  } catch (error) {
    ElMessage.error(apiError(error, t('加载默认壁纸失败')))
  } finally {
    loading.value = false
  }
}

async function loadPreview(id) {
  try {
    const { data } = await wallpapersApi.preview(id)
    if (previews[id]) {
      URL.revokeObjectURL(previews[id])
    }
    previews[id] = URL.createObjectURL(data)
  } catch {
    // preview is best-effort
  }
}

function openCreate() {
  resetForm()
  visible.value = true
}

function onFileChange(uploadFile) {
  file.value = uploadFile.raw || null
}

function onFileRemove() {
  file.value = null
}

function onExceed(files) {
  uploadRef.value?.clearFiles()
  const next = files?.[0]
  if (next) {
    uploadRef.value?.handleStart(next)
    file.value = next
  }
}

function beforeClose(done) {
  if (!saving.value) {
    done()
  }
}

async function submit() {
  if (saving.value) {
    return
  }
  if (!file.value) {
    ElMessage.warning(t('请选择壁纸图片'))
    return
  }
  saving.value = true
  try {
    const formData = new FormData()
    formData.append('file', file.value)
    if (form.slug.trim()) {
      formData.append('slug', form.slug.trim())
    }
    formData.append('dark', form.dark ? 'true' : 'false')
    formData.append('pattern', form.pattern ? 'true' : 'false')
    formData.append('blur', form.blur ? 'true' : 'false')
    if (form.background_color) {
      formData.append('background_color', form.background_color)
    }
    if (form.second_background_color) {
      formData.append('second_background_color', form.second_background_color)
    }
    if (form.intensity !== null && form.intensity !== undefined) {
      formData.append('intensity', String(form.intensity))
    }
    if (form.rotation !== null && form.rotation !== undefined) {
      formData.append('rotation', String(form.rotation))
    }
    await wallpapersApi.create(formData)
    visible.value = false
    ElMessage.success(t('默认壁纸已新增'))
    await load()
  } catch (error) {
    ElMessage.error(apiError(error, t('新增默认壁纸失败')))
  } finally {
    saving.value = false
  }
}

async function remove(row) {
  try {
    await ElMessageBox.confirm(
      t('确认删除默认壁纸「{id}」？所有用户将不再看到该壁纸。', { id: row.id }),
      t('删除默认壁纸'),
      { type: 'warning', confirmButtonText: t('确认删除'), cancelButtonText: t('取消') },
    )
  } catch {
    return
  }
  deletingId.value = row.id
  try {
    await wallpapersApi.remove(row.id)
    ElMessage.success(t('默认壁纸已删除'))
    await load()
  } catch (error) {
    ElMessage.error(apiError(error, t('删除默认壁纸失败')))
  } finally {
    deletingId.value = 0
  }
}

function formatSize(size) {
  if (!size) return '-'
  if (size >= 1024 * 1024) return `${(size / 1024 / 1024).toFixed(2)} MB`
  return `${(size / 1024).toFixed(1)} KB`
}

function formatColor(num) {
  if (num === null || num === undefined) return '-'
  return `#${Number(num).toString(16).padStart(6, '0')}`
}

onMounted(load)
onBeforeUnmount(revokePreviews)
</script>

<template>
  <div class="app-container">
    <el-row class="mb8" :gutter="10">
      <el-col :span="12">
        <el-button v-if="writable" type="primary" plain :icon="Plus" @click="openCreate">
          {{ $t('新增默认壁纸') }}
        </el-button>
      </el-col>
      <el-col :span="12" class="text-right">
        <el-button :icon="Refresh" :loading="loading" @click="load">
          {{ $t('刷新') }}
        </el-button>
      </el-col>
    </el-row>

    <el-table v-loading="loading" :data="items" stripe border>
      <el-table-column :label="$t('预览')" width="120">
        <template #default="{ row }">
          <el-image
            v-if="previews[row.id]"
            :src="previews[row.id]"
            fit="cover"
            class="preview"
            :preview-src-list="[previews[row.id]]"
            preview-teleported
          />
          <el-tag v-else-if="row.type === 'wallPaperNoFile'" size="small" type="info">
            {{ $t('渐变') }}
          </el-tag>
          <span v-else>-</span>
        </template>
      </el-table-column>
      <el-table-column prop="id" label="ID" min-width="190" />
      <el-table-column prop="slug" :label="$t('slug')" min-width="180" />
      <el-table-column :label="$t('类型')" width="110">
        <template #default="{ row }">
          {{ row.type }}
        </template>
      </el-table-column>
      <el-table-column :label="$t('属性')" width="170">
        <template #default="{ row }">
          <el-tag v-if="row.default" size="small" type="success">{{ $t('默认') }}</el-tag>
          <el-tag v-if="row.dark" size="small" type="info">{{ $t('夜间') }}</el-tag>
          <el-tag v-if="row.pattern" size="small">{{ $t('图案') }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="$t('文件')" min-width="180">
        <template #default="{ row }">
          <template v-if="row.mime_type">
            <div>{{ row.mime_type }}</div>
            <div class="sub">
              {{ row.width ? `${row.width}×${row.height}` : '' }} {{ formatSize(row.size) }}
            </div>
          </template>
          <template v-else-if="row.settings">
            <span class="sub">{{ formatColor(row.settings.background_color) }}</span>
          </template>
          <span v-else>-</span>
        </template>
      </el-table-column>
      <el-table-column v-if="writable" :label="$t('操作')" width="110" fixed="right">
        <template #default="{ row }">
          <el-button
            link
            type="danger"
            :icon="Delete"
            :loading="deletingId === row.id"
            @click="remove(row)"
          >
            {{ $t('删除') }}
          </el-button>
        </template>
      </el-table-column>
    </el-table>

    <el-dialog
      v-model="visible"
      :title="$t('新增默认壁纸')"
      width="600px"
      :close-on-click-modal="false"
      :before-close="beforeClose"
      @closed="resetForm"
    >
      <el-form :model="form" label-width="120px">
        <el-form-item :label="$t('壁纸图片')" required>
          <el-upload
            ref="uploadRef"
            drag
            :auto-upload="false"
            :limit="1"
            accept="image/jpeg,image/png"
            :on-change="onFileChange"
            :on-remove="onFileRemove"
            :on-exceed="onExceed"
          >
            <div class="upload-tip">
              {{ $t('拖拽或点击选择 JPG/PNG 图片（最大 32MB）') }}
            </div>
          </el-upload>
        </el-form-item>
        <el-form-item :label="$t('slug')">
          <el-input
            v-model="form.slug"
            :placeholder="$t('留空自动生成，仅支持字母、数字、_ 和 -')"
            maxlength="128"
          />
        </el-form-item>
        <el-form-item :label="$t('选项')">
          <el-switch v-model="form.dark" :active-text="$t('夜间壁纸')" />
          <el-switch
            v-model="form.pattern"
            :active-text="$t('图案壁纸')"
            style="margin-left: 20px"
          />
          <el-switch
            v-model="form.blur"
            :active-text="$t('模糊')"
            style="margin-left: 20px"
          />
        </el-form-item>
        <el-form-item :label="$t('背景颜色')">
          <el-color-picker v-model="form.background_color" />
        </el-form-item>
        <el-form-item :label="$t('第二背景色')">
          <el-color-picker v-model="form.second_background_color" />
        </el-form-item>
        <el-form-item :label="$t('强度')">
          <el-input-number v-model="form.intensity" :min="0" :max="100" :controls="false" />
          <span class="hint">{{ $t('0-100，可选') }}</span>
        </el-form-item>
        <el-form-item :label="$t('旋转')">
          <el-input-number v-model="form.rotation" :min="0" :max="360" :controls="false" />
          <span class="hint">{{ $t('0-360，可选') }}</span>
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button :disabled="saving" @click="visible = false">{{ $t('取消') }}</el-button>
        <el-button type="primary" :loading="saving" @click="submit">
          {{ $t('保存') }}
        </el-button>
      </template>
    </el-dialog>
  </div>
</template>

<style scoped>
.mb8 {
  margin-bottom: 8px;
}

.text-right {
  text-align: right;
}

.preview {
  width: 64px;
  height: 84px;
  border-radius: 6px;
  cursor: pointer;
}

.sub {
  font-size: 12px;
  color: var(--el-text-color-secondary);
}

.upload-tip {
  padding: 24px 0;
  color: var(--el-text-color-secondary);
  font-size: 13px;
}

.hint {
  margin-left: 12px;
  font-size: 12px;
  color: var(--el-text-color-secondary);
}
</style>
