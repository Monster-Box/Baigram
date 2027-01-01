<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { Refresh } from '@element-plus/icons-vue'
import { apiError, otpWebhookApi } from '../api'
import { can } from '../permissions'

const loading = ref(false)
const saving = ref(false)
const saved = ref(null)
const writable = computed(() => can('otp_webhook', true))
const form = reactive({
  enabled: false, url: '', timeout_seconds: 5, secret: '', clear_secret: false,
})

function populate(data) {
  saved.value = data
  Object.assign(form, {
    enabled: data.enabled,
    url: data.url,
    timeout_seconds: data.timeout_seconds,
    secret: '',
    clear_secret: false,
  })
}

async function load() {
  if (saving.value || loading.value) return
  loading.value = true
  try {
    const { data } = await otpWebhookApi.get()
    populate(data)
  } catch (error) {
    ElMessage.error(apiError(error, '读取配置失败'))
  } finally {
    loading.value = false
  }
}

async function save() {
  if (!writable.value || !saved.value || saving.value || loading.value) return
  const url = form.url.trim()
  if ((url || form.enabled) && (!/^https:\/\//i.test(url) || /[?#\s]/.test(url))) {
    ElMessage.warning('请填写不含查询参数和片段的公网 HTTPS 地址')
    return
  }
  if (!Number.isInteger(form.timeout_seconds) || form.timeout_seconds < 1 || form.timeout_seconds > 60) {
    ElMessage.warning('超时时间须为 1 到 60 秒的整数')
    return
  }
  const warnings = []
  if (form.enabled && (!saved.value.enabled || url !== saved.value.url)) {
    warnings.push('新的邮箱验证码和收件地址将发送至 ' + url + '，请确认该服务由可信方管理。')
  }
  if (!form.enabled && saved.value.enabled) {
    warnings.push('停用后将使用已配置的 SMTP。没有 SMTP 时，邮箱验证码将无法投递。')
  }
  if (form.clear_secret) warnings.push('已保存的签名密钥将被清除，无法恢复。')
  if (warnings.length) {
    try {
      await ElMessageBox.confirm(warnings.join(' '), '确认修改验证码投递', {
        type: 'warning', confirmButtonText: '确认保存', cancelButtonText: '取消',
      })
    } catch {
      return
    }
  }
  saving.value = true
  try {
    const { data } = await otpWebhookApi.update({ ...form, url, revision: saved.value.revision })
    populate(data)
    ElMessage.success('已保存，新投递立即生效')
  } catch (error) {
    ElMessage.error(apiError(error, '保存配置失败'))
  } finally {
    form.secret = ''
    saving.value = false
  }
}

onMounted(load)
</script>

<template>
  <div class="app-container">
    <el-card v-loading="loading" shadow="never">
      <template #header>
        {{ $t('邮箱验证码投递') }}
        <el-tag v-if="saved" class="ml10" :type="saved.enabled ? 'success' : 'info'">
          {{ saved.enabled ? $t('Webhook 已启用') : $t('Webhook 已停用') }}
        </el-tag>
        <el-button class="ml10" link type="primary" :icon="Refresh" :disabled="saving || loading" @click="load">
          {{ $t('重新加载') }}
        </el-button>
      </template>
      <template v-if="saved">
        <el-alert
          :title="writable ? $t('配置影响登录、换绑和两步验证邮件。保存后，新投递立即生效。') : $t('当前账号只有查看权限。')"
          type="info"
          show-icon
          :closable="false"
        />
        <el-form
          class="mt20"
          label-width="110px"
          :model="form"
          :disabled="!writable || saving || loading"
          @submit.prevent="save"
        >
          <el-form-item :label="$t('启用 Webhook')">
            <el-switch v-model="form.enabled" />
            <el-text class="ml10" type="info">
              {{ $t('停用后使用 SMTP。未配置 SMTP 时，邮箱验证码无法投递。') }}
            </el-text>
          </el-form-item>
          <el-form-item :label="$t('接收地址')" :required="form.enabled">
            <el-input v-model="form.url" maxlength="2048" placeholder="https://mail.example.com/otp" autocomplete="off" />
            <el-text type="info">
              {{ $t('仅支持公网 HTTPS 地址。有查看权限的管理员可见，请勿加入凭据、查询参数或片段。') }}
            </el-text>
          </el-form-item>
          <el-form-item :label="$t('请求超时')">
            <el-input-number v-model="form.timeout_seconds" :min="1" :max="60" :precision="0" controls-position="right" />
            <span class="ml10">{{ $t('秒') }}</span>
          </el-form-item>
          <el-form-item :label="$t('签名密钥')">
            <el-tag :type="saved.secret_configured ? 'success' : 'warning'">
              {{ saved.secret_configured ? $t('已配置') : $t('未配置') }}
            </el-tag>
            <el-checkbox
              v-if="writable && saved.secret_configured"
              v-model="form.clear_secret"
              class="ml10"
              @change="form.secret = ''"
            >
              {{ $t('清除已保存的密钥') }}
            </el-checkbox>
            <el-input
              v-if="writable"
              v-model="form.secret"
              type="password"
              autocomplete="new-password"
              :disabled="form.clear_secret || saving || loading"
              maxlength="512"
              :placeholder="saved.secret_configured ? $t('留空保留原密钥，输入新值可替换') : $t('可选，用于 HMAC-SHA256 请求签名')"
            />
            <el-text v-if="form.enabled && (form.clear_secret || (!saved.secret_configured && !form.secret))" type="warning">
              {{ $t('未配置密钥时，Webhook 请求不会附带签名。') }}
            </el-text>
          </el-form-item>
          <el-form-item v-if="writable">
            <el-button type="primary" native-type="submit" :loading="saving">{{ $t('保存配置') }}</el-button>
          </el-form-item>
        </el-form>
      </template>
      <el-empty v-else-if="!loading" :description="$t('暂时无法读取配置，请重新加载')" />
    </el-card>
  </div>
</template>
