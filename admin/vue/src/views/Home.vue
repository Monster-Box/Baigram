<script setup>
import { reactive, ref } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { apiError, authApi, clearToken } from '../api'
import { account, can, loadAccount, navigation } from '../permissions'
import { t } from '../i18n'

const router = useRouter()
const visible = ref(false)
const saving = ref(false)
const form = reactive({ old_password: '', new_password: '', confirmation: '' })
const twofa = reactive({
  visible: false,
  mode: 'bind',
  secret: '',
  uri: '',
  code: '',
  loading: false,
  saving: false,
})
const links = navigation.filter((item) => item.permission)

function reset() {
  Object.assign(form, { old_password: '', new_password: '', confirmation: '' })
}

function beforeClose(done) {
  if (!saving.value) {
    done()
  }
}

async function openTwofa() {
  twofa.code = ''
  twofa.secret = ''
  twofa.uri = ''
  twofa.mode = account.value?.totp_enabled ? 'disable' : 'bind'
  twofa.visible = true
  if (twofa.mode !== 'bind') {
    return
  }
  twofa.loading = true
  try {
    const { data } = await authApi.totpBegin()
    twofa.secret = data.secret || ''
    twofa.uri = data.uri || ''
  } catch (error) {
    twofa.visible = false
    ElMessage.error(apiError(error, t('生成两步验证密钥失败')))
  } finally {
    twofa.loading = false
  }
}

async function copySecret() {
  try {
    await navigator.clipboard.writeText(twofa.secret)
    ElMessage.success(t('密钥已复制'))
  } catch {
    ElMessage.warning(t('复制失败，请手动选择密钥文本'))
  }
}

async function confirmTwofa() {
  if (twofa.saving) {
    return
  }
  if (!/^\d{6}$/.test(twofa.code)) {
    ElMessage.warning(t('请输入 6 位动态验证码'))
    return
  }
  twofa.saving = true
  try {
    if (twofa.mode === 'bind') {
      await authApi.totpConfirm(twofa.code)
    } else {
      await authApi.totpDisable(twofa.code)
    }
    await loadAccount()
    twofa.visible = false
    ElMessage.success(
      twofa.mode === 'bind' ? t('Google 两步验证已开启') : t('两步验证已关闭'),
    )
  } catch (error) {
    ElMessage.error(apiError(error, t('操作失败')))
  } finally {
    twofa.saving = false
  }
}

function beforeTwofaClose(done) {
  if (!twofa.saving && !twofa.loading) {
    done()
  }
}

async function savePassword() {
  if (saving.value) {
    return
  }
  const length = new TextEncoder().encode(form.new_password).length
  if (!form.old_password || length < 8 || length > 72) {
    ElMessage.warning(t('请输入原密码，新密码长度需为 8–72 字节'))
    return
  }
  if (form.new_password !== form.confirmation) {
    ElMessage.warning(t('两次输入的新密码不一致'))
    return
  }
  saving.value = true
  try {
    await authApi.password({
      old_password: form.old_password,
      new_password: form.new_password,
    })
    clearToken()
    visible.value = false
    ElMessage.success(t('密码已修改，请重新登录'))
    await router.replace('/login')
  } catch (error) {
    ElMessage.error(apiError(error, t('修改密码失败')))
  } finally {
    saving.value = false
  }
}
</script>

<template>
  <div class="app-container">
    <el-card shadow="never">
      <template #header>
        {{ $t('welcome', { name: account?.username }) }}
      </template>
      <el-descriptions :column="1" border>
        <el-descriptions-item :label="$t('当前角色')">
          {{ account?.role === 'super' ? $t('管理员') : $t('普通用户') }}
        </el-descriptions-item>
        <el-descriptions-item :label="$t('账号安全')">
          <el-button link type="primary" @click="visible = true">
            {{ $t('修改自己的密码') }}
          </el-button>
        </el-descriptions-item>
        <el-descriptions-item :label="$t('两步验证')">
          <el-tag :type="account?.totp_enabled ? 'success' : 'info'">
            {{ account?.totp_enabled ? $t('已开启') : $t('未开启') }}
          </el-tag>
          <el-button class="ml10" link type="primary" @click="openTwofa">
            {{
              account?.totp_enabled ? $t('关闭两步验证') : $t('绑定 Google 身份验证器')
            }}
          </el-button>
        </el-descriptions-item>
        <el-descriptions-item :label="$t('快捷入口')">
          <template v-for="item in links" :key="item.path">
            <el-button
              v-if="can(item.permission)"
              class="mr10"
              link
              type="primary"
              @click="$router.push(item.path)"
            >
              {{ $t(item.title) }}
            </el-button>
          </template>
        </el-descriptions-item>
      </el-descriptions>
    </el-card>
    <el-dialog
      v-model="visible"
      :title="$t('修改自己的密码')"
      width="480px"
      :close-on-click-modal="false"
      :before-close="beforeClose"
      @closed="reset"
    >
      <el-form label-width="100px" @submit.prevent="savePassword">
        <el-form-item :label="$t('原密码')" required>
          <el-input
            v-model="form.old_password"
            type="password"
            show-password
            autocomplete="current-password"
          />
        </el-form-item>
        <el-form-item :label="$t('新密码')" required>
          <el-input
            v-model="form.new_password"
            type="password"
            show-password
            autocomplete="new-password"
          />
        </el-form-item>
        <el-form-item :label="$t('确认新密码')" required>
          <el-input
            v-model="form.confirmation"
            type="password"
            show-password
            autocomplete="new-password"
          />
        </el-form-item>
        <el-form-item>
          <el-button :disabled="saving" @click="visible = false">
            {{ $t('取消') }}
          </el-button>
          <el-button type="primary" native-type="submit" :loading="saving">
            {{ $t('保存') }}
          </el-button>
        </el-form-item>
      </el-form>
    </el-dialog>
    <el-dialog
      v-model="twofa.visible"
      :title="twofa.mode === 'bind' ? $t('绑定 Google 身份验证器') : $t('关闭两步验证')"
      width="520px"
      :close-on-click-modal="false"
      :before-close="beforeTwofaClose"
    >
      <div v-loading="twofa.loading">
        <template v-if="twofa.mode === 'bind'">
          <el-alert
            class="mb8"
            type="info"
            :closable="false"
            :title="$t('在 Google Authenticator / 1Password 等应用中添加以下密钥，然后输入应用显示的 6 位验证码完成绑定。')"
          />
          <el-form label-width="90px">
            <el-form-item :label="$t('密钥')">
              <el-input :model-value="twofa.secret" readonly />
            </el-form-item>
            <el-form-item>
              <el-button link type="primary" @click="copySecret">
                {{ $t('复制密钥') }}
              </el-button>
            </el-form-item>
            <el-form-item label="otpauth">
              <el-text class="twofa-uri" type="info">
                {{ twofa.uri }}
              </el-text>
            </el-form-item>
            <el-form-item :label="$t('验证码')">
              <el-input
                v-model="twofa.code"
                maxlength="6"
                :placeholder="$t('6 位动态验证码')"
                autocomplete="one-time-code"
              />
            </el-form-item>
          </el-form>
        </template>
        <template v-else>
          <el-alert
            class="mb8"
            type="warning"
            :closable="false"
            :title="$t('关闭后登录只需密码。请输入当前身份验证器上的 6 位验证码确认。')"
          />
          <el-form label-width="90px">
            <el-form-item :label="$t('验证码')">
              <el-input
                v-model="twofa.code"
                maxlength="6"
                :placeholder="$t('6 位动态验证码')"
                autocomplete="one-time-code"
              />
            </el-form-item>
          </el-form>
        </template>
      </div>
      <template #footer>
        <el-button :disabled="twofa.saving" @click="twofa.visible = false">
          {{ $t('取消') }}
        </el-button>
        <el-button
          type="primary"
          :loading="twofa.saving"
          :disabled="twofa.loading"
          @click="confirmTwofa"
        >
          {{ twofa.mode === 'bind' ? $t('完成绑定') : $t('确认关闭') }}
        </el-button>
      </template>
    </el-dialog>
  </div>
</template>

<style scoped>
.twofa-uri {
  word-break: break-all;
  font-size: 12px;
}
</style>
