<script setup>
import { ref, reactive, computed, onMounted, onBeforeUnmount } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { User, Lock, Moon, Sunny } from '@element-plus/icons-vue'
import { authApi, setToken } from '../api'
import { t } from '../i18n'
import { isDark, toggleTheme } from '../theme'

const router = useRouter()

const formRef = ref()
const form = reactive({ username: '', password: '', captcha: '' })

const rules = computed(() => ({
  username: [
    { required: true, message: t('usernameRequired'), trigger: 'blur' },
  ],
  password: [
    { required: true, message: t('passwordRequired'), trigger: 'blur' },
  ],
  captcha: [{ required: true, message: t('captchaRequired'), trigger: 'blur' }],
}))

const loading = ref(false)
const captchaURL = ref('')
const captchaID = ref('')

const success = ref(false)
const successName = ref('')

const twoFAVisible = ref(false)
const twoFATicket = ref('')
const twoFACode = ref('')
const twoFALoading = ref(false)

async function refreshCaptcha() {
  try {
    const res = await authApi.captcha()
    captchaID.value = res.headers['captcha-id'] || ''
    if (captchaURL.value) URL.revokeObjectURL(captchaURL.value)
    captchaURL.value = URL.createObjectURL(res.data)
  } catch {
    captchaID.value = ''
    ElMessage.error(t('captchaFailed'))
  }
}

function finish(data) {
  setToken(data.token)
  successName.value = data.username || form.username
  success.value = true
  twoFAVisible.value = false
  //加载的时候留一个success page
  setTimeout(() => router.replace('/home'), 700)
}

async function submit() {
  if (!formRef.value || loading.value || success.value || twoFAVisible.value) {
    return
  }

  loading.value = true
  try {
    try {
      await formRef.value.validate()
    } catch {
      return
    }

    const { data } = await authApi.login({
      username: form.username,
      password: form.password,
      captcha_id: captchaID.value,
      captcha: form.captcha,
    })
    if (data.requires_2fa) {
      twoFATicket.value = data.ticket
      twoFACode.value = ''
      twoFAVisible.value = true
      return
    }
    finish(data)
  } catch (e) {
    ElMessage.error(e.response?.data?.error || t('loginFailed'))
    form.captcha = ''
    refreshCaptcha()
  } finally {
    loading.value = false
  }
}

async function submit2FA() {
  if (twoFALoading.value || success.value) {
    return
  }

  if (!/^\d{6}$/.test(twoFACode.value)) {
    ElMessage.warning(t('twoFAInvalid'))
    return
  }
  twoFALoading.value = true
  try {
    const { data } = await authApi.twofa({
      ticket: twoFATicket.value,
      code: twoFACode.value,
    })
    finish(data)
  } catch (e) {
    ElMessage.error(e.response?.data?.error || t('twoFAError'))
  } finally {
    twoFALoading.value = false
  }
}

onMounted(refreshCaptcha)
onBeforeUnmount(() => {
  if (captchaURL.value) URL.revokeObjectURL(captchaURL.value)
})
</script>

<template>
  <div class="login">
    <div class="login-tools">
      <el-button circle :title="t('switchTheme')" @click="toggleTheme">
        <el-icon><Sunny v-if="isDark" /><Moon v-else /></el-icon>
      </el-button>
    </div>

    <el-form
      v-if="!success"
      ref="formRef"
      class="login-form"
      :model="form"
      :rules="rules"
      @submit.prevent="submit"
    >
      <h3 class="login-title">{{ t('title') }}</h3>

      <el-form-item prop="username">
        <el-input
          v-model="form.username"
          size="large"
          :placeholder="t('usernamePlaceholder')"
          autocomplete="username"
        >
          <template #prefix
            ><el-icon><User /></el-icon
          ></template>
        </el-input>
      </el-form-item>

      <el-form-item prop="password">
        <el-input
          v-model="form.password"
          type="password"
          size="large"
          show-password
          :placeholder="t('passwordPlaceholder')"
          autocomplete="current-password"
        >
          <template #prefix
            ><el-icon><Lock /></el-icon
          ></template>
        </el-input>
      </el-form-item>

      <el-form-item prop="captcha">
        <div class="login-code">
          <el-input
            v-model="form.captcha"
            size="large"
            maxlength="4"
            :placeholder="t('captchaPlaceholder')"
            autocomplete="off"
          />
          <img
            v-if="captchaURL"
            :src="captchaURL"
            class="login-code-img"
            :alt="t('captcha')"
            :title="t('captcha')"
            @click="refreshCaptcha"
          />
          <span v-else class="login-code-loading">{{
            t('captchaLoading')
          }}</span>
        </div>
      </el-form-item>

      <el-form-item>
        <el-button
          type="primary"
          size="large"
          :loading="loading"
          native-type="submit"
          style="width: 100%"
        >
          {{ t('login') }}
        </el-button>
      </el-form-item>
    </el-form>

    <el-form v-else class="login-form">
      <el-result
        icon="success"
        :title="t('loginSuccess')"
        :sub-title="t('welcome', { name: successName })"
      />
    </el-form>

    <div class="login-footer">{{ t('copyright') }}</div>

    <el-dialog v-model="twoFAVisible" :title="t('twoFA')" width="360px">
      <el-form id="twofa-form" label-position="top" @submit.prevent="submit2FA">
        <el-form-item :label="t('twoFACode')">
          <el-input
            v-model="twoFACode"
            size="large"
            maxlength="6"
            :placeholder="t('twoFACodePlaceholder')"
          />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button
          type="primary"
          native-type="submit"
          form="twofa-form"
          :loading="twoFALoading"
        >
          {{ t('verify') }}
        </el-button>
      </template>
    </el-dialog>
  </div>
</template>

<style>
.login {
  position: fixed;
  inset: 0;
  background-image: url('../assets/login-background.jpg');
  background-size: cover;
  background-position: center;
  background-repeat: no-repeat;
}

html.dark .login {
  background-image:
    linear-gradient(rgba(0, 0, 0, 0.62), rgba(0, 0, 0, 0.62)),
    url('../assets/login-background.jpg');
}

.login-form {
  position: relative;
  top: 15vh;
  width: 400px;
  margin: 0 auto;
  padding: 25px 25px 5px;
  border-radius: 10px;
  background: #fff;
  box-shadow: 0 0 20px rgba(0, 0, 0, 0.15);
}

html.dark .login-form {
  background: #141414;
  box-shadow: 0 0 20px rgba(0, 0, 0, 0.6);
}

.login-title {
  margin: 0 auto 30px;
  text-align: center;
  font-size: 22px;
  font-weight: 600;
  color: #707070;
}

html.dark .login-title {
  color: #e5e5e5;
}

.login-code {
  display: flex;
  align-items: center;
  gap: 10px;
  width: 100%;
}

.login-code .el-input {
  flex: 1;
}

.login-code-img {
  width: 120px;
  height: 40px;
  display: block;
  flex: none;
  cursor: pointer;
  border-radius: 4px;
  object-fit: cover;
}

.login-code-loading {
  width: 120px;
  height: 40px;
  display: flex;
  align-items: center;
  justify-content: center;
  flex: none;
  font-size: 12px;
  color: #909399;
  background: #f5f7fa;
  border-radius: 4px;
}

html.dark .login-code-loading {
  background: #1d1e1f;
}

.login-tools {
  position: fixed;
  top: 16px;
  right: 20px;
  z-index: 10;
  display: flex;
  gap: 8px;
}

.login-footer {
  position: fixed;
  left: 0;
  right: 0;
  bottom: 0;
  padding: 12px;
  text-align: center;
  font-size: 12px;
  color: #fff;
  text-shadow: 0 1px 3px rgba(0, 0, 0, 0.45);
}

@media (max-width: 480px) {
  .login-form {
    width: calc(100% - 40px);
  }
}
</style>
