import { ref } from 'vue'
import { authApi, getToken } from './api'

export const account = ref(null)

export const navigation = [
  { path: '/home', title: '首页', icon: 'House' },
  {
    path: '/users',
    title: '用户与设备',
    icon: 'User',
    permission: 'users',
  },
  {
    path: '/calls',
    title: '通话评价',
    icon: 'Phone',
    permission: 'calls',
  },
  {
    path: '/auth-reports',
    title: '验证码上报',
    icon: 'Bell',
    permission: 'auth_reports',
  },
  {
    path: '/otp-webhook',
    title: 'Webhook',
    icon: 'Message',
    permission: 'otp_webhook',
  },
  {
    path: '/wallpapers',
    title: '默认壁纸',
    icon: 'Picture',
    permission: 'wallpapers',
  },
  {
    path: '/admins',
    title: '后台账号',
    icon: 'Setting',
    permission: 'admins',
  },
  {
    path: '/apps',
    title: '应用凭据',
    icon: 'Key',
    permission: 'apps',
  },
]

export function can(module, write = false) {
  if (!account.value) {
    return false
  }
  if (account.value.role === 'super') {
    return true
  }
  if (module === 'admins') {
    return false
  }
  const grant = account.value.permissions[module]
  return Boolean(grant?.read && (!write || grant.write))
}

export function canVisit(path) {
  const item = navigation.find((entry) => entry.path === path)
  return Boolean(item && (!item.permission || can(item.permission)))
}

export async function loadAccount() {
  if (!getToken()) {
    account.value = null
    return null
  }
  const { data } = await authApi.me()
  const permissions =
    typeof data.permissions === 'string'
      ? JSON.parse(data.permissions || '{}')
      : data.permissions || {}
  account.value = { ...data, permissions: permissions || {} }
  return account.value
}
