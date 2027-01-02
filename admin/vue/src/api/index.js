import axios from 'axios'

const http = axios.create({
  baseURL: '/admin/api/v1',
  timeout: 15000,
})

const TOKEN_KEY = 'baigram_admin_token'

export function getToken() {
  return localStorage.getItem(TOKEN_KEY)
}

export function setToken(token) {
  localStorage.setItem(TOKEN_KEY, token)
}

export function clearToken() {
  localStorage.removeItem(TOKEN_KEY)
}

http.interceptors.request.use((config) => {
  const tok = getToken()
  if (tok) config.headers.Authorization = `Bearer ${tok}`
  return config
})

http.interceptors.response.use(
  (res) => res,
  (err) => {
    if (err.response?.status === 401) {
      clearToken()
      if (!window.location.hash.includes('/login')) {
        window.location.hash = '#/login'
      }
    }
    return Promise.reject(err)
  },
)

export const authApi = {
  captcha: () => http.get('auth/captcha', { responseType: 'blob' }),
  login: (data) => http.post('auth/login', data),
  twofa: (data) => http.post('auth/2fa', data),
  logout: () => http.post('auth/logout'),
  me: () => http.get('auth/me'),
  password: (data) => http.post('auth/password', data),
  totpBegin: () => http.post('auth/totp/begin'),
  totpConfirm: (code) => http.post('auth/totp/confirm', { code }),
  totpDisable: (code) => http.post('auth/totp/disable', { code }),
}

export const adminsApi = {
  list: (params) => http.get('admins', { params }),
  create: (data) => http.post('admins', data),
  update: (id, data) => http.put(`admins/${id}`, data),
  remove: (id) => http.delete(`admins/${id}`),
  permissions: () => http.get('permissions'),
}

export const appsApi = {
  list: (params) => http.get('apps', { params }),
  save: (data) => http.post('apps', data),
  remove: (id) => http.delete(`apps/${id}`),
}

export const usersApi = {
  list: (params) => http.get('users', { params }),
  detail: (id) => http.get(`users/${id}`),
  revoke: (id, data) => http.post(`users/${id}/authorizations/revoke`, data),
  setPremium: (id, premium) => http.post(`users/${id}/premium`, { premium }),
}

export const wallpapersApi = {
  list: () => http.get('wallpapers'),
  create: (formData) => http.post('wallpapers', formData),
  remove: (id) => http.delete(`wallpapers/${id}`),
  preview: (id) => http.get(`wallpapers/${id}/file`, { responseType: 'blob' }),
}

export const callsApi = {
  ratings: (params) => http.get('call-ratings', { params }),
}

export const authReportsApi = {
  list: (params) => http.get('auth-delivery-reports', { params }),
}

export const otpWebhookApi = {
  get: () => http.get('otp-webhook'),
  update: (data) => http.put('otp-webhook', data),
}

export function apiError(e, fallback) {
  return e?.response?.data?.error || e?.message || fallback || '请求失败'
}

export default http
