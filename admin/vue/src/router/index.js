import { createRouter, createWebHashHistory } from 'vue-router'
import { ElMessage } from 'element-plus'
import { clearToken, getToken } from '../api'
import { account, can, loadAccount } from '../permissions'
import Login from '../views/Login.vue'
import Home from '../views/Home.vue'
import Admins from '../views/Admins.vue'
import Applications from '../views/Applications.vue'
import DefaultWallpapers from '../views/DefaultWallpapers.vue'
import Users from '../views/Users.vue'
import CallRatings from '../views/CallRatings.vue'
import AuthReports from '../views/AuthReports.vue'
import OTPWebhook from '../views/OTPWebhook.vue'

const routes = [
  { path: '/', redirect: '/home' },
  {
    path: '/login',
    name: 'login',
    component: Login,
    meta: { public: true },
  },
  {
    path: '/home',
    name: 'home',
    component: Home,
    meta: { title: '首页' },
  },
  {
    path: '/admins',
    name: 'admins',
    component: Admins,
    meta: { title: '后台账号', permission: 'admins' },
  },
  {
    path: '/apps',
    name: 'apps',
    component: Applications,
    meta: { title: '应用凭据', permission: 'apps' },
  },
  {
    path: '/users',
    name: 'users',
    component: Users,
    meta: { title: '用户与设备', permission: 'users' },
  },
  {
    path: '/wallpapers',
    name: 'wallpapers',
    component: DefaultWallpapers,
    meta: { title: '默认壁纸', permission: 'wallpapers' },
  },
  {
    path: '/calls',
    name: 'calls',
    component: CallRatings,
    meta: { title: '通话评价', permission: 'calls' },
  },
  {
    path: '/auth-reports',
    name: 'auth-reports',
    component: AuthReports,
    meta: { title: '验证码上报', permission: 'auth_reports' },
  },
  {
    path: '/otp-webhook',
    name: 'otp-webhook',
    component: OTPWebhook,
    meta: { title: '邮箱验证码 Webhook', permission: 'otp_webhook' },
  },
  { path: '/:pathMatch(.*)*', redirect: '/home' },
]

const router = createRouter({
  history: createWebHashHistory(),
  routes,
})

router.beforeEach(async (to) => {
  if (to.meta.public) {
    account.value = null
    return true
  }
  if (!getToken()) {
    return '/login'
  }
  try {
    await loadAccount()
  } catch (error) {
    if (error.response?.status === 401) {
      clearToken()
      return '/login'
    }
    ElMessage.error('无法加载账号权限，请稍后重试')
    return false
  }
  if (to.meta.permission && !can(to.meta.permission)) {
    ElMessage.warning('没有该页面的访问权限')
    return '/home'
  }
  return true
})

export default router
