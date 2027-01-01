<script setup>
import { computed } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Bell, House, Key, Message, Moon, Phone, Picture, Setting, Sunny, User } from '@element-plus/icons-vue'
import { authApi, clearToken } from './api'
import { account, can, navigation } from './permissions'
import { isDark, toggleTheme } from './theme'

const route = useRoute()
const router = useRouter()
const isLogin = computed(() => route.path === '/login')
const icons = { Bell, House, Key, Message, Phone, Picture, Setting, User }
const menus = computed(() =>
  navigation.filter((item) => !item.permission || can(item.permission)),
)

async function logout() {
  try {
    await authApi.logout()
  } catch {}
  clearToken()
  ElMessage.success('已退出登录')
  router.replace('/login')
}
</script>

<template>
  <router-view v-if="isLogin" />

  <el-container v-else-if="account" class="layout">
    <el-aside width="208px" class="aside">
      <el-menu :default-active="route.path" router class="menu">
        <el-menu-item v-for="item in menus" :key="item.path" :index="item.path">
          <el-icon>
            <component :is="icons[item.icon]" />
          </el-icon>
          <span>{{ item.title }}</span>
        </el-menu-item>
      </el-menu>
    </el-aside>

    <el-container>
      <el-header class="header">
        <span class="header-title">{{ route.meta.title || '管理后台' }}</span>
        <span class="header-sub">
          <span class="admin-name">{{ account.username }}</span>
          <el-button circle text title="切换主题" @click="toggleTheme">
            <el-icon><Sunny v-if="isDark" /><Moon v-else /></el-icon>
          </el-button>
          <el-button link type="danger" @click="logout">退出登录</el-button>
        </span>
      </el-header>
      <el-main class="main">
        <router-view />
      </el-main>
    </el-container>
  </el-container>
</template>

<style>
* {
  margin: 0;
  padding: 0;
  box-sizing: border-box;
}
html,
body,
#app {
  height: 100%;
}
body {
  font-family:
    -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
}
.app-container {
  padding: 20px;
}
@media (max-width: 768px) {
  .app-container {
    padding: 10px;
  }
}
.mr10 {
  margin-right: 10px;
}
.ml10 {
  margin-left: 10px;
}
.mb8 {
  margin-bottom: 8px;
}
.mt20 {
  margin-top: 20px;
}
.text-right {
  text-align: right;
}
</style>

<style scoped>
.layout {
  height: 100%;
}
.aside {
  background: linear-gradient(180deg, #1b2533 0%, #151d28 100%);
  display: flex;
  flex-direction: column;
}
.menu {
  border-right: none;
  flex: 1;
  background: transparent;
  padding-top: 10px;
}
.menu :deep(.el-menu-item) {
  color: #c8d0dc;
}
.menu :deep(.el-menu-item.is-active) {
  color: #409eff;
  background: rgba(64, 158, 255, 0.1);
}
.menu :deep(.el-menu-item:hover) {
  background: rgba(255, 255, 255, 0.05);
}
.aside-footer {
  padding: 12px 16px;
  font-size: 11px;
  line-height: 1.5;
  color: #7d8794;
}
.aside-footer a {
  color: #9aa6b5;
}
.header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  background: var(--el-bg-color);
  border-bottom: 1px solid var(--el-border-color-lighter);
}
.header-title {
  font-size: 18px;
  font-weight: 600;
  color: var(--el-text-color-primary);
}
.header-sub {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 12px;
  color: var(--el-text-color-secondary);
}
.admin-name {
  margin-right: 4px;
}
.main {
  padding: 0;
  background: var(--el-bg-color-page);
}

@media (max-width: 768px) {
  .aside {
    width: 64px !important;
  }
  .menu :deep(.el-menu-item) {
    padding: 0 10px;
    justify-content: center;
  }
  .menu :deep(.el-menu-item span) {
    display: none;
  }
  .aside-footer {
    display: none;
  }
  .header-title {
    font-size: 15px;
  }
}
</style>
