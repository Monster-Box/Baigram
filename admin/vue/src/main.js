import { createApp } from 'vue'
import ElementPlus from 'element-plus'
import 'element-plus/dist/index.css'
import 'element-plus/theme-chalk/dark/css-vars.css'
import zhCn from 'element-plus/es/locale/lang/zh-cn'
import App from './App.vue'
import router from './router'
import { initTheme } from './theme'
import { t } from './i18n'

initTheme()

const app = createApp(App)
app.config.globalProperties.$t = t
app.use(ElementPlus, { locale: zhCn }).use(router).mount('#app')
