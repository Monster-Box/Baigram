import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

const ADMIN_API = 'http://127.0.0.1:8082'//open at port 8082log

export default defineConfig({
  base: './',
  plugins: [vue()],
  server: {
    host: '0.0.0.0',
    port: 3456,
    proxy: {
      '/admin/api': {
        target: ADMIN_API,
        changeOrigin: true,
      },
    },
  },
})
