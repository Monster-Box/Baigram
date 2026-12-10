import { ref } from 'vue'

const THEME_KEY = 'baigram_theme'

export const isDark = ref(false)

export function applyTheme(dark) {
  isDark.value = dark
  document.documentElement.classList.toggle('dark', dark)
  localStorage.setItem(THEME_KEY, dark ? 'dark' : 'light')
}

export function initTheme() {
  const saved = localStorage.getItem(THEME_KEY)
  const dark = saved
    ? saved === 'dark'
    : window.matchMedia?.('(prefers-color-scheme: dark)').matches
  applyTheme(!!dark)
}

export function toggleTheme() {
  applyTheme(!isDark.value)
}
