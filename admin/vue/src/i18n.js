import zh from './locales/zh'

export function t(key, params) {
  let s = zh[key] ?? key
  if (params) {
    for (const [k, v] of Object.entries(params)) {
      s = s.replaceAll(`{${k}}`, String(v))
    }
  }
  return s
}

export function fmtTime(sec) {
  if (!sec) return '-'
  return new Date(sec * 1000).toLocaleString('zh-CN')
}
