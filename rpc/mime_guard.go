package rpc

import "strings"

func isRenderableMime(mime string) bool {
	m := strings.ToLower(strings.TrimSpace(mime))
	if i := strings.IndexByte(m, ';'); i >= 0 {
		m = strings.TrimSpace(m[:i])
	}
	switch m {
	case "text/html", "application/xhtml+xml", "image/svg+xml",
		"application/xml", "text/xml", "text/javascript",
		"application/javascript", "application/ecmascript":
		return true
	}
	return false
}
