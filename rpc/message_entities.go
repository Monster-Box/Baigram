package rpc

import (
	"errors"
	"regexp"
	"strings"
	"unicode/utf16"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)


var autoEntityPattern = regexp.MustCompile(`(?i)(^|[^a-z0-9_@./:+-])(https?://[^\s<>"'）】]+|www\.[^\s<>"'）】]+|@[a-z0-9_]{5,32}|(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+(?:[a-z]{2,63}|xn--[a-z0-9-]{2,59})(?::[0-9]{1,5})?(?:[/?#][^\s<>"'）】]*)?)`)


func autoMessageEntities(text string) []tg.MessageEntityClass {
	var out []tg.MessageEntityClass
	for _, loc := range autoEntityPattern.FindAllStringSubmatchIndex(text, -1) {
		start, end := loc[4], loc[5]
		if start < 0 || end <= start {
			continue
		}
		value := strings.TrimRight(text[start:end], previewTrailingPunct)
		if value == "" {
			continue
		}
		if !strings.HasPrefix(value, "@") {
			if _, ok := normalizePreviewURLCandidate(value); !ok {
				continue
			}
		}
		offset := len(utf16.Encode([]rune(text[:start])))
		length := len(utf16.Encode([]rune(value)))
		if strings.HasPrefix(value, "@") {
			out = append(out, &tg.MessageEntityMention{Offset: offset, Length: length})
		} else {
			out = append(out, &tg.MessageEntityURL{Offset: offset, Length: length})
		}
	}
	return out
}

func encodeMessageEntities(entities []tg.MessageEntityClass) ([]byte, error) {
	if len(entities) == 0 {
		return nil, nil
	}
	var b bin.Buffer
	b.PutInt(len(entities))
	for _, e := range entities {
		if e == nil {
			return nil, errors.New("rpc: nil message entity")
		}
		if err := e.Encode(&b); err != nil {
			return nil, err
		}
	}
	return append([]byte(nil), b.Buf...), nil
}

func decodeMessageEntities(data []byte) []tg.MessageEntityClass {
	if len(data) == 0 {
		return nil
	}
	b := bin.Buffer{Buf: data}
	n, err := b.Int()
	if err != nil || n <= 0 || n > 1000 {
		return nil
	}
	out := make([]tg.MessageEntityClass, 0, n)
	for i := 0; i < n; i++ {
		e, err := tg.DecodeMessageEntity(&b)
		if err != nil {
			return out
		}
		out = append(out, e)
	}
	return out
}
