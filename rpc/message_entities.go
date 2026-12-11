package rpc

import (
	"errors"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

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
