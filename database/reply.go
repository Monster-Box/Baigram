package database

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

const maxReplyExternalBytes = 1 << 20

var ErrReplyExternalInvalid = errors.New("database: invalid reply snapshot")

type ReplyInfo struct {
	MsgID         int64
	PeerID        int64
	StoryID       int64
	QuoteText     string
	QuoteEntities []byte
	QuoteOffset   int
	MediaKind     string
	MediaID       int64
	MediaFlags    int
	External      []byte
}

func (r ReplyInfo) Empty() bool {
	return r.MsgID == 0 && r.StoryID == 0 && r.PeerID == 0 &&
		r.QuoteText == "" && len(r.QuoteEntities) == 0 &&
		r.QuoteOffset == 0 && r.MediaID == 0 && len(r.External) == 0
}

func (r ReplyInfo) Equal(o ReplyInfo) bool {
	return r.MsgID == o.MsgID && r.PeerID == o.PeerID && r.StoryID == o.StoryID &&
		r.QuoteText == o.QuoteText && r.QuoteOffset == o.QuoteOffset &&
		r.MediaKind == o.MediaKind && r.MediaID == o.MediaID && r.MediaFlags == o.MediaFlags &&
		bytes.Equal(r.QuoteEntities, o.QuoteEntities) &&
		bytes.Equal(r.External, o.External)
}

func (r ReplyInfo) Clone() ReplyInfo {
	out := r
	out.QuoteEntities = append([]byte(nil), r.QuoteEntities...)
	out.External = append([]byte(nil), r.External...)
	return out
}

type ReplyExternal struct {
	FromID     int64  `json:"from_id"`
	Date       int    `json:"date"`
	Text       string `json:"text"`
	Entities   []byte `json:"entities,omitempty"`
	MediaKind  string `json:"media_kind,omitempty"`
	MediaID    int64  `json:"media_id,omitempty"`
	MediaFlags int    `json:"media_flags,omitempty"`
}

func EncodeReplyExternal(v *ReplyExternal) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	if v.FromID <= 0 || v.Date <= 0 {
		return nil, ErrReplyExternalInvalid
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("encode reply snapshot: %w", err)
	}
	if len(b) > maxReplyExternalBytes {
		return nil, ErrReplyExternalInvalid
	}
	return b, nil
}

func DecodeReplyExternal(b []byte) (*ReplyExternal, error) {
	if len(b) == 0 {
		return nil, nil
	}
	if len(b) > maxReplyExternalBytes {
		return nil, ErrReplyExternalInvalid
	}
	var v ReplyExternal
	if err := json.Unmarshal(b, &v); err != nil {
		return nil, fmt.Errorf("decode reply snapshot: %w", err)
	}
	if v.FromID <= 0 || v.Date <= 0 {
		return nil, ErrReplyExternalInvalid
	}
	return &v, nil
}
