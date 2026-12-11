package database

import (
	"context"
	"database/sql"
	"encoding/json"
)

const (
	DocAttrImageSize   = "image_size"
	DocAttrAnimated    = "animated"
	DocAttrSticker     = "sticker"
	DocAttrVideo       = "video"
	DocAttrAudio       = "audio"
	DocAttrFilename    = "filename"
	DocAttrCustomEmoji = "custom_emoji"
)

const (
	PhotoSizeKindDefault     = "default"
	PhotoSizeKindCached      = "cached"
	PhotoSizeKindStripped    = "stripped"
	PhotoSizeKindProgressive = "progressive"
	PhotoSizeKindPath        = "path"
	PhotoSizeKindVideo       = "video"
)

type DocumentAttribute struct {
	Kind                 string  `json:"kind"`
	W                    int     `json:"w,omitempty"`
	H                    int     `json:"h,omitempty"`
	Duration             float64 `json:"duration,omitempty"`
	RoundMessage         bool    `json:"round_message,omitempty"`
	SupportsStreaming    bool    `json:"supports_streaming,omitempty"`
	NoSound              bool    `json:"nosound,omitempty"`
	VideoCodec           string  `json:"video_codec,omitempty"`
	Voice                bool    `json:"voice,omitempty"`
	AudioDuration        int     `json:"audio_duration,omitempty"`
	Title                string  `json:"title,omitempty"`
	Performer            string  `json:"performer,omitempty"`
	Waveform             []byte  `json:"waveform,omitempty"`
	FileName             string  `json:"file_name,omitempty"`
	Alt                  string  `json:"alt,omitempty"`
	Mask                 bool    `json:"mask,omitempty"`
	StickerSetID         int64   `json:"sticker_set_id,omitempty"`
	StickerSetAccessHash int64   `json:"sticker_set_access_hash,omitempty"`
	Free                 bool    `json:"free,omitempty"`
	TextColor            bool    `json:"text_color,omitempty"`
}

type PhotoSize struct {
	Kind         string  `json:"kind"`
	Type         string  `json:"type"`
	W            int     `json:"w,omitempty"`
	H            int     `json:"h,omitempty"`
	Size         int     `json:"size,omitempty"`
	Bytes        []byte  `json:"bytes,omitempty"`
	Sizes        []int   `json:"sizes,omitempty"`
	VideoStartTs float64 `json:"video_start_ts,omitempty"`
}

type Document struct {
	ID            int64
	OwnerID       int64
	AccessHash    int64
	FileReference []byte
	Date          int
	DCID          int
	MimeType      string
	Size          int64
	Attributes    []DocumentAttribute
	Thumbs        []PhotoSize
	DeletedAt     sql.NullTime
}

func (s *Store) CreateDocument(ctx context.Context, doc *Document) error {
	attributes, err := json.Marshal(doc.Attributes)
	if err != nil {
		return err
	}
	thumbs, err := json.Marshal(doc.Thumbs)
	if err != nil {
		return err
	}
	_, err = s.DB.ExecContext(ctx,
		`INSERT INTO documents (id, owner_id, access_hash, file_reference, date, dc_id, mime_type, size, attributes, thumbs)
		 VALUES (?,?,?,?,?,?,?,?,?,?)`,
		doc.ID, doc.OwnerID, doc.AccessHash, doc.FileReference, doc.Date, doc.DCID,
		doc.MimeType, doc.Size, attributes, thumbs)
	return err
}

func (s *Store) GetDocument(ctx context.Context, id int64) (*Document, error) {
	row := s.DB.QueryRowContext(ctx,
		`SELECT id, owner_id, access_hash, file_reference, date, dc_id, mime_type, size, attributes, thumbs, deleted_at
		 FROM documents WHERE id=? AND deleted_at IS NULL`, id)
	return scanDocument(row)
}

func (s *Store) GetDocuments(ctx context.Context, ids []int64) ([]*Document, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	args := make([]any, 0, len(ids))
	for _, id := range ids {
		if id != 0 {
			args = append(args, id)
		}
	}
	if len(args) == 0 {
		return nil, nil
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT id, owner_id, access_hash, file_reference, date, dc_id, mime_type, size, attributes, thumbs, deleted_at
		 FROM documents WHERE deleted_at IS NULL AND id IN (`+placeholders(len(args))+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Document
	for rows.Next() {
		doc, err := scanDocument(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, doc)
	}
	return out, rows.Err()
}

func scanDocument(scanner interface{ Scan(...any) error }) (*Document, error) {
	var doc Document
	var attributes, thumbs []byte
	var deleted sql.NullTime
	if err := scanner.Scan(&doc.ID, &doc.OwnerID, &doc.AccessHash, &doc.FileReference, &doc.Date,
		&doc.DCID, &doc.MimeType, &doc.Size, &attributes, &thumbs, &deleted); err != nil {
		return nil, err
	}
	doc.DeletedAt = deleted
	if len(attributes) > 0 {
		if err := json.Unmarshal(attributes, &doc.Attributes); err != nil {
			return nil, err
		}
	}
	if len(thumbs) > 0 {
		if err := json.Unmarshal(thumbs, &doc.Thumbs); err != nil {
			return nil, err
		}
	}
	return &doc, nil
}

func (s *Store) DeleteDocument(ctx context.Context, id int64) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE documents SET deleted_at=NOW() WHERE id=?`, id)
	return err
}
