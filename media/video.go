package media

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"strings"
)

const (
	maxFaststartBytes = 200 << 20
	maxMoovProbeBytes = 8 << 20
)

var faststartMimes = map[string]bool{
	"video/mp4":       true,
	"video/quicktime": true,
	"video/x-m4v":     true,
}

var errBlobMissing = errors.New("media: blob missing")

type boxSpan struct {
	typ        string
	start, end int64
}

func parseBoxes(data []byte) ([]boxSpan, bool) {
	total := int64(len(data))
	var boxes []boxSpan
	p := int64(0)
	for p+8 <= total {
		boxSize := int64(binary.BigEndian.Uint32(data[p : p+4]))
		typ := string(data[p+4 : p+8])
		switch {
		case boxSize == 1:
			if p+16 > total {
				return nil, false
			}
			boxSize = int64(binary.BigEndian.Uint64(data[p+8 : p+16]))
		case boxSize == 0:
			boxSize = total - p
		}
		if boxSize < 8 || p+boxSize > total {
			return nil, false
		}
		boxes = append(boxes, boxSpan{typ: typ, start: p, end: p + boxSize})
		p += boxSize
	}
	if p != total {
		return nil, false
	}
	return boxes, true
}

func boxHeaderSize(data []byte, b boxSpan) int64 {
	if binary.BigEndian.Uint32(data[b.start:b.start+4]) == 1 {
		return 16
	}
	return 8
}

func childSpans(data []byte, parent boxSpan) ([]boxSpan, bool) {
	start := parent.start + boxHeaderSize(data, parent)
	if start > parent.end {
		return nil, false
	}
	children, ok := parseBoxes(data[start:parent.end])
	if !ok {
		return nil, false
	}
	for i := range children {
		children[i].start += start
		children[i].end += start
	}
	return children, true
}

func trackHandler(data []byte, trak boxSpan) (string, bool) {
	children, ok := childSpans(data, trak)
	if !ok {
		return "", false
	}
	for _, mdia := range children {
		if mdia.typ != "mdia" {
			continue
		}
		parts, ok := childSpans(data, mdia)
		if !ok {
			return "", false
		}
		for _, hdlr := range parts {
			if hdlr.typ != "hdlr" {
				continue
			}
			payload := data[hdlr.start+boxHeaderSize(data, hdlr) : hdlr.end]
			if len(payload) < 12 {
				return "", false
			}
			return string(payload[8:12]), true
		}
	}
	return "", false
}

func TrackKinds(moov []byte) (hasVideo, hasAudio, ok bool) {
	boxes, parsed := parseBoxes(moov)
	if !parsed || len(boxes) != 1 || boxes[0].typ != "moov" {
		return false, false, false
	}
	children, parsed := childSpans(moov, boxes[0])
	if !parsed {
		return false, false, false
	}
	for _, trak := range children {
		if trak.typ != "trak" {
			continue
		}
		handler, parsed := trackHandler(moov, trak)
		if !parsed {
			return false, false, false
		}
		switch handler {
		case "vide":
			hasVideo = true
		case "soun":
			hasAudio = true
		}
	}
	return hasVideo, hasAudio, true
}

func FaststartMP4(data []byte) ([]byte, bool) {
	boxes, ok := parseBoxes(data)
	if !ok {
		return data, false
	}
	ftypIdx, moovIdx, mdatIdx := -1, -1, -1
	for i, b := range boxes {
		switch b.typ {
		case "ftyp":
			if ftypIdx < 0 {
				ftypIdx = i
			}
		case "moov":
			if moovIdx < 0 {
				moovIdx = i
			}
		case "mdat":
			if mdatIdx < 0 {
				mdatIdx = i
			}
		}
	}
	if ftypIdx != 0 || moovIdx < 0 || mdatIdx < 0 || moovIdx < mdatIdx {
		return data, false
	}
	moov := append([]byte(nil), data[boxes[moovIdx].start:boxes[moovIdx].end]...)
	if !patchChunkOffsets(moov, int64(len(moov))) {
		return data, false
	}
	out := make([]byte, 0, len(data))
	out = append(out, data[boxes[ftypIdx].start:boxes[ftypIdx].end]...)
	out = append(out, moov...)
	for i, b := range boxes {
		if i == ftypIdx || i == moovIdx {
			continue
		}
		out = append(out, data[b.start:b.end]...)
	}
	if len(out) != len(data) {
		return data, false
	}
	return out, true
}

func patchChunkOffsets(box []byte, delta int64) bool {
	if len(box) < 8 {
		return false
	}
	header := int64(8)
	if binary.BigEndian.Uint32(box[0:4]) == 1 {
		header = 16
	}
	total := int64(len(box))
	p := header
	for p+8 <= total {
		boxSize := int64(binary.BigEndian.Uint32(box[p : p+4]))
		typ := string(box[p+4 : p+8])
		hdr := int64(8)
		switch {
		case boxSize == 1:
			if p+16 > total {
				return false
			}
			boxSize = int64(binary.BigEndian.Uint64(box[p+8 : p+16]))
			hdr = 16
		case boxSize == 0:
			boxSize = total - p
		}
		if boxSize < hdr || p+boxSize > total {
			return false
		}
		child := box[p : p+boxSize]
		switch typ {
		case "stco":
			if !patchStco(child, delta) {
				return false
			}
		case "co64":
			if !patchCo64(child, delta) {
				return false
			}
		case "trak", "mdia", "minf", "stbl", "edts":
			if !patchChunkOffsets(child, delta) {
				return false
			}
		}
		p += boxSize
	}
	return true
}

func patchStco(box []byte, delta int64) bool {
	if len(box) < 16 {
		return false
	}
	count := int64(binary.BigEndian.Uint32(box[12:16]))
	off := int64(16)
	if off+count*4 > int64(len(box)) {
		return false
	}
	for i := int64(0); i < count; i++ {
		v := binary.BigEndian.Uint32(box[off : off+4])
		binary.BigEndian.PutUint32(box[off:off+4], uint32(int64(v)+delta))
		off += 4
	}
	return true
}

func patchCo64(box []byte, delta int64) bool {
	if len(box) < 16 {
		return false
	}
	count := int64(binary.BigEndian.Uint32(box[12:16]))
	off := int64(16)
	if off+count*8 > int64(len(box)) {
		return false
	}
	for i := int64(0); i < count; i++ {
		v := binary.BigEndian.Uint64(box[off : off+8])
		binary.BigEndian.PutUint64(box[off:off+8], v+uint64(delta))
		off += 8
	}
	return true
}

type mp4Layout struct {
	needsFaststart bool
	moovIsLast     bool
	ftypStart      int64
	ftypEnd        int64
	moovStart      int64
	moovEnd        int64
}

func inspectMP4(size int64, readAt func(off, n int64) ([]byte, error)) (mp4Layout, bool) {
	layout := mp4Layout{moovStart: -1, moovEnd: -1}
	mdatStart := int64(-1)
	ftypSeen := false
	p := int64(0)
	for boxes := 0; p+8 <= size; boxes++ {
		if boxes > 1024 {
			return mp4Layout{}, false
		}
		header, err := readAt(p, 16)
		if err != nil || int64(len(header)) < 8 {
			return mp4Layout{}, false
		}
		boxSize := int64(binary.BigEndian.Uint32(header[0:4]))
		typ := string(header[4:8])
		switch {
		case boxSize == 1:
			if len(header) < 16 {
				return mp4Layout{}, false
			}
			boxSize = int64(binary.BigEndian.Uint64(header[8:16]))
		case boxSize == 0:
			boxSize = size - p
		}
		if boxSize < 8 || p+boxSize > size {
			return mp4Layout{}, false
		}
		switch typ {
		case "ftyp":
			if p != 0 {
				return mp4Layout{}, false
			}
			ftypSeen = true
			layout.ftypStart, layout.ftypEnd = p, p+boxSize
		case "moov":
			if layout.moovStart < 0 {
				layout.moovStart, layout.moovEnd = p, p+boxSize
			}
		case "mdat":
			if mdatStart < 0 {
				mdatStart = p
			}
		}
		p += boxSize
	}
	if p != size || !ftypSeen || layout.moovStart < 0 || mdatStart < 0 {
		return mp4Layout{}, false
	}
	layout.needsFaststart = layout.moovStart > mdatStart
	layout.moovIsLast = layout.moovEnd == size
	return layout, true
}

func (s *Store) blobReadAt(key string) func(off, n int64) ([]byte, error) {
	return func(off, n int64) ([]byte, error) {
		data, ok := s.blobs.Read(key, off, int(n))
		if !ok {
			return nil, errBlobMissing
		}
		return data, nil
	}
}

func (s *Store) FaststartBlob(ctx context.Context, key string, size int64, mimeType string) (string, bool, error) {
	if !faststartMimes[strings.ToLower(strings.TrimSpace(mimeType))] || size <= 0 || size > maxFaststartBytes {
		return key, false, nil
	}
	readAt := s.blobReadAt(key)
	layout, ok := inspectMP4(size, readAt)
	if !ok || !layout.needsFaststart {
		return key, false, nil
	}
	var reader io.Reader
	if layout.moovIsLast {
		ftyp, err := readAt(layout.ftypStart, layout.ftypEnd-layout.ftypStart)
		if err != nil {
			return key, false, nil
		}
		moov, err := readAt(layout.moovStart, layout.moovEnd-layout.moovStart)
		if err != nil {
			return key, false, nil
		}
		moov = append([]byte(nil), moov...)
		if !patchChunkOffsets(moov, int64(len(moov))) {
			return key, false, nil
		}
		mid := &blobRange{store: s, key: key, pos: layout.ftypEnd, end: layout.moovStart}
		reader = io.MultiReader(bytes.NewReader(ftyp), bytes.NewReader(moov), mid)
	} else {
		data, ok := s.blobs.Read(key, 0, int(size))
		if !ok || int64(len(data)) != size {
			return key, false, nil
		}
		out, changed := FaststartMP4(data)
		if !changed {
			return key, false, nil
		}
		reader = bytes.NewReader(out)
	}
	if err := s.acquire(ctx); err != nil {
		return key, false, err
	}
	defer s.release()
	newKey := key + ":fast"
	if err := s.blobs.WriteReader(newKey, reader, size); err != nil {
		return key, false, err
	}
	if got, ok := s.blobs.Size(newKey); !ok || got != size {
		_ = s.blobs.Delete(newKey)
		return key, false, nil
	}
	return newKey, true, nil
}

func (s *Store) MP4TrackKinds(ctx context.Context, key string, size int64) (bool, bool, bool) {
	if size <= 0 {
		return false, false, false
	}
	readAt := s.blobReadAt(key)
	layout, ok := inspectMP4(size, readAt)
	if !ok || layout.moovStart < 0 {
		return false, false, false
	}
	moovSize := layout.moovEnd - layout.moovStart
	if moovSize <= 0 || moovSize > maxMoovProbeBytes {
		return false, false, false
	}
	moov, err := readAt(layout.moovStart, moovSize)
	if err != nil || int64(len(moov)) != moovSize {
		return false, false, false
	}
	return TrackKinds(moov)
}

type blobRange struct {
	store *Store
	key   string
	pos   int64
	end   int64
}

func (r *blobRange) Read(p []byte) (int, error) {
	if r.pos >= r.end {
		return 0, io.EOF
	}
	want := r.end - r.pos
	if int64(len(p)) < want {
		want = int64(len(p))
	}
	data, ok := r.store.blobs.Read(r.key, r.pos, int(want))
	if !ok || len(data) == 0 {
		return 0, io.ErrUnexpectedEOF
	}
	n := copy(p, data)
	r.pos += int64(n)
	return n, nil
}
