package rpc

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"image"
	"image/color/palette"
	"image/gif"
	"image/png"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
)

func testPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for i := 0; i < len(img.Pix); i += 4 {
		img.Pix[i] = 0x40
		img.Pix[i+1] = 0x80
		img.Pix[i+2] = 0xc0
		img.Pix[i+3] = 0xff
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

func seedUploadParts(t *testing.T, ms *media.Store, owner, fileID int64, data []byte, chunk int) int {
	t.Helper()
	if chunk <= 0 {
		chunk = 1 << 20
	}
	parts := 0
	for off := 0; off < len(data); off += chunk {
		end := off + chunk
		if end > len(data) {
			end = len(data)
		}
		if err := ms.SavePart(owner, fileID, parts, data[off:end]); err != nil {
			t.Fatalf("save part %d: %v", parts, err)
		}
		parts++
	}
	if parts == 0 {
		t.Fatalf("seed upload with empty payload")
	}
	return parts
}

func photoSizesOf(t *testing.T, p *database.Photo) map[string]media.Size {
	t.Helper()
	var sizes []media.Size
	if err := json.Unmarshal(p.Sizes, &sizes); err != nil {
		t.Fatalf("decode photo sizes: %v", err)
	}
	out := make(map[string]media.Size, len(sizes))
	for _, s := range sizes {
		out[s.Type] = s
	}
	return out
}

func TestCreatePhotoFromUpload(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()
	alice := newTestUser(t, st, "MPhotoA")
	bob := newTestUser(t, st, "MPhotoB")
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}

	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	payload := testPNG(t, 800, 600)
	parts := seedUploadParts(t, ms, alice.ID, fileID, payload, 64*1024)
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	p, err := d.createPhotoFromUpload(ctx, st, alice.ID, fileID, parts)
	if err != nil {
		t.Fatalf("create photo: %v", err)
	}
	t.Cleanup(func() { ms.DeletePhoto(p.ID, p.Sizes) })
	if p.Width != 800 || p.Height != 600 {
		t.Fatalf("photo dimensions: %dx%d", p.Width, p.Height)
	}
	sizes := photoSizesOf(t, p)
	thumb, ok := sizes["m"]
	if !ok || thumb.W > 320 || thumb.H > 320 {
		t.Fatalf("thumb size: %#v", thumb)
	}
	full, ok := sizes["x"]
	if !ok || full.W != 800 || full.H != 600 {
		t.Fatalf("full size: %#v", full)
	}
	if _, ok := ms.ReadPhoto(p.ID, "m", 0, 64); !ok {
		t.Fatal("thumb blob missing")
	}
	if data, ok := ms.ReadPhoto(p.ID, "x", 0, len(payload)); !ok || !bytes.Equal(data, payload) {
		t.Fatal("full blob mismatch")
	}

	replayed, err := d.createPhotoFromUpload(ctx, st, alice.ID, fileID, parts)
	if err != nil {
		t.Fatalf("replay photo: %v", err)
	}
	if replayed.ID != p.ID {
		t.Fatalf("replay produced %d, want %d", replayed.ID, p.ID)
	}

	if _, err := d.createPhotoFromUpload(ctx, st, bob.ID, fileID, parts); err == nil {
		t.Fatal("cross-user upload reuse must fail")
	} else {
		assertRPCError(t, err, "FILE_PARTS_INVALID")
	}
}

func TestCreateDocumentFromUpload(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()
	alice := newTestUser(t, st, "MDocA")
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}

	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	thumbID := fileID + 1
	payload := []byte("fake-video-payload-0123456789")
	thumb := testPNG(t, 120, 90)
	parts := seedUploadParts(t, ms, alice.ID, fileID, payload, 8)
	thumbParts := seedUploadParts(t, ms, alice.ID, thumbID, thumb, 1<<20)
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE owner_id=?`, alice.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id=?`, alice.ID)
	})

	spec := documentSpec{
		MimeType: "video/mp4",
		Attributes: []database.DocumentAttribute{
			{Kind: database.DocAttrVideo, W: 1280, H: 720, Duration: 12.5, SupportsStreaming: true, VideoCodec: "h264"},
			{Kind: database.DocAttrFilename, FileName: "clip.mp4"},
		},
		Thumb:     &uploadedRef{FileID: thumbID, Parts: thumbParts},
		ForceFile: true,
	}

	doc, err := d.createDocumentFromUpload(ctx, st, alice.ID, fileID, parts, spec)
	if err != nil {
		t.Fatalf("create document: %v", err)
	}
	t.Cleanup(func() {
		_ = ms.DeleteBlob(ctx, fmt.Sprintf("doc:%d", doc.ID))
		for _, thumb := range doc.Thumbs {
			_ = ms.DeleteBlob(ctx, fmt.Sprintf("doc:%d:%s", doc.ID, thumb.Type))
		}
	})
	if doc.Size != int64(len(payload)) || doc.MimeType != "video/mp4" {
		t.Fatalf("document meta: %#v", doc)
	}
	if len(doc.Attributes) != 2 || doc.Attributes[0].Kind != database.DocAttrVideo {
		t.Fatalf("document attributes: %#v", doc.Attributes)
	}
	if len(doc.Thumbs) != 1 || doc.Thumbs[0].Type != "m" {
		t.Fatalf("document thumbs: %#v", doc.Thumbs)
	}
	if data, ok := ms.ReadBlob(ctx, fmt.Sprintf("doc:%d", doc.ID), 0, len(payload)); !ok || !bytes.Equal(data, payload) {
		t.Fatal("document blob mismatch")
	}
	if data, ok := ms.ReadBlob(ctx, fmt.Sprintf("doc:%d:m", doc.ID), 0, len(thumb)); !ok || !bytes.Equal(data, thumb) {
		t.Fatal("document thumb blob mismatch")
	}
	if _, err := st.GetFileBlob(ctx, fmt.Sprintf("doc:%d:m", doc.ID)); err != nil {
		t.Fatalf("thumbnail file_blobs row missing: %v", err)
	}
	served, err := d.serveDocumentFile(ctx, st, alice.ID, &tg.InputDocumentFileLocation{
		ID: doc.ID, AccessHash: doc.AccessHash, ThumbSize: "m",
	}, 0, len(thumb))
	if err != nil {
		t.Fatalf("serve thumbnail: %v", err)
	}
	if f, ok := served.(*tg.UploadFile); !ok || !bytes.Equal(f.Bytes, thumb) {
		t.Fatalf("served thumbnail mismatch: %T", served)
	}

	replayed, err := d.createDocumentFromUpload(ctx, st, alice.ID, fileID, parts, spec)
	if err != nil {
		t.Fatalf("replay document: %v", err)
	}
	if replayed.ID != doc.ID {
		t.Fatalf("replay produced %d, want %d", replayed.ID, doc.ID)
	}

	other := spec
	other.MimeType = "application/pdf"
	if _, err := d.createDocumentFromUpload(ctx, st, alice.ID, fileID, parts, other); err == nil {
		t.Fatal("different intent on same upload must fail")
	} else {
		assertRPCError(t, err, "FILE_PARTS_INVALID")
	}
}

func TestDocumentTLConversion(t *testing.T) {
	doc := &database.Document{
		ID: 101, AccessHash: 202, FileReference: []byte("ref"), Date: 1700000000,
		DCID: serverDC, MimeType: "video/mp4", Size: 4096,
		Attributes: []database.DocumentAttribute{
			{Kind: database.DocAttrVideo, W: 1280, H: 720, Duration: 10.5, SupportsStreaming: true, VideoCodec: "h264"},
			{Kind: database.DocAttrAudio, Voice: true, AudioDuration: 7, Waveform: []byte{1, 2, 3}},
			{Kind: database.DocAttrFilename, FileName: "clip.mp4"},
		},
		Thumbs: []database.PhotoSize{
			{Kind: database.PhotoSizeKindDefault, Type: "m", W: 320, H: 180, Size: 1024},
		},
	}
	tl, ok := documentTL(doc).(*tg.Document)
	if !ok {
		t.Fatalf("documentTL returned %T", documentTL(doc))
	}
	if tl.ID != 101 || tl.MimeType != "video/mp4" || tl.Size != 4096 {
		t.Fatalf("document tl meta: %#v", tl)
	}
	if len(tl.Attributes) != 3 || len(tl.Thumbs) != 1 {
		t.Fatalf("document tl attrs/thumbs: %d/%d", len(tl.Attributes), len(tl.Thumbs))
	}
	video, ok := tl.Attributes[0].(*tg.DocumentAttributeVideo)
	if !ok || video.W != 1280 || video.H != 720 || !video.SupportsStreaming || video.VideoCodec != "h264" {
		t.Fatalf("video attribute: %#v", tl.Attributes[0])
	}
	audio, ok := tl.Attributes[1].(*tg.DocumentAttributeAudio)
	if !ok || !audio.Voice || audio.Duration != 7 || !bytes.Equal(audio.Waveform, []byte{1, 2, 3}) {
		t.Fatalf("audio attribute: %#v", tl.Attributes[1])
	}
	if _, ok := tl.Attributes[2].(*tg.DocumentAttributeFilename); !ok {
		t.Fatalf("filename attribute: %#v", tl.Attributes[2])
	}
	size, ok := tl.Thumbs[0].(*tg.PhotoSize)
	if !ok || size.Type != "m" || size.W != 320 || size.Size != 1024 {
		t.Fatalf("thumb: %#v", tl.Thumbs[0])
	}
}

func rpcBox(typ string, payload ...[]byte) []byte {
	body := bytes.Join(payload, nil)
	out := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(out[0:4], uint32(len(out)))
	copy(out[4:8], typ)
	copy(out[8:], body)
	return out
}

func rpcHdlr(handler string) []byte {
	payload := make([]byte, 12)
	copy(payload[8:12], handler)
	return rpcBox("hdlr", payload)
}

func rpcStco(offset uint32) []byte {
	payload := make([]byte, 12)
	binary.BigEndian.PutUint32(payload[4:8], 1)
	binary.BigEndian.PutUint32(payload[8:12], offset)
	return rpcBox("stco", payload)
}

func rpcMoov(offset uint32, withAudio bool) []byte {
	stbl := rpcBox("stbl", rpcStco(offset))
	minf := rpcBox("minf", stbl)
	mdia := rpcBox("mdia", rpcHdlr("vide"), minf)
	children := [][]byte{rpcBox("trak", mdia)}
	if withAudio {
		children = append(children, rpcBox("trak", rpcBox("mdia", rpcHdlr("soun"))))
	}
	return rpcBox("moov", children...)
}

func rpcMP4(moovLast bool) []byte {
	ftyp := rpcBox("ftyp", []byte("isom\x00\x00\x02\x00isom"))
	mdat := rpcBox("mdat", []byte("0123456789abcdef"))
	moov := rpcMoov(uint32(len(ftyp)+8), false)
	if moovLast {
		return bytes.Join([][]byte{ftyp, mdat, moov}, nil)
	}
	return bytes.Join([][]byte{ftyp, moov, mdat}, nil)
}

func testGIF(t *testing.T, w, h int) []byte {
	t.Helper()
	frames := make([]*image.Paletted, 2)
	for i := range frames {
		img := image.NewPaletted(image.Rect(0, 0, w, h), palette.Plan9)
		for j := range img.Pix {
			img.Pix[j] = uint8((j + i*17) % 256)
		}
		frames[i] = img
	}
	var buf bytes.Buffer
	if err := gif.EncodeAll(&buf, &gif.GIF{Image: frames, Delay: []int{20, 20}}); err != nil {
		t.Fatalf("encode gif: %v", err)
	}
	return buf.Bytes()
}

func hasAttribute(attrs []database.DocumentAttribute, kind string) bool {
	for _, attr := range attrs {
		if attr.Kind == kind {
			return true
		}
	}
	return false
}

func TestCreateDocumentSilentVideo(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()
	alice := newTestUser(t, st, "MSilent")
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}

	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	payload := rpcMP4(true)
	parts := seedUploadParts(t, ms, alice.ID, fileID, payload, 1<<20)
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE owner_id=?`, alice.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id=?`, alice.ID)
	})

	spec := documentSpec{
		MimeType: "video/mp4",
		Attributes: []database.DocumentAttribute{
			{Kind: database.DocAttrVideo, W: 1280, H: 720, Duration: 5, SupportsStreaming: true},
		},
	}
	doc, err := d.createDocumentFromUpload(ctx, st, alice.ID, fileID, parts, spec)
	if err != nil {
		t.Fatalf("create document: %v", err)
	}
	t.Cleanup(func() { _ = ms.DeleteBlob(ctx, fmt.Sprintf("doc:%d", doc.ID)) })
	if !hasAttribute(doc.Attributes, database.DocAttrAnimated) {
		t.Fatalf("silent video must gain animated: %#v", doc.Attributes)
	}
	for _, attr := range doc.Attributes {
		if attr.Kind == database.DocAttrVideo && !attr.NoSound {
			t.Fatalf("silent video must be marked nosound: %#v", attr)
		}
	}
	blob, err := st.GetFileBlob(ctx, fmt.Sprintf("doc:%d", doc.ID))
	if err != nil {
		t.Fatalf("get blob row: %v", err)
	}
	if blob.ObjectKey == fmt.Sprintf("doc:%d", doc.ID) {
		t.Fatalf("moov-last video must be faststarted, object key %s", blob.ObjectKey)
	}
}

func TestCreateDocumentTGS(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()
	alice := newTestUser(t, st, "MTGS")
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}

	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	parts := seedUploadParts(t, ms, alice.ID, fileID, []byte("tgs-payload"), 1<<20)
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE owner_id=?`, alice.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id=?`, alice.ID)
	})

	doc, err := d.createDocumentFromUpload(ctx, st, alice.ID, fileID, parts, documentSpec{
		MimeType: "application/x-tgsticker",
		Attributes: []database.DocumentAttribute{
			{Kind: database.DocAttrSticker, Alt: "x"},
			{Kind: database.DocAttrFilename, FileName: "whatever.tgs"},
		},
	})
	if err != nil {
		t.Fatalf("create tgs: %v", err)
	}
	t.Cleanup(func() { _ = ms.DeleteBlob(ctx, fmt.Sprintf("doc:%d", doc.ID)) })
	if len(doc.Thumbs) != 1 || doc.Thumbs[0].Kind != database.PhotoSizeKindPath || doc.Thumbs[0].Type != "j" {
		t.Fatalf("tgs placeholder thumb: %#v", doc.Thumbs)
	}
	named := false
	for _, attr := range doc.Attributes {
		if attr.Kind == database.DocAttrFilename {
			named = attr.FileName == "AnimatedSticker.tgs"
		}
	}
	if !named {
		t.Fatalf("tgs filename not normalized: %#v", doc.Attributes)
	}
}

func TestCreateDocumentGIFTranscode(t *testing.T) {
	transcoder, err := media.NewFFmpegGIFTranscoder()
	if err != nil {
		t.Skipf("ffmpeg unavailable: %v", err)
	}
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	d.SetGIFTranscoder(transcoder)
	ctx := context.Background()
	alice := newTestUser(t, st, "MGIF")
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}

	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	payload := testGIF(t, 64, 48)
	parts := seedUploadParts(t, ms, alice.ID, fileID, payload, 1<<20)
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE owner_id=?`, alice.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id=?`, alice.ID)
	})

	doc, err := d.createDocumentFromUpload(ctx, st, alice.ID, fileID, parts, documentSpec{MimeType: "image/gif"})
	if err != nil {
		t.Fatalf("create gif: %v", err)
	}
	t.Cleanup(func() { _ = ms.DeleteBlob(ctx, fmt.Sprintf("doc:%d", doc.ID)) })
	if doc.MimeType != "video/mp4" {
		t.Fatalf("gif must become mp4, got %s", doc.MimeType)
	}
	if !hasAttribute(doc.Attributes, database.DocAttrAnimated) {
		t.Fatalf("gif must be animated: %#v", doc.Attributes)
	}
	video := false
	for _, attr := range doc.Attributes {
		if attr.Kind == database.DocAttrVideo && attr.NoSound && attr.SupportsStreaming && attr.W > 0 {
			video = true
		}
	}
	if !video {
		t.Fatalf("gif video attribute: %#v", doc.Attributes)
	}
	blob, err := st.GetFileBlob(ctx, fmt.Sprintf("doc:%d", doc.ID))
	if err != nil {
		t.Fatalf("get blob row: %v", err)
	}
	head, ok := ms.ReadBlob(ctx, blob.ObjectKey, 0, 12)
	if !ok || len(head) < 8 || string(head[4:8]) != "ftyp" {
		t.Fatalf("transcoded blob is not mp4: %x", head)
	}
}
