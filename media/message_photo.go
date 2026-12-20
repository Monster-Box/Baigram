package media

import (
	"bytes"
	"context"
	"image"

	xdraw "golang.org/x/image/draw"
)

const messagePhotoThumbMax = 320
//不再限制图片大小

func renderMessagePhoto(data []byte) ([]Size, [][]byte) {
	w, h, ok := Dimensions(data)
	if !ok {
		return nil, nil
	}
	thumbW, thumbH := fitWithin(w, h, messagePhotoThumbMax)
	sizes := []Size{
		{Type: "m", W: thumbW, H: thumbH},
		{Type: "x", W: w, H: h, Size: len(data)},
	}
	//压缩由客户端进行 服务端仅原样存储
	if thumbW == w && thumbH == h {
		sizes[0].Size = len(data)
		return sizes, [][]byte{data, data}
	}
	src, format, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		sizes[0].Size = len(data)
		return sizes, [][]byte{data, data}
	}
	buf, err := encodeImage(scaleImage(src, thumbW, thumbH), format)
	if err != nil {
		sizes[0].Size = len(data)
		return sizes, [][]byte{data, data}
	}
	sizes[0].Size = len(buf)
	return sizes, [][]byte{buf, data}
}

func fitWithin(w, h, max int) (int, int) {
	if w <= max && h <= max {
		return w, h
	}
	if w >= h {
		return max, maxInt(1, max*h/w)
	}
	return maxInt(1, max*w/h), max
}

func scaleImage(src image.Image, w, h int) image.Image {
	if w <= 0 || h <= 0 {
		return src
	}
	dst := image.NewRGBA(image.Rect(0, 0, w, h))
	xdraw.CatmullRom.Scale(dst, dst.Bounds(), src, src.Bounds(), xdraw.Over, nil)
	return dst
}

func (s *Store) WriteMessagePhoto(ctx context.Context, photoID int64, data []byte) ([]Size, []byte, error) {
	if photoID == 0 || len(data) == 0 {
		return nil, nil, ErrPhoto
	}
	if err := s.checkSpace(int64(len(data))); err != nil {
		return nil, nil, err
	}
	if err := s.acquire(ctx); err != nil {
		return nil, nil, err
	}
	defer s.release()
	sizes, blobs := renderMessagePhoto(data)
	if len(sizes) == 0 {
		return nil, nil, ErrPhoto
	}
	for i := range sizes {
		if err := s.blobs.Write(PhotoKey(photoID, sizes[i].Type), blobs[i]); err != nil {
			for j := 0; j < i; j++ {
				_ = s.blobs.Delete(PhotoKey(photoID, sizes[j].Type))
			}
			return nil, nil, err
		}
	}
	return sizes, blobs[0], nil
}
