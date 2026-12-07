package media

import (
	"bytes"
	"encoding/binary"
	"image"
	"image/jpeg"
	"image/png"

	xdraw "golang.org/x/image/draw"
	_ "golang.org/x/image/webp"
)

var pngSignature = []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}

func Dimensions(data []byte) (width, height int, ok bool) {
	switch {
	case len(data) >= 24 && bytes.Equal(data[:8], pngSignature):
		w := int(binary.BigEndian.Uint32(data[16:20]))
		h := int(binary.BigEndian.Uint32(data[20:24]))
		return w, h, w > 0 && h > 0
	case len(data) >= 10 && (string(data[:6]) == "GIF87a" || string(data[:6]) == "GIF89a"):
		w := int(binary.LittleEndian.Uint16(data[6:8]))
		h := int(binary.LittleEndian.Uint16(data[8:10]))
		return w, h, w > 0 && h > 0
	case len(data) >= 4 && data[0] == 0xff && data[1] == 0xd8:
		return jpegDimensions(data)
	case len(data) >= 16 && string(data[:4]) == "RIFF" && string(data[8:12]) == "WEBP":
		return webpDimensions(data)
	}
	return 0, 0, false
}

func jpegDimensions(d []byte) (int, int, bool) {
	i := 2
	for i+4 <= len(d) {
		if d[i] != 0xff {
			i++
			continue
		}
		for i < len(d) && d[i] == 0xff {
			i++
		}
		if i >= len(d) {
			break
		}
		marker := d[i]
		i++
		if marker == 0xd8 || marker == 0x01 || (marker >= 0xd0 && marker <= 0xd7) {
			continue
		}
		if i+2 > len(d) {
			break
		}
		segLen := int(binary.BigEndian.Uint16(d[i : i+2]))
		if segLen < 2 || i+segLen > len(d) {
			break
		}
		if marker >= 0xc0 && marker <= 0xcf && marker != 0xc4 && marker != 0xc8 && marker != 0xcc {
			if segLen < 7 {
				break
			}
			h := int(binary.BigEndian.Uint16(d[i+3 : i+5]))
			w := int(binary.BigEndian.Uint16(d[i+5 : i+7]))
			return w, h, w > 0 && h > 0
		}
		i += segLen
	}
	return 0, 0, false
}

func webpDimensions(d []byte) (int, int, bool) {
	switch string(d[12:16]) {
	case "VP8 ":
		if len(d) < 30 || !bytes.Equal(d[23:26], []byte{0x9d, 0x01, 0x2a}) {
			return 0, 0, false
		}
		w := int(binary.LittleEndian.Uint16(d[26:28]) & 0x3fff)
		h := int(binary.LittleEndian.Uint16(d[28:30]) & 0x3fff)
		return w, h, w > 0 && h > 0
	case "VP8L":
		if len(d) < 25 || d[20] != 0x2f {
			return 0, 0, false
		}
		v := binary.LittleEndian.Uint32(d[21:25])
		w := int(v&0x3fff) + 1
		h := int((v>>14)&0x3fff) + 1
		return w, h, true
	case "VP8X":
		if len(d) < 30 {
			return 0, 0, false
		}
		w := int(uint32(d[24])|uint32(d[25])<<8|uint32(d[26])<<16) + 1
		h := int(uint32(d[27])|uint32(d[28])<<8|uint32(d[29])<<16) + 1
		return w, h, true
	}
	return 0, 0, false
}

func renderPhoto(data []byte) ([]Size, [][]byte) {
	src, format, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return fallbackPhoto(data)
	}
	bounds := src.Bounds()
	w, h := bounds.Dx(), bounds.Dy()
	if w <= 0 || h <= 0 {
		return fallbackPhoto(data)
	}
	short := w
	if h < short {
		short = h
	}
	sizes := []Size{
		{Type: "s", W: minInt(short, 150), H: minInt(short, 150)},
		{Type: "a", W: minInt(short, 160), H: minInt(short, 160)},
		{Type: "c", W: w, H: h},
	}
	blobs := make([][]byte, len(sizes))
	for i := range sizes {
		if sizes[i].W == w && sizes[i].H == h {
			sizes[i].Size = len(data)
			blobs[i] = data
			continue
		}
		img := resizeCrop(src, sizes[i].W, sizes[i].H)
		buf, err := encodeImage(img, format)
		if err != nil {
			return fallbackPhoto(data)
		}
		sizes[i].Size = len(buf)
		blobs[i] = buf
	}
	return sizes, blobs
}

func fallbackPhoto(data []byte) ([]Size, [][]byte) {
	w, h, ok := Dimensions(data)
	if !ok || w <= 0 || h <= 0 {
		w, h = 640, 640
	}
	short := w
	if h < short {
		short = h
	}
	sizes := []Size{
		{Type: "s", W: minInt(short, 150), H: minInt(short, 150), Size: len(data)},
		{Type: "a", W: minInt(short, 160), H: minInt(short, 160), Size: len(data)},
		{Type: "c", W: w, H: h, Size: len(data)},
	}
	return sizes, [][]byte{data, data, data}
}

func resizeCrop(src image.Image, w, h int) image.Image {
	if w <= 0 || h <= 0 {
		return src
	}
	dst := image.NewRGBA(image.Rect(0, 0, w, h))
	xdraw.CatmullRom.Scale(dst, dst.Bounds(), src, centerCropRect(src.Bounds(), w, h), xdraw.Src, nil)
	return dst
}

func centerCropRect(bounds image.Rectangle, targetW, targetH int) image.Rectangle {
	srcW, srcH := bounds.Dx(), bounds.Dy()
	if int64(srcW)*int64(targetH) > int64(srcH)*int64(targetW) {
		cropW := maxInt(1, srcH*targetW/targetH)
		x := bounds.Min.X + (srcW-cropW)/2
		return image.Rect(x, bounds.Min.Y, x+cropW, bounds.Max.Y)
	}
	if int64(srcW)*int64(targetH) < int64(srcH)*int64(targetW) {
		cropH := maxInt(1, srcW*targetH/targetW)
		y := bounds.Min.Y + (srcH-cropH)/2
		return image.Rect(bounds.Min.X, y, bounds.Max.X, y+cropH)
	}
	return bounds
}

func encodeImage(img image.Image, format string) ([]byte, error) {
	var buf bytes.Buffer
	if format == "jpeg" {
		if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 90}); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	}
	if err := png.Encode(&buf, img); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
