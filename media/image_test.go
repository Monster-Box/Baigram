package media

import (
	"bytes"
	"image"
	"image/gif"
	"image/jpeg"
	"image/png"
	"testing"
)

func TestDimensions(t *testing.T) {
	img := image.NewRGBA(image.Rect(0, 0, 7, 9))
	cases := []struct {
		name   string
		encode func(*bytes.Buffer) error
	}{
		{"png", func(b *bytes.Buffer) error { return png.Encode(b, img) }},
		{"jpeg", func(b *bytes.Buffer) error { return jpeg.Encode(b, img, nil) }},
		{"gif", func(b *bytes.Buffer) error { return gif.Encode(b, img, nil) }},
	}
	for _, c := range cases {
		var buf bytes.Buffer
		if err := c.encode(&buf); err != nil {
			t.Fatalf("%s encode: %v", c.name, err)
		}
		w, h, ok := Dimensions(buf.Bytes())
		if !ok || w != 7 || h != 9 {
			t.Fatalf("%s dimensions = %dx%d ok=%v", c.name, w, h, ok)
		}
	}

	webp := []byte{
		'R', 'I', 'F', 'F', 0, 0, 0, 0, 'W', 'E', 'B', 'P',
		'V', 'P', '8', 'L', 0, 0, 0, 0, 0x2f,
		0x06, 0x00, 0x02, 0x00,
	}
	if w, h, ok := Dimensions(webp); !ok || w != 7 || h != 9 {
		t.Fatalf("webp dimensions = %dx%d ok=%v", w, h, ok)
	}
	if _, _, ok := Dimensions([]byte("not an image")); ok {
		t.Fatal("garbage accepted")
	}
}
