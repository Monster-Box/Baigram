package admin

import (
	"bytes"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"image"
	"image/color"
	"image/png"
	"math"
	mrand "math/rand/v2"
	"strings"
	"time"

	xdraw "golang.org/x/image/draw"
	"golang.org/x/image/font"
	"golang.org/x/image/font/gofont/goregular"
	"golang.org/x/image/font/opentype"
	"golang.org/x/image/math/f64"
	"golang.org/x/image/math/fixed"
)

const (
	captchaTTL    = 5 * time.Minute
	captchaWidth  = 120
	captchaHeight = 40
)

const captchaCharset = "23456789ABCDEFGHJKLMNPQRSTUVWXYZ"

type captchaEntry struct {
	answer string
	expiry time.Time
}

func randomCaptchaText(n int) string {
	out := make([]byte, n)
	for i := range out {
		out[i] = captchaCharset[mrand.IntN(len(captchaCharset))]
	}
	return string(out)
}

func (s *Server) newCaptcha() (id string, pngBytes []byte, err error) {
	answer := randomCaptchaText(4)
	img := renderCaptcha(answer)
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		return "", nil, err
	}
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", nil, err
	}
	id = base64.RawURLEncoding.EncodeToString(raw)

	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, c := range s.captchas {
		if now.After(c.expiry) {
			delete(s.captchas, k)
		}
	}
	s.captchas[id] = captchaEntry{answer: answer, expiry: now.Add(captchaTTL)}
	return id, buf.Bytes(), nil
}

func (s *Server) verifyCaptcha(id, got string) bool {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.captchas[id]
	if !ok || now.After(c.expiry) {
		delete(s.captchas, id)
		return false
	}
	delete(s.captchas, id)
	answer := []byte(c.answer)
	got = strings.ToUpper(strings.TrimSpace(got))
	return len(answer) == len(got) && subtle.ConstantTimeCompare(answer, []byte(got)) == 1
}

func renderCaptcha(text string) image.Image {
	img := image.NewRGBA(image.Rect(0, 0, captchaWidth, captchaHeight))
	for y := 0; y < captchaHeight; y++ {
		t := float64(y) / float64(captchaHeight)
		bg := color.RGBA{
			uint8(246 - 16*t),
			uint8(249 - 12*t),
			uint8(253 - 6*t),
			255,
		}
		for x := 0; x < captchaWidth; x++ {
			img.Set(x, y, bg)
		}
	}

	for i := 0; i < 90; i++ {
		x, y := mrand.IntN(captchaWidth), mrand.IntN(captchaHeight)
		shade := uint8(150 + mrand.IntN(80))
		img.Set(x, y, color.RGBA{shade, shade, uint8(150 + mrand.IntN(90)), 255})
	}

	for i := 0; i < 3; i++ {
		x0, y0 := mrand.IntN(captchaWidth), mrand.IntN(captchaHeight)
		cx, cy := mrand.IntN(captchaWidth), mrand.IntN(captchaHeight)
		x1, y1 := mrand.IntN(captchaWidth), mrand.IntN(captchaHeight)
		ink := color.RGBA{
			uint8(90 + mrand.IntN(90)),
			uint8(90 + mrand.IntN(90)),
			uint8(120 + mrand.IntN(80)),
			255,
		}
		for step := 0.0; step <= 1; step += 0.004 {
			u := 1 - step
			px := int(u*u*float64(x0) + 2*u*step*float64(cx) + step*step*float64(x1))
			py := int(u*u*float64(y0) + 2*u*step*float64(cy) + step*step*float64(y1))
			for dx := 0; dx < 2; dx++ {
				for dy := 0; dy < 2; dy++ {
					if image.Pt(px+dx, py+dy).In(img.Bounds()) {
						img.Set(px+dx, py+dy, ink)
					}
				}
			}
		}
	}

	f, err := opentype.Parse(goregular.TTF)
	if err != nil {
		return img
	}
	face, err := opentype.NewFace(f, &opentype.FaceOptions{
		Size:    26,
		DPI:     72,
		Hinting: font.HintingFull,
	})
	if err != nil {
		return img
	}
	defer face.Close()

	cell := captchaWidth / len(text)
	for i, ch := range text {
		ink := color.RGBA{
			uint8(20 + mrand.IntN(80)),
			uint8(20 + mrand.IntN(80)),
			uint8(60 + mrand.IntN(90)),
			255,
		}
		angle := mrand.Float64()*0.7 - 0.35
		drawGlyphRotated(
			img, ch, face, ink,
			i*cell+cell/2+mrand.IntN(5)-2,
			captchaHeight/2+mrand.IntN(8)-4,
			angle,
		)
	}
	return img
}

func drawGlyphRotated(dst *image.RGBA, ch rune, face font.Face, ink color.Color, cx, cy int, angle float64) {
	adv := font.MeasureString(face, string(ch))
	gw := adv.Ceil() + 10
	gh := 46
	glyph := image.NewRGBA(image.Rect(0, 0, gw, gh))
	d := &font.Drawer{
		Dst:  glyph,
		Src:  image.NewUniform(ink),
		Face: face,
	}
	d.Dot = fixed.P((gw-adv.Ceil())/2, 34)
	d.DrawString(string(ch))

	cos, sin := math.Cos(angle), math.Sin(angle)
	scx, scy := float64(gw)/2, 24.0
	m := f64.Aff3{
		cos, -sin, float64(cx) - cos*scx + sin*scy,
		sin, cos, float64(cy) - sin*scx - cos*scy,
	}
	xdraw.BiLinear.Transform(dst, m, glyph, glyph.Bounds(), xdraw.Over, nil)
}
