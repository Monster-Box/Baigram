package media

import (
	"bytes"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
)

const avatarStillSize = 640


func GenerateAvatarStill(colors []int) []byte {
	first := uint32(0x5b8def)
	last := uint32(0x53c6a4)
	if len(colors) > 0 {
		first = uint32(colors[0]) & 0xffffff
		last = first
		if len(colors) > 1 {
			last = uint32(colors[len(colors)-1]) & 0xffffff
		}
	}
	img := image.NewRGBA(image.Rect(0, 0, avatarStillSize, avatarStillSize))
	for y := 0; y < avatarStillSize; y++ {
		t := float64(y) / float64(avatarStillSize-1)
		r := uint8(float64((first>>16)&0xff)*(1-t) + float64((last>>16)&0xff)*t)
		g := uint8(float64((first>>8)&0xff)*(1-t) + float64((last>>8)&0xff)*t)
		b := uint8(float64(first&0xff)*(1-t) + float64(last&0xff)*t)
		c := color.RGBA{R: r, G: g, B: b, A: 0xff}
		for x := 0; x < avatarStillSize; x++ {
			img.SetRGBA(x, y, c)
		}
	}
	var buf bytes.Buffer
	_ = png.Encode(&buf, img)
	return buf.Bytes()
}

func PhotoHasVideo(sizesJSON []byte) bool {
	if len(sizesJSON) == 0 {
		return false
	}
	var sizes []Size
	if err := json.Unmarshal(sizesJSON, &sizes); err != nil {
		return false
	}
	for _, size := range sizes {
		switch size.Kind {
		case SizeKindVideo, SizeKindVideoEmojiMarkup, SizeKindVideoStickerMarkup:
			return true
		}
	}
	return false
}
