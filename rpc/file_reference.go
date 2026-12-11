package rpc

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"time"
)

const fileReferenceWindowSeconds = 3600

var fileReferenceSecret []byte

func SetFileReferenceSecret(secret []byte) {
	if len(secret) == 0 {
		fileReferenceSecret = nil
		return
	}
	fileReferenceSecret = append([]byte(nil), secret...)
}

func currentFileReference(stored []byte) []byte {
	if len(fileReferenceSecret) == 0 || len(stored) == 0 {
		return stored
	}
	return deriveFileReference(stored, time.Now().Unix()/fileReferenceWindowSeconds)
}

func deriveFileReference(stored []byte, window int64) []byte {
	mac := hmac.New(sha256.New, fileReferenceSecret)
	_, _ = mac.Write(stored)
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(window))
	_, _ = mac.Write(buf[:])
	return mac.Sum(nil)
}

func validFileReference(stored, provided []byte) bool {
	if len(fileReferenceSecret) == 0 || len(stored) == 0 {
		return bytes.Equal(stored, provided)
	}
	if len(provided) != sha256.Size {
		return false
	}
	window := time.Now().Unix() / fileReferenceWindowSeconds
	return hmac.Equal(provided, deriveFileReference(stored, window)) ||
		hmac.Equal(provided, deriveFileReference(stored, window-1))
}

func fileReferenceMismatchError() error {
	if len(fileReferenceSecret) > 0 {
		return authErr(400, "FILE_REFERENCE_EXPIRED")
	}
	return authErr(400, "FILE_REFERENCE_INVALID")
}

// checkFileReference rejects an omitted reference only when rotation is enabled,
// so legacy clients keep working while expiry stays enforceable.
func checkFileReference(stored, provided []byte) error {
	if len(provided) == 0 {
		if len(fileReferenceSecret) > 0 {
			return fileReferenceMismatchError()
		}
		return nil
	}
	if !validFileReference(stored, provided) {
		return fileReferenceMismatchError()
	}
	return nil
}
