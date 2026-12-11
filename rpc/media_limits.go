package rpc

import (
	"context"

	"github.com/Monster-Box/Baigram/database"
)

const maxFileBytes = int64(2) << 30

const maxPhotoPixels = int64(50) << 20

const (
	defaultUploadInflightBytes = int64(2) << 30
	defaultUploadInflightParts = 8192
	defaultUploadInflightFiles = 16
)

var (
	uploadQuotaBytes    int64
	uploadInflightBytes = defaultUploadInflightBytes
	uploadInflightParts = defaultUploadInflightParts
	uploadInflightFiles = defaultUploadInflightFiles
)

func SetUploadQuotaBytes(n int64) {
	if n > 0 {
		uploadQuotaBytes = n
	}
}

func SetUploadInflightLimits(bytes int64, parts, files int) {
	uploadInflightBytes = bytes
	uploadInflightParts = parts
	uploadInflightFiles = files
}

func (d *Dispatcher) checkUploadInflight(ctx context.Context, st *database.Store, userID, fileID int64, part, add int) error {
	used, partCount, fileCount, err := st.UploadUsage(ctx, userID)
	if err != nil {
		return err
	}
	slotSize, slotExists, fileParts, err := st.UploadPartSlot(ctx, userID, fileID, part)
	if err != nil {
		return err
	}
	used -= slotSize

	byteLimit := uploadInflightBytes
	if uploadQuotaBytes > 0 && (byteLimit <= 0 || uploadQuotaBytes < byteLimit) {
		byteLimit = uploadQuotaBytes
	}
	if byteLimit > 0 && used+int64(add) > byteLimit {
		return authErr(500, "INTERNAL")
	}
	nextParts := partCount
	if !slotExists {
		nextParts++
	}
	if uploadInflightParts > 0 && nextParts > uploadInflightParts {
		return authErr(500, "INTERNAL")
	}
	nextFiles := fileCount
	if fileParts == 0 {
		nextFiles++
	}
	if uploadInflightFiles > 0 && nextFiles > uploadInflightFiles {
		return authErr(500, "INTERNAL")
	}
	return nil
}

func (d *Dispatcher) checkUploadFileSize(ctx context.Context, st *database.Store, userID, fileID int64, add int) error {
	size, err := st.UploadFileSize(ctx, userID, fileID)
	if err != nil {
		return err
	}
	if size+int64(add) > maxFileBytes {
		return authErr(400, "FILE_PART_SIZE_INVALID")
	}
	return nil
}
