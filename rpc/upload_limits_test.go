package rpc

import (
	"testing"

	"github.com/gotd/td/tg"
)

func TestUploadInflightLimits(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	user := newTestUser(t, st, "UploadLimit")
	SetUploadInflightLimits(100, 100, 1)
	t.Cleanup(func() {
		SetUploadInflightLimits(defaultUploadInflightBytes, defaultUploadInflightParts, defaultUploadInflightFiles)
	})

	if _, err := callRPCAsErr(t, d, testSession(user.ID), &tg.UploadSaveFilePartRequest{
		FileID: 9101, FilePart: 0, Bytes: make([]byte, 60),
	}); err != nil {
		t.Fatalf("part 0: %v", err)
	}
	if _, err := callRPCAsErr(t, d, testSession(user.ID), &tg.UploadSaveFilePartRequest{
		FileID: 9101, FilePart: 0, Bytes: make([]byte, 60),
	}); err != nil {
		t.Fatalf("overwrite part 0: %v", err)
	}
	_, err := callRPCAsErr(t, d, testSession(user.ID), &tg.UploadSaveFilePartRequest{
		FileID: 9101, FilePart: 1, Bytes: make([]byte, 60),
	})
	requireRPCError(t, err, "INTERNAL")

	_, err = callRPCAsErr(t, d, testSession(user.ID), &tg.UploadSaveFilePartRequest{
		FileID: 9102, FilePart: 0, Bytes: make([]byte, 10),
	})
	requireRPCError(t, err, "INTERNAL")
}
