package rpc

import (
	"context"
	"strings"
	"testing"

	"github.com/Monster-Box/Baigram/database"
)

func TestAPIAppValidationUsesDatabase(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := newContactsDispatcher(t, st)
	d.SetAPIAppStore(st)

	app := &database.DeveloperApp{Title: "validator-test", Platform: "tooling"}
	if err := st.SaveDeveloperApp(ctx, 0, app); err != nil {
		t.Fatalf("create app: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DeleteDeveloperApp(context.Background(), app.APIID)
	})

	if !d.apiAllowed(ctx, int(app.APIID), app.APIHash) {
		t.Fatal("valid app rejected")
	}
	if !d.apiAllowed(ctx, int(app.APIID), strings.ToUpper(app.APIHash)) {
		t.Fatal("hash comparison must be case-insensitive")
	}
	if d.apiAllowed(ctx, int(app.APIID), "ffffffffffffffffffffffffffffffff") {
		t.Fatal("wrong hash accepted")
	}
	if d.apiAllowed(ctx, 999999999, app.APIHash) {
		t.Fatal("unknown app id accepted")
	}
	if d.apiAllowed(ctx, int(app.APIID), "") {
		t.Fatal("empty hash accepted")
	}
}
