package database

import (
	"context"
	"strconv"
	"testing"
)

func TestDeveloperAppsSeedAndCRUD(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()

	if err := st.SeedDeveloperApps(ctx); err != nil {
		t.Fatalf("seed again: %v", err)
	}
	seeded, found, err := st.GetDeveloperApp(ctx, 4)
	if err != nil || !found {
		t.Fatalf("seeded app 4: %v found=%v", err, found)
	}
	if seeded.APIHash != "014b35b6184100b085b0d0572f9b5103" {
		t.Fatalf("seeded hash: %s", seeded.APIHash)
	}

	app := &DeveloperApp{Title: "unit-test-app", ShortName: "unit", Platform: "tooling"}
	if err := st.SaveDeveloperApp(ctx, 0, app); err != nil {
		t.Fatalf("create app: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DeleteDeveloperApp(context.Background(), app.APIID)
	})
	if app.APIID <= 0 || len(app.APIHash) != 32 {
		t.Fatalf("generated credentials: %d %q", app.APIID, app.APIHash)
	}
	got, found, err := st.GetDeveloperApp(ctx, app.APIID)
	if err != nil || !found || got.Title != "unit-test-app" {
		t.Fatalf("get created app: %v found=%v %#v", err, found, got)
	}

	got.Title = "unit-test-app-2"
	got.APIHash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	if err := st.SaveDeveloperApp(ctx, app.APIID, got); err != nil {
		t.Fatalf("update app: %v", err)
	}
	updated, found, err := st.GetDeveloperApp(ctx, app.APIID)
	if err != nil || !found || updated.Title != "unit-test-app-2" || updated.APIHash != got.APIHash {
		t.Fatalf("updated app: %v found=%v %#v", err, found, updated)
	}

	items, total, err := st.ListDeveloperApps(ctx, strconv.FormatInt(int64(app.APIID), 10), 1, 20)
	if err != nil || total < 1 || len(items) < 1 {
		t.Fatalf("list apps: %v total=%d items=%d", err, total, len(items))
	}

	deleted, err := st.DeleteDeveloperApp(ctx, app.APIID)
	if err != nil || !deleted {
		t.Fatalf("delete app: %v %v", err, deleted)
	}
	if _, found, _ := st.GetDeveloperApp(ctx, app.APIID); found {
		t.Fatal("deleted app still visible")
	}
}

func TestDeveloperAppValidation(t *testing.T) {
	if ValidAPIHash("014b35b6184100b085b0d0572f9b5103") != true {
		t.Fatal("valid hash rejected")
	}
	if ValidAPIHash("xyz") || ValidAPIHash("") || ValidAPIHash("014b35b6184100b085b0d0572f9b510") {
		t.Fatal("invalid hash accepted")
	}
	st := openMediaTestStore(t)
	ctx := context.Background()
	app := &DeveloperApp{APIID: 123456789, APIHash: "not-a-hash"}
	if err := st.SaveDeveloperApp(ctx, 0, app); err == nil || err.Error() != "API_HASH_INVALID" {
		t.Fatalf("invalid hash error: %v", err)
	}
}
