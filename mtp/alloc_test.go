package mtp

import "testing"

func TestEncryptDecryptAllocationBudget(t *testing.T) {
	key := make([]byte, 256)
	for i := range key {
		key[i] = byte(i)
	}
	id := make([]byte, 8)
	plain := make([]byte, 256)

	encAllocs := testing.AllocsPerRun(50, func() {
		if _, err := EncryptData(key, id, plain, SideServer); err != nil {
			t.Fatal(err)
		}
	})
	if encAllocs > 4 {
		t.Fatalf("EncryptData allocs = %.1f, want <= 4", encAllocs)
	}

	enc, err := EncryptData(key, id, plain, SideServer)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	decAllocs := testing.AllocsPerRun(50, func() {
		if _, err := DecryptData(key, enc, SideServer); err != nil {
			t.Fatal(err)
		}
	})
	if decAllocs > 4 {
		t.Fatalf("DecryptData allocs = %.1f, want <= 4", decAllocs)
	}
}

func TestTransportEncodeIntoReusesScratch(t *testing.T) {
	codec := newIntermediateCodec(nil)
	payload := make([]byte, 1024)
	scratch := make([]byte, 0, 4+len(payload))
	allocs := testing.AllocsPerRun(50, func() {
		b, err := codec.EncodeInto(payload, scratch[:0])
		if err != nil {
			t.Fatal(err)
		}
		if len(b) != 4+len(payload) {
			t.Fatalf("len = %d", len(b))
		}
	})
	if allocs != 0 {
		t.Fatalf("EncodeInto allocs = %.1f, want 0 with reusable scratch", allocs)
	}
}
