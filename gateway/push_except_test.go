package gateway

import (
	"bytes"
	"context"
	"testing"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

func TestPushToUserExceptSession(t *testing.T) {
	d := newV1Dispatch(nil, mtp.NewSessionManager(), mtp.NewConnectionBinding(), nil, context.Background(), discardLogger())
	key := bytes.Repeat([]byte{0x71}, 256)
	_, keyHex := mtp.AuthKeyIDFromKey(key)
	if keyHex == "" {
		t.Fatal("derive auth key id")
	}
	sess, err := d.sessions.RegisterStored(mtp.StoredAuthKey{AuthKeyIDHex: keyHex, AuthKey: key, UserID: 42, KeyType: mtp.AuthKeyTypePerm})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	c1 := createConnectionState(context.Background(), 1, stubWire{}, 8)
	c2 := createConnectionState(context.Background(), 2, stubWire{}, 8)
	d.claimSession(c1, sess, 11)
	d.claimSession(c2, sess, 12)

	obj := &tg.UpdateNewAuthorization{Hash: 1}
	if n := d.pushToUserExceptSession(42, keyHex, 11, obj); n != 1 {
		t.Fatalf("exclude session 11 pushed %d, want 1", n)
	}
	if n := d.pushToUserExceptSession(42, keyHex, 99, obj); n != 2 {
		t.Fatalf("unknown exclude session pushed %d, want 2", n)
	}
	if n := d.pushToUserExceptSession(43, keyHex, 11, obj); n != 0 {
		t.Fatalf("other user pushed %d, want 0", n)
	}
}

func TestPushToUserExceptSessionMatchesIdentityKey(t *testing.T) {
	d := newV1Dispatch(nil, mtp.NewSessionManager(), mtp.NewConnectionBinding(), nil, context.Background(), discardLogger())
	tempKey := bytes.Repeat([]byte{0x72}, 256)
	permKey := bytes.Repeat([]byte{0x73}, 256)
	_, tempHex := mtp.AuthKeyIDFromKey(tempKey)
	_, permHex := mtp.AuthKeyIDFromKey(permKey)
	sess, err := d.sessions.RegisterStored(mtp.StoredAuthKey{AuthKeyIDHex: tempHex, AuthKey: tempKey, UserID: 42, KeyType: mtp.AuthKeyTypeTemp})
	if err != nil {
		t.Fatalf("register temp session: %v", err)
	}
	sess.SetIdentityKeyHex(permHex)
	c := createConnectionState(context.Background(), 1, stubWire{}, 8)
	d.claimSession(c, sess, 21)

	obj := &tg.UpdateNewAuthorization{Hash: 2}
	if n := d.pushToUserExceptSession(42, permHex, 21, obj); n != 0 {
		t.Fatalf("identity key exclude pushed %d, want 0", n)
	}
	if n := d.pushToUserExceptSession(42, tempHex, 21, obj); n != 0 {
		t.Fatalf("temp key exclude pushed %d, want 0", n)
	}
	if n := d.pushToUserExceptSession(42, tempHex, 22, obj); n != 1 {
		t.Fatalf("other session pushed %d, want 1", n)
	}
}

func TestPushPhoneCallUpdateToSessionAndExclude(t *testing.T) {
	d := newV1Dispatch(nil, mtp.NewSessionManager(), mtp.NewConnectionBinding(), nil, context.Background(), discardLogger())
	tempKey := bytes.Repeat([]byte{0x74}, 256)
	permKey := bytes.Repeat([]byte{0x75}, 256)
	_, tempHex := mtp.AuthKeyIDFromKey(tempKey)
	_, permHex := mtp.AuthKeyIDFromKey(permKey)
	sess, err := d.sessions.RegisterStored(mtp.StoredAuthKey{AuthKeyIDHex: tempHex, AuthKey: tempKey, UserID: 42, KeyType: mtp.AuthKeyTypeTemp})
	if err != nil {
		t.Fatalf("register temp session: %v", err)
	}
	sess.SetIdentityKeyHex(permHex)
	c1 := createConnectionState(context.Background(), 1, stubWire{}, 8)
	c2 := createConnectionState(context.Background(), 2, stubWire{}, 8)
	d.claimSession(c1, sess, 31)
	d.claimSession(c2, sess, 32)

	phoneUpdate := &tg.Updates{
		Updates: []tg.UpdateClass{&tg.UpdatePhoneCall{
			PhoneCall: &tg.PhoneCallWaiting{
				Video:         true,
				ID:            9001,
				AccessHash:    77,
				Date:          1700000000,
				AdminID:       42,
				ParticipantID: 43,
				Protocol:      tg.PhoneCallProtocol{MinLayer: 65, MaxLayer: 92, LibraryVersions: []string{"9.0.0"}},
			},
		}},
		Users: []tg.UserClass{},
		Chats: []tg.ChatClass{},
		Date:  1700000000,
		Seq:   0,
	}
	if n := d.pushToSession(42, permHex, 31, phoneUpdate); n != 1 {
		t.Fatalf("pushToSession phone update via identity key sent %d, want 1", n)
	}
	if n := d.pushToUserExceptSession(42, tempHex, 31, phoneUpdate); n != 1 {
		t.Fatalf("except session 31 sent %d, want 1", n)
	}
	if n := d.pushToUserExceptSession(42, permHex, 31, phoneUpdate); n != 1 {
		t.Fatalf("except via identity key sent %d, want 1", n)
	}
}

func phonePushViews() []tg.PhoneCallClass {
	ga := make([]byte, 32)
	gb := make([]byte, 256)
	gb[0] = 1
	proto := tg.PhoneCallProtocol{MinLayer: 65, MaxLayer: 92, LibraryVersions: []string{"9.0.0"}}
	proto.SetUDPP2P(true)
	return []tg.PhoneCallClass{
		&tg.PhoneCallRequested{Video: true, ID: 1, AccessHash: 2, Date: 3, AdminID: 4, ParticipantID: 5, GAHash: ga, Protocol: proto},
		&tg.PhoneCallWaiting{ID: 1, AccessHash: 2, Date: 3, AdminID: 4, ParticipantID: 5, Protocol: proto, ReceiveDate: 4},
		&tg.PhoneCallAccepted{ID: 1, AccessHash: 2, Date: 3, AdminID: 4, ParticipantID: 5, GB: gb, Protocol: proto},
		&tg.PhoneCall{
			P2PAllowed: true, Video: true, ConferenceSupported: true,
			ID: 1, AccessHash: 2, Date: 3, AdminID: 4, ParticipantID: 5,
			GAOrB: gb, KeyFingerprint: 9, Protocol: proto,
			Connections: []tg.PhoneConnectionClass{&tg.PhoneConnectionWebrtc{
				Turn: true, ID: 2, IP: "203.0.113.1", Port: 12400, Username: "u", Password: "p",
			}},
			StartDate: 4,
		},
		&tg.PhoneCallDiscarded{Video: true, ID: 1, Reason: &tg.PhoneCallDiscardReasonHangup{}, Duration: 10},
	}
}

func TestPhoneUpdatesEncodeAcrossLayers(t *testing.T) {
	d := newV1Dispatch(nil, mtp.NewSessionManager(), mtp.NewConnectionBinding(), nil, context.Background(), discardLogger())
	key := bytes.Repeat([]byte{0x76}, 256)
	_, keyHex := mtp.AuthKeyIDFromKey(key)
	sess, err := d.sessions.RegisterStored(mtp.StoredAuthKey{AuthKeyIDHex: keyHex, AuthKey: key, UserID: 42, KeyType: mtp.AuthKeyTypePerm})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	c := createConnectionState(context.Background(), 1, stubWire{}, 128)
	d.claimSession(c, sess, 41)
	layers := []layerx.Layer{layerx.L228, layerx.L229, layerx.L230, layerx.L231, layerx.L232, layerx.L233}
	for _, layer := range layers {
		sess.SetLayer(int32(layer))
		for _, view := range phonePushViews() {
			upd := &tg.Updates{
				Updates: []tg.UpdateClass{&tg.UpdatePhoneCall{PhoneCall: view}},
				Users:   []tg.UserClass{},
				Chats:   []tg.ChatClass{},
				Date:    1700000000,
				Seq:     0,
			}
			if n := d.pushToSession(42, keyHex, 41, upd); n != 1 {
				t.Fatalf("layer %d phone call %T pushed %d, want 1", layer, view, n)
			}
		}
		sig := &tg.Updates{
			Updates: []tg.UpdateClass{&tg.UpdatePhoneCallSignalingData{PhoneCallID: 1, Data: []byte("sdp")}},
			Users:   []tg.UserClass{},
			Chats:   []tg.ChatClass{},
			Date:    1700000000,
			Seq:     0,
		}
		if n := d.pushToSession(42, keyHex, 41, sig); n != 1 {
			t.Fatalf("layer %d signaling update pushed %d, want 1", layer, n)
		}
	}
}
