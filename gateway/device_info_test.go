package gateway

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/mt"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

var captureClientMsgID int64

func nextClientMsgID() int64 {
	base := time.Now().Unix() << 32
	captureClientMsgID += 4
	if captureClientMsgID < base {
		captureClientMsgID = base + 4
	}
	return captureClientMsgID
}

func newCaptureSession(t *testing.T) (*v1Dispatch, *mtp.Session) {
	t.Helper()
	key := make([]byte, 256)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand key: %v", err)
	}
	id, keyHex := mtp.AuthKeyIDFromKey(key)
	if keyHex == "" {
		t.Fatal("derive auth key id")
	}
	info := mtp.NewAuthKeyInfoWithSalt(id, key, mtp.AuthKeyTypePerm, 1)
	if info == nil {
		t.Fatal("auth key info")
	}
	mgr := mtp.NewSessionManager()
	sess, err := mgr.RegisterAuthKey(info)
	if err != nil {
		t.Fatalf("register auth key: %v", err)
	}
	d := newV1Dispatch(nil, mgr, mtp.NewConnectionBinding(), nil, context.Background(), nil)
	return d, sess
}

func initConnectionFrame(t *testing.T, query bin.Object) []byte {
	t.Helper()
	init := &tg.InitConnectionRequest{
		APIID:          2040,
		DeviceModel:    "MacBookPro18,3",
		SystemVersion:  "macOS 14.4",
		AppVersion:     "10.9.1",
		SystemLangCode: "en",
		LangPack:       "tdesktop",
		LangCode:       "en",
		Query:          query,
	}
	w := mtp.NewTLWriter(512)
	w.WriteUint32(mtp.CtorInvokeWithLayer)
	w.WriteInt32(181)
	w.WriteBytes(encodeTL(t, init))
	return w.Bytes()
}

func encryptClientFrame(t *testing.T, sess *mtp.Session, body []byte, seqNo int32) []byte {
	t.Helper()
	plain := mtp.WriteEnvelope(sess.ServerSalt(), sess.ID, nextClientMsgID(), seqNo, body)
	enc, err := mtp.EncryptData(sess.AuthKey.AuthKey, sess.AuthKey.AuthKeyIDBytes(), plain, mtp.SideClient)
	if err != nil {
		t.Fatalf("encrypt frame: %v", err)
	}
	return enc
}

func assertCapturedDevice(t *testing.T, sess *mtp.Session) {
	t.Helper()
	deviceModel, systemVersion, appVersion, apiID := sess.DeviceInfo()
	if deviceModel != "MacBookPro18,3" || systemVersion != "macOS 14.4" ||
		appVersion != "10.9.1" || apiID != 2040 {
		t.Fatalf("device info = %q %q %q %d", deviceModel, systemVersion, appVersion, apiID)
	}
}

func TestDeviceInfoCapturedFromInitConnection(t *testing.T) {
	d, sess := newCaptureSession(t)
	c := createConnectionState(context.Background(), 1, stubWire{}, 64)
	c.setCodec(stubCodec{})

	body := initConnectionFrame(t, &mt.PingRequest{PingID: 7})
	if err := d.OnEncrypted(c, sess.AuthKey.AuthKeyIDBytes(), encryptClientFrame(t, sess, body, 1), false); err != nil {
		t.Fatalf("OnEncrypted: %v", err)
	}
	assertCapturedDevice(t, sess)

	ping := encodeTL(t, &mt.PingRequest{PingID: 8})
	if err := d.OnEncrypted(c, sess.AuthKey.AuthKeyIDBytes(), encryptClientFrame(t, sess, ping, 1), false); err != nil {
		t.Fatalf("OnEncrypted ping: %v", err)
	}
	assertCapturedDevice(t, sess)
}

func TestDeviceInfoCapturedFromContainer(t *testing.T) {
	d, sess := newCaptureSession(t)
	c := createConnectionState(context.Background(), 2, stubWire{}, 64)
	c.setCodec(stubCodec{})

	inner := initConnectionFrame(t, &mt.PingRequest{PingID: 9})
	w := mtp.NewTLWriter(len(inner) + 32)
	w.WriteUint32(mt.MsgContainerTypeID)
	w.WriteInt32(1)
	w.WriteInt64(nextClientMsgID())
	w.WriteInt32(1)
	w.WriteInt32(int32(len(inner)))
	w.WriteRaw(inner)

	if err := d.OnEncrypted(c, sess.AuthKey.AuthKeyIDBytes(), encryptClientFrame(t, sess, w.Bytes(), 0), false); err != nil {
		t.Fatalf("OnEncrypted container: %v", err)
	}
	assertCapturedDevice(t, sess)
}
