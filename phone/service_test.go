package phone

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"time"
)

func testProtocol() Protocol {
	return Protocol{UDPP2P: true, UDPReflector: true, MinLayer: 65, MaxLayer: 92, LibraryVersions: []string{"9.0.0"}}
}

func testKeys() (ga, gaHash, gb []byte) {
	ga = make([]byte, 256)
	for i := range ga {
		ga[i] = byte(i + 2)
	}
	sum := sha256.Sum256(ga)
	gaHash = sum[:]
	gb = make([]byte, 256)
	for i := range gb {
		gb[i] = byte(i + 5)
	}
	return ga, gaHash, gb
}

func TestSignalSerializedWithDiscard(t *testing.T) {
	ctx := context.Background()
	svc := NewCallService(Config{})
	_, gaHash, gb := testKeys()
	call, created, err := svc.StartCall(ctx, 1, CallRequest{
		CalleeID: 2, RandomID: 3, GAHash: gaHash, Protocol: testProtocol(),
	})
	if err != nil || !created {
		t.Fatalf("request call created=%v err=%v", created, err)
	}
	if _, err := svc.AnswerCall(ctx, 2, call.ID, call.AccessHash, gb, testProtocol(), SessionRef{}); err != nil {
		t.Fatalf("accept: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	signalDone := make(chan struct{})
	var signalDrop bool
	var signalErr error
	go func() {
		signalDrop, signalErr = svc.ForwardSignal(ctx, 1, call.ID, call.AccessHash, 4, func(int64, SessionRef) {
			close(entered)
			<-release
		})
		close(signalDone)
	}()
	<-entered

	discardDone := make(chan struct{})
	var discardAlready bool
	var discardErr error
	go func() {
		_, discardAlready, discardErr = svc.Hangup(ctx, 1, call.ID, call.AccessHash, DiscardReasonHangup, 0)
		close(discardDone)
	}()
	select {
	case <-discardDone:
		t.Fatal("discard completed while signaling forward was in flight")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	<-signalDone
	<-discardDone
	if signalErr != nil || signalDrop {
		t.Fatalf("first signal drop=%v err=%v", signalDrop, signalErr)
	}
	if discardErr != nil || discardAlready {
		t.Fatalf("discard already=%v err=%v", discardAlready, discardErr)
	}

	forwarded := false
	drop, err := svc.ForwardSignal(ctx, 1, call.ID, call.AccessHash, 4, func(int64, SessionRef) {
		forwarded = true
	})
	if err != nil {
		t.Fatalf("tail signal err=%v", err)
	}
	if !drop || forwarded {
		t.Fatalf("signal after discard drop=%v forwarded=%v, want dropped silently", drop, forwarded)
	}
}

func TestConcurrentAcceptAndDiscard(t *testing.T) {
	ctx := context.Background()
	svc := NewCallService(Config{UserCallLimit: 4})
	_, gaHash, gb := testKeys()
	call, _, err := svc.StartCall(ctx, 10, CallRequest{
		CalleeID: 20, RandomID: 4, GAHash: gaHash, Protocol: testProtocol(),
	})
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	var wg sync.WaitGroup
	results := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, results[i] = svc.AnswerCall(ctx, 20, call.ID, call.AccessHash, gb, testProtocol(), SessionRef{})
		}(i)
	}
	wg.Wait()
	okCount := 0
	for _, err := range results {
		if err == nil {
			okCount++
		} else if !errors.Is(err, ErrCallAccepted) {
			t.Fatalf("accept err=%v, want already accepted", err)
		}
	}
	if okCount != 1 {
		t.Fatalf("concurrent accept succeeded %d times, want 1", okCount)
	}

	var firstAlready, secondAlready bool
	var discardErrs [2]error
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, already, err := svc.Hangup(ctx, 10+int64(i*10), call.ID, call.AccessHash, DiscardReasonHangup, 0)
			discardErrs[i] = err
			if i == 0 {
				firstAlready = already
			} else {
				secondAlready = already
			}
		}(i)
	}
	wg.Wait()
	if discardErrs[0] != nil || discardErrs[1] != nil {
		t.Fatalf("discard errs=%v", discardErrs)
	}
	if firstAlready == secondAlready {
		t.Fatalf("concurrent discard already flags=%v/%v, want one false one true", firstAlready, secondAlready)
	}
}
