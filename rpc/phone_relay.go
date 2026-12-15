package rpc

import (
	"context"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/phone"
)

func (d *Dispatcher) phoneCallPrivacyP2P(ctx context.Context, st *database.Store, callerID, calleeID int64) bool {
	if d.callForceRelay || st == nil || callerID == 0 || calleeID == 0 || callerID == calleeID {
		return false
	}
	callerHasCallee, err := st.IsContact(ctx, callerID, calleeID)
	if err != nil || !callerHasCallee {
		return false
	}
	calleeHasCaller, err := st.IsContact(ctx, calleeID, callerID)
	if err != nil || !calleeHasCaller {
		return false
	}
	calleeAllows, err := d.canViewPrivacy(ctx, st, calleeID, callerID, database.PrivacyKeyPhoneP2P)
	if err != nil || !calleeAllows {
		return false
	}
	callerAllows, err := d.canViewPrivacy(ctx, st, callerID, calleeID, database.PrivacyKeyPhoneP2P)
	if err != nil || !callerAllows {
		return false
	}
	return true
}

func (d *Dispatcher) phoneRelayConnections(callerID int64) []phone.Connection {
	if d == nil || d.calls == nil {
		return nil
	}
	return d.calls.RelayConnections(callerID)
}
