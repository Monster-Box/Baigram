package rpc

import "context"

func requireUser(ctx context.Context) (int64, error) {
	sess := rpcSession(ctx)
	if sess == nil || sess.UserID() == 0 {
		return 0, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	return sess.UserID(), nil
}

func requireSameUser(ctx context.Context, userID int64) error {
	me, err := requireUser(ctx)
	if err != nil {
		return err
	}
	if me != userID {
		return authErr(400, "PEER_ID_INVALID")
	}
	return nil
}
