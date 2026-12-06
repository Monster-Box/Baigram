You is a Coder,You is writing a project for Baigram.

# What is Baigram

A self-hosted, MTProto-compatible instant-messaging server written in Go.

# Authorization rules (first-class)

Authorization is the first requirement for every RPC, above features and compatibility.

- Default deny. Every RPC method is either pre-login (explicit whitelist in `rpc/dispatcher.go`) or authenticated.
- `Dispatcher.Handle` rejects non-whitelisted methods when `sess.UserID() == 0` with `401 AUTH_KEY_UNREGISTERED`.
- An auth key authenticates the session only. It never authorizes a resource. Even a logged-in auth key must pass per-request, per-resource authorization.
- Prevent horizontal privilege escalation and lateral movement: user A must never read or mutate user B's data by passing B's `user_id`, `peer_id` or `access_hash`. Treat every client-supplied ID as the target to authorize, never as the actor.
- Every business handler must call `requireUser(ctx)` and perform resource-level authorization: peer ownership, dialog membership, channel/supergroup membership and admin rights, message ownership, file access. Use `requireSameUser` for self-only operations.
- Login is not permission to read any peer. Never trust client-supplied `user_id`, `peer_id`, `auth_key_id` or `access_hash` as identity; resolve identity from the session and verify access against the store.
- Adding a method to the pre-login whitelist requires explicit review.
- Every new business handler needs a cross-user denial test (user A must not reach user B's resource). A handler without an authorization check is not mergeable.