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

# RPC errors (official strings only)

Clients branch on the exact RPC error string, so an invented variant is a bug even when the numeric code is right.

- Use only error names defined by Telegram, never hand-made ones. Check the gobd fork before writing any error:
  - `go list -m -f '{{.Dir}}' github.com/gotd/td` resolves the gobd module directory.
  - `tg/tl_errors_gen.go` holds the official constants (e.g. `ErrFirstnameInvalid = "FIRSTNAME_INVALID"`).
  - The method's generated file `tg/tl_<method>_gen.go` documents its "Possible errors" block.
- Known traps: `FIRSTNAME_INVALID` and `LASTNAME_INVALID` (no underscore between first/last and name), `ABOUT_TOO_LONG`, `BAD_REQUEST` (not `REQUEST_INVALID`), `AUTH_KEY_UNREGISTERED` for a missing or unregistered auth key (401), `INTERNAL` (not `INTERNAL_SERVER_ERROR`) for a generic 500, `NOT_FOUND` (404, not `NOT_IMPLEMENTED`) for a method the server does not implement.
- `500` infrastructure errors such as `AUTH_STORE_UNAVAILABLE` are project-custom and allowed only for server-side failures.
- Every handler test that expects a client-visible error must assert the exact message string, not just the numeric code.
