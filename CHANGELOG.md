# Changelog

All notable changes to event-sauce are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
This project has not yet reached 1.0, so breaking changes are called out
explicitly rather than gated behind a major version bump.

## [Unreleased]

### Breaking Changes

- **`PolicyContext`'s loads require a serializable aggregate.** `load`,
  `load_as`, `load_any`, `load_any_as` and `load_deleted` now require the
  aggregate and its deleted state to implement `serde::Serialize`, as the
  repositories already did, since a load may write a fresh snapshot.

- **The request span of `CorrelationLayer` is `HTTP request`.** The
  `request` span it opened with the `tracing` feature is now an
  `HTTP request` server span named `<METHOD> <route>` by the matched route,
  carrying `http.request.method`, `http.route`,
  `http.response.status_code` and `request_id`, and marked as failed on a
  `5xx`. A filter or a test that names the `request` span names
  `HTTP request` instead. The `tracing` feature now turns on axum's
  `matched-path`.
- **Policy causation merges into events that carry metadata.** An event
  recorded with `apply_with_metadata` used to keep its metadata untouched
  when a policy committed it, so it lost the cascade tracking. It now
  keeps every field it set and gains the ones it lacks: correlation id,
  tenant, command, correlation path, additional keys, and the causation id
  and chain together, the latter only when it set neither.
- **`EventMetadata::additional` is an object map.** Its type is
  `Option<serde_json::Map<String, Value>>`, so its root is always a string to
  value map and the keys of an event context sit directly at that root. Data
  written by older code with a non-object value loads as
  `{"value": <original>}` on every path (JSON deserialization and the
  Postgres read path alike), and `null` loads as `None`;
  `additional_from_value` applies that rule.
- **`EventMetadata` gained public fields.** `tenant`, `command` and
  `correlation_path` are new, and the struct is not `#[non_exhaustive]`:
  code that builds it with a struct literal must add
  `..EventMetadata::new()`.
- **Policy reactions ignore the ambient event context.** They run in a
  root context seeded from the source event, whatever context surrounds
  `PolicyRunner`.
- **Correlation ids are strings.** `EventMetadata::correlation_id` is now
  `Option<String>`, `with_correlation_id` takes `impl Into<String>`, and
  `child_metadata` falls back to the parent event id rendered as a string.
  `EventEnvelope::with_causation` is removed in favour of
  `EventMetadata::child_metadata` / `fill_missing_from` (or
  `with_metadata(..)`). Stored JSON with a UUID-shaped or null
  `correlation_id` still deserializes. On Postgres, `migrate()` converts
  the `events.correlation_id` column from `UUID` to `TEXT`, which rewrites
  the events table under an `ACCESS EXCLUSIVE` lock: run it in a
  maintenance window on a large table. The previous release cannot decode
  a `TEXT` `correlation_id`, so every read of an old instance fails once
  the column is converted: stop the old instances before `migrate()`, then
  start the new version, or first roll out a version that decodes both.
- **`PolicyRunner::process_pending` returns `PolicyRunOutcome`, not
  `usize`.** `process_pending` now takes a per-policy lease (see Fixed,
  below), and a standby worker that currently holds none of them needs to
  be told apart from one that simply had nothing pending — both used to
  look like `Ok(0)`. `PolicyRunOutcome::Completed(usize)` carries the old
  count; `PolicyRunOutcome::Busy` is returned exactly when policies are
  registered but none of their leases could be acquired. Replace
  `let n = runner.process_pending().await?;` with
  `let n = runner.process_pending().await?.processed();` to keep the old
  count-only behavior, or match on the outcome to tell a busy standby apart
  from an idle one.
- **`AggregateRoot::restore` replaces `from_snapshot`, takes a
  `StoredVersion`, and can fail.** It's generic over whatever shape a store
  hands back: `AggregateRoot::restore(version, stored)` converts `stored`
  into the entity through `TryFrom`, returning a conversion failure as is.
  Passing the entity itself, or any type the entity implements `From` for,
  can never fail — its error type is `Infallible`, so the result
  destructures irrefutably on stable:
  `let Ok(root) = AggregateRoot::<A>::restore(version, entity);` — which is
  what every `Repository` does today, whatever the backing store —
  event-sourced snapshot-plus-tail or a state-stored row. The turbofish can
  go only where something downstream already pins `A`. `version` is a
  `StoredVersion`, a version of at least 1, the least a saved aggregate can
  have: convert the version read from storage with
  `StoredVersion::try_from(version)?`, which refuses a lower one with
  `InvalidStoredVersion` (it converts into
  `Error::InvalidState`, so `?` works in a function returning
  `event_sauce::Result`), or pass `StoredVersion::FIRST`. Callers building a
  root from a rehydrated entity replace `AggregateRoot::from_snapshot(..)`
  with `let Ok(root) = AggregateRoot::<A>::restore(version, entity);`.
- **A stored version below 1 is refused on load.** A state-stored row saved
  at such a version now fails `load`/`load_any`/`load_deleted` with an
  `Error::InvalidState` naming the aggregate type and id: the row is the
  source of truth, so it has to be repaired in place. An event-store
  snapshot at such a version is a cache miss instead: it is discarded and
  the aggregate is rebuilt by replaying its events.
- **Commands take their instant as a parameter, by default.** A command
  generated by `command_handler!` now takes every field of its event,
  instants included, unless the command is annotated `@clock`, in which case
  a `timestamp` field is stamped from `Utc::now()` as before. Add `@clock` to
  keep the old wall-clock-stamped behavior, or pass the instant explicitly.
- **`Repository` is dyn-compatible, and implementors take an `EntityId`.**
  `Box<dyn Repository<A>>` / `Arc<dyn Repository<A>>` now work, because the
  typed-id conveniences (`load`, `load_any`, `load_deleted`, `modify`,
  `create_with`, `create_with_id_and`, `exists`, `get_version`, …) moved
  behind a `where Self: Sized` bound and delegate to new `EntityId`-only
  methods that aren't. **Implementors break:** provide `load_by_id`,
  `load_any_by_id`, and `load_deleted_by_id` instead of the old generic
  `load`/`load_any`/`load_deleted` (`exists_by_id` and `version_by_id` have
  defaults built on `load_any_by_id`, so they're optional to override). A
  caller holding a concrete repository type is unaffected; a caller holding
  `dyn Repository<A>` calls the `*_by_id` methods directly, since the
  `Sized`-bound typed-id methods aren't available on it.
- **An event refused before `apply` no longer poisons the aggregate root —
  through `apply`/`apply_with_actor`.**
  `AggregateRoot::apply`/`apply_with_actor` now distinguish a pre-validation
  refusal (nothing mutated, caught by `EventApplicator::validate_only`) from
  a failure that already ran the apply closure: only the latter poisons the
  root. `define_events!` and `#[derive(Event)]` both generate
  `validate_only` — from `@validate` and from each variant's
  `ApplyEvent::validate` respectively — so the split is the same whichever
  of the two defines the event. Only a fully hand-written `EventApplicator`
  impl that leaves `validate_only` at its default `Ok(())` still poisons on
  *every* failure, mutated or not. `apply_with_metadata` also still poisons
  on every failure — it calls `dispatch` directly and never calls
  `validate_only`. A caller that did `let _ = aggregate.command(..)` to
  absorb an expected refusal through `apply`/`apply_with_actor` can now keep
  using the aggregate afterward, where it previously had to discard and
  reload it. Poisoning still means `Error::InvalidState` on the next
  commit/save — see
  [aggregate_root.rs](crates/event-sauce-core/src/aggregate_root.rs) for the
  precise rule (only the commit/save path checks it; further `apply*`/
  `apply_delete*` calls do not). A derived or `define_events!` event now
  runs `ApplyEvent::validate` twice per `apply`/`apply_with_actor` call —
  once through `validate_only`, again inside `dispatch` — so `validate`
  must be pure and deterministic.
- **`dispatch_policies_to_outbox`'s checkpoint and lease move from one name
  per policy set to one name per policy**
  (`__policy_outbox_dispatcher:{policy}`). Each policy's lease is now
  acquired and dispatched independently; the call returns `Busy` only when
  *none* of them could be held, where it previously returned `Busy`/
  `Completed` for the whole set together. **Upgrade effect:** on first run
  after upgrading, each policy's new `__policy_outbox_dispatcher:{policy}`
  checkpoint is seeded once from the old shared `__policy_outbox_dispatcher`
  row, so an existing dispatcher resumes every policy right where the
  shared dispatcher had stopped — no backfill, no re-enqueue. The legacy row
  is never written again after that, only read: a policy added *later*, on
  a deployment that has ever run the shared dispatcher, is also seeded from
  that same frozen position; a deployment that never had a legacy row
  starts it from genesis instead. Either way, **this is that policy's
  first delivery of every event since its starting point, not a replay** —
  its handler runs for that whole history, which can be substantial on a
  long-lived log. To start a newly registered policy at the current head
  instead, pre-seed its `__policy_outbox_dispatcher:{policy}` checkpoint
  before the first call that names it; seeding never overwrites an
  existing row. A *re*scan of a policy already past its starting point is
  a different matter and is idempotent *only while the resulting `done`
  rows are still in the outbox*: `UNIQUE(policy_name, event_id)` with `ON
  CONFLICT DO NOTHING` makes re-enqueuing an already-processed event a
  no-op. Once [`prune_done`](#added) has removed those rows, a rescan
  re-delivers the event and re-runs its handler.
- **`mark_failed` on both outboxes now takes a `BackoffPolicy`** and sets the
  row's `locked_until` into the future (exponential, capped, jittered)
  instead of clearing it, so a transient failure no longer lets every
  polling worker hot-loop-retry the same rows on the next sweep.
  `StateOutboxDispatcher` gained `with_backoff` (default: 1s base, 5 minute
  cap, 50% jitter). Callers passing their own retry loop around `mark_failed`
  should account for the new backoff delay before a row becomes claimable
  again.
- **`mark_done` and `mark_failed` on both outboxes now take the claiming
  `worker_id` and return `Result<AckOutcome>`** instead of `Result<()>`.
  `AckOutcome::Fenced` means the ack was fenced out — the caller's claim on
  that row already expired and was reclaimed by another worker, so the row
  was left untouched. Callers must pass their worker id and handle the
  outcome, typically by treating `Fenced` as "someone else owns this row
  now" rather than as an error.
- **`EveryNEvents` wraps a `NonZeroU32`**, not a public `u32` tuple field, so
  `EveryNEvents(0)` can no longer be constructed at all — it previously
  compiled and only panicked later, inside the commit path, on first use.
  Construct it with `EveryNEvents::new(NonZeroU32)` or the fallible
  `EveryNEvents::try_new(u32)`.
- **`CryptoKeyStore` gains `get_or_insert_key`**, an atomic
  insert-if-absent operation with no default body: every implementor
  (custom key stores included) must now provide one (e.g. a `HashMap::entry`
  under one write lock, or `INSERT ... ON CONFLICT ... RETURNING`), so
  concurrent first commits of the same aggregate converge on one key
  instead of racing. Custom stores must also meet the wider shredding
  contract this release adds: `get_or_insert_key` MUST refuse a shredded
  aggregate atomically, returning `Error::key_not_found` and inserting
  nothing, in the same step as the insert-if-absent check; `delete_key`
  must leave that shredded state observable instead of just removing the
  row; and `upsert_key` clears the marker (an explicit key rotation always
  un-shreds). "Has a key" and "is shredded" are mutually exclusive states
  a store must never let a reader observe both of at once. Added:
  `CryptoKeyStore::is_shredded` — a fast-path hint for a caller that wants
  to reject a shredded aggregate before doing any encryption work; it
  defaults to `false`, so a store that tracks shredding only through
  `get_or_insert_key`'s refusal should override it to answer truthfully.
- **Test fixtures are no longer part of the public API** of
  `event-sauce-core`. A crate depending on them directly (rather than
  through the normal store/repository API) needs to vendor or reimplement
  whatever it used.
- **The `crypto` feature is opt-in everywhere, not just on the facade.**
  `event-sauce-memory` and `event-sauce-postgres` no longer default to
  installing `Aes256GcmProvider`: `crypto` moved out of both crates' default
  features. A crate depending on `event-sauce-memory` or
  `event-sauce-postgres` directly, with default features, that commits or
  loads an encrypted aggregate now gets
  `InvalidState("Encrypted aggregate requires crypto_provider")` where it
  previously got a provider for free. Enable the `crypto` feature on
  whichever entry point you depend on, or pass `.crypto_provider(...)`
  explicitly on the builder, to keep the old behavior.
- **The memory backend now honors the `event-sourcing`/`state-store`
  feature flags it's paired with**, instead of always compiling both.
  `event-sauce = { default-features = false, features = ["memory"] }` now
  exports nothing from `event_sauce::memory`; add `event-sourcing` and/or
  `state-store` to get `InMemoryEventStore`/`InMemoryStateStore` back. With
  default features (which include both), nothing changes. (`event-sauce-postgres`
  still requires both core features regardless of which facade flag is
  enabled — its state store calls into the event store for claim
  enforcement, so the two aren't separable yet.)

### Added

- New crate `event-sauce-telemetry` (facade feature `telemetry`, re-exported
  as `event_sauce::telemetry`): with its `export` feature, `init` installs
  the console log and, when `OTEL_EXPORTER_OTLP_ENDPOINT` is set, an OTLP
  export of traces and logs over HTTP protobuf with the W3C propagator;
  `Telemetry` (`from_env`, `with_exporters`, `layer`, `force_flush`,
  `shutdown`), `console_layer` and `install` are its pieces.
  `propagation::{inject, join, install_propagator}` carry a trace across
  processes in a string map. `redact::{RedactingProcessor, RedactingLogProcessor, ConsoleFields}`
  keep the raw URL of a request out of exported spans, log records and the
  console. Its `testing` feature brings `SpanLog`, `InMemoryTelemetry`,
  `ConsoleLog` and `attribute`. See `docs/telemetry.md`.
- `Traced<S>` (`event-sauce-core`, `event-sourcing`) wraps an `EventStore`
  or a `TransactionalStore` and opens an `event_store.<operation>` span per
  call a request makes, and a `uow.commit` span per atomic commit, with
  aggregate types and counts only.
- The Postgres projection runner opens a `projection` span per non-empty
  batch it applies, exported as `projection.<NAME>`.
- `event-sauce-axum` gains an `otel` feature: the `HTTP request` span joins
  the trace of an incoming `traceparent`.
- `event-sauce-auth` gains an `oauth` feature (facade feature `auth-oauth`):
  `OAuthProvider` sends the browser to a consent page and turns the code it
  comes back with into the `FederatedAccount` the provider vouches for, with
  the `OAuthState`, `PkceVerifier` and `AuthorizationCode` a flow carries (the
  state compares in constant time and no secret prints in `Debug`), and
  `event-sauce-axum` gains an `oauth` feature (facade feature `axum-oauth`):
  `OAuthSignIn` starts the flow and runs its callback, which checks the state
  and the PKCE verifier, signs the account in through the TOTP code step its
  route asks for, links it to the signed-in user (`start_link`, with a
  `LinkProof` valid for ten minutes and for that flow only, used once) or
  claims it for an anonymous one (`mark_claim`, ended by the next callback
  whatever its outcome). The application keeps whose account an identity is
  behind `OAuthAccounts` and renders every step through `OAuthPages`.

- `event-sauce-auth::ResetTokenHash::verify_until` checks a reset token against
  an absolute expiry, hash first and in constant time, and `event-sauce-axum`
  gains a `reset` feature (facade feature `axum-reset`): `PasswordReset` runs
  the HTTP side of a reset by emailed link. `request` throttles the client and
  answers the same page at once, whatever the login, while a spawned task
  finds the account, records a token and mails the link, built from a
  configured `PublicOrigin` and never from `Host`; `page` checks a link
  without using it, and every failure is one invalid link; `redeem` hashes the
  password, has the application consume the reset and set it in one step, and
  signs the user in along its route, so a user with a second factor signs in
  again. The application keeps the reset in its own aggregate behind
  `ResetAccounts`, sends the mail through `ResetMailer` and renders every step
  through `ResetPages`.

- `event-sauce-auth::otpauth_uri` builds the `otpauth://totp/` URI an
  authenticator app reads for a `TotpSecret`, and `event-sauce-axum` gains a
  `totp` feature (facade feature `axum-totp`): `TotpChallenge` opens the
  session of a login that is done or parks one that waits for its TOTP code
  in the session record, and `prove` ends it with the code, throttled per
  user and client before the single-use login is taken, so a throttled login
  stays waiting and a wrong code uses it up; `TotpProof` proves the code of a
  signed-in user, enrols a key and runs a change of settings, renewing the
  acting session. The application renders every step through `Pages` and
  `TotpLoginPages`.

- `event-sauce-axum` gains a `throttle` feature (default, facade feature
  `axum-throttle`): `LoginThrottles` slows password, second-factor and
  reset-request attempts down with growing delays and never locks anyone
  out (an `Attempt` counts as a failure of its account and of its client
  from its start, and only `succeeded` takes it back), `Backoff` and
  `Throttle` are the primitives behind it, `Throttled` answers a refused
  request with `429` and a `Retry-After`, and `ClientAddr`, read from the
  socket peer or from a proxy header named by `ClientIpSource` through
  `FromRef`, counts an IPv6 client by its `/64`. The state is in-process.

- `AuthLayer::layer` and `App::layer` take a session layer with any cookie
  controller, so a session cookie signed with
  `SessionManagerLayer::with_signed(key)` or encrypted with
  `with_private(key)` keeps working with the whole login layer. A plaintext
  session layer still fits unchanged.

- `UserAppBuilder::sign_cookie(key)` and `encrypt_cookie(key)` sign or
  encrypt the session cookie of the built `App`, whose `layer` then takes a
  plaintext session layer. `App` and `UserAppBuilder` gain a cookie type
  parameter defaulting to `KeepCookie`, which keeps the cookie of the
  session layer as before.

- `Identity<C>` implements `Default` as `Anonymous`, so `#[aggregate(user)]`
  works on an aggregate without an init event.

- `EventStore::resolve_claim` returns the aggregate currently holding an
  `AggregateClaim`, in one indexed lookup. The in-memory and PostgreSQL
  stores implement it, and a claim released by its aggregate no longer
  resolves. It is a required method with no default, so a
  custom store implements it and a decorator delegates it.

- `#[aggregate(user)]` with the `#[user(identity)]` and `#[user(active)]`
  field markers. It generates `UserAggregate` and merges the `auth.login`
  and `auth.federated` claims into `claims()` while the user is registered.
  It requires the `event-sauce-auth` crate.

- `event-sauce-auth` crate: pluggable credentials and login for user
  aggregates. Its main types are `Identity`, `Credentials` (`Password`,
  `Federated`, `PasswordOrFederated`), `LoginId` (`Email`, `Username`),
  `LoginMethod` (`PasswordLogin`, `FederatedLogin`,
  `PasswordOrFederatedLogin`), `Logins`, `PasswordHasher`, `LoginStore` and
  `CachedUserLoader`. Logins are typestate: `Logins::begin` runs a
  `FirstFactor` (a `LoginMethod` and a `Route`), and the `Login<U, S>` it
  yields moves through states the app names, each state's `Step` being the
  only way out of it. `Login::finish`, which exists only for a `Complete`
  state such as `Done`, yields the only value a session is opened from, an
  `Authenticated<U>` with no public constructor, so no session can open
  before the whole process ended. `PendingLogins` saves a login between two
  requests (single use, checked against the state tag, the user's active flag
  and its session fingerprint), `Logins::sign_up` commits a new user at its
  initial version and logs it in, and behind `totp`, `Totp`, `NeedTotp` and
  `TotpIfEnrolled` are the ready-made TOTP step. `UserAggregate` requires
  `'static`. `Rejected::Unavailable` and `AuthError::Unavailable` report a
  verifier that could not check at all. `LoginTtl` is the validated time to
  live of every login store and user cache entry: never zero, at most 366
  days, with infallible constants such as `LoginTtl::FIVE_MINUTES`.
  `Federated` and `PasswordOrFederated` unlink one identity with
  `unlink(&FederatedId)` or every identity of a provider with
  `unlink_provider(&Provider)`. `Credentials::fingerprint` feeds a
  `Fingerprint` whose `field` and `str_field` length-prefix every field, so
  two different credential states never share a byte stream. `LoginId`
  requires `AsRef<str>`, the canonical normalised string that keys the login
  claim and feeds the fingerprint.
  `UserCache::get` takes the `StoredVersion` the event store holds, so a
  version no stored user has cannot be asked for. `PasswordHasher::hash` and
  `verify` are async, and `Argon2Hasher` runs the Argon2 work, the dummy
  verification of unknown logins included, on `tokio::task::spawn_blocking`,
  mapping a failed task to `HashError`. The `argon2` and `postgres` features
  are on by default; `moka`, `redis`, `reset` and `totp` are optional.

- `event-sauce-axum` crate. `CorrelationLayer` reads `x-request-id` (or the
  `HeaderName` given to `header(name)`), keeps it when it is a valid
  `RequestId` (1 to 128 characters of `[A-Za-z0-9._-]`) and mints a UUID v4
  otherwise, runs the request in a root `EventContext` carrying that
  correlation id, echoes the id on the response, and opens a `request`
  tracing span behind the default `tracing` feature. Tasks spawned by a
  handler do not inherit the context. `CorrelationLayer::header` and `correlation_header` take a `http::HeaderName` (re-exported as `HeaderName`), and `DEFAULT_HEADER` is a `HeaderName`, so no header name can panic. The `Store<S>`, `Repo<A, S>` and
  `UnitOfWork<T>` extractors reach the application state through `FromRef`
  and never reject. `Store` has no repository method of its own: get a
  repository from `Repo` or `store.arc().repository()`.

  Behind the default `login` feature it adds `AuthLayer<U>` and
  `AuthSession<U>`: a session opens only from a finished login.
  `AuthLayer::new(CachedUserLoader)` installs, through
  `layer(router, session_layer)`, an `axum-login` backend that nothing can
  name: the backend and its `SessionUser` are `pub(crate)`, `layer` and
  `App::layer` return a `Router`, and errors are `SessionError`. A handler
  holds the `AuthSession<U>` extractor, whose `login` takes only the
  `Authenticated<U>` a finished login yields (and consumes it), `renew`
  reloads the user of the request's own session after it changed its own
  credentials, `logout` ends the session and `user` reads it. No library
  call opens a session without a finished login; what stays outside the
  types is an application writing `axum-login`'s session record by hand
  through `tower_sessions::Session` and an application's own `AuthnBackend`.
  The cache of the user resolved on every request is set on the
  `CachedUserLoader` (`with_cache`, or `with_shared_cache` to share one
  `Arc<dyn UserCache<U>>` with `Logins`). `lib.rs` denies `unnameable_types`.
  `PendingLogin`, the short-lived cookie that carries a login between two
  requests, lives as long as the state it waits in
  (`PendingLogin::hold` uses `S::TTL`). The `CurrentUser<U>`, `MaybeUser<U>`
  and `Registered<U>` extractors, generic over the user aggregate, read the
  user `axum-login` already resolved and reject with `401` or `403`.

  Behind the default `app` feature it adds `EventSauceApp::postgres(pool)`,
  a builder that wires the Postgres event store, a `PostgresLoginStore` in
  its own `event_sauce_login` schema, a `MokaUserCache` of 10 000 entries,
  a `FirstFactor` and the `CorrelationLayer`. `build` runs every
  migration and is idempotent, and reports a login method that does not
  fit the user's credentials. The overrides are `event_store`,
  `login_store_schema`, `user_cache`, `user_cache_capacity`,
  `no_user_cache`, `correlation_header` and `route`, which swaps the
  default `AlwaysDone` for the `Route` that sends logins to the next step:
  credentials that can hold a second factor do not compile with the default.
  `App` exposes `store`, `logins`, `pending`, `first_factor` and
  `login_store`, and `App::layer(router, session_layer)` applies the
  correlation, session and authentication layers, through its own `AuthLayer`.
  Call `user::<U, _>(method)`: Rust cannot infer only the method type.

- Error responses in `event-sauce-axum`. `StoreError` wraps an
  `event_sauce_core::Error` and answers `404` for a missing aggregate, `409`
  for a concurrency or claim conflict, `500` for anything else, and `404` for
  a deleted aggregate unless the response opts in with
  `deleted_as(DeletedStatus::Gone)`. The body is a fixed text per status, and
  with the `tracing` feature a `500` logs its cause. `SplitDomain::split`
  separates the domain error from the store failures of a `ModifyError<E>`,
  an `ExecuteError<E>` and a `UnitOfWorkError` (a lifecycle mismatch answers
  by what it found: an aggregate that already exists is a `409`), handing the
  domain error back to the application as `Split::Domain`. Behind the `login`
  feature `LoginError` converts from `AuthError`, `Rejected`, `FinishError`,
  `ResumeError`, `PendingLoginError` and `SessionError`: every refusal
  answers the same `401` body and clears the pending login cookie, and a
  store, hasher or session failure answers `500` with no detail. `SessionError`
  also answers `500` on its own. The `axum-auth` and `axum-crud` examples and
  the integration tests use them instead of their own status tables, which
  answered `401` when a store was down. `thiserror` is no longer optional in
  the crate.

- Login-step glue in `event-sauce-axum`. `AuthSession::finish(login)` ends a
  `Login<U, S>` in a `Complete` state and opens its session in one call, and
  `PendingLogin::hold(&pending, login)` saves a login that waits for another
  request, inferring the state so the cookie `Max-Age` is `S::TTL` with no
  type argument. Both answer a `LoginStep`: `204` with the pending cookie
  cleared when the session opened, `202` with the cookie when the login waits;
  a refusal is the `Err(LoginError)` of the handler. A `LoginStep` has private
  fields and no public constructor, so an opened step comes only from
  `finish`, and it adds its `Set-Cookie` alone when put in a response tuple.
  `PendingLogin::set_cookie` is no longer public: `hold` replaces it. The
  examples and the login tests lose their `open_session` and `hold` helpers.

- Path loading in `event-sauce-axum`. `Found<A, S>` takes the id from the
  path parameter that `PathAggregate::PARAM` names (`"id"` by default), loads
  the aggregate from the state's `Store<S>` once per request and derefs to its
  `AggregateRoot`, read only: no `DerefMut`, no save, writes keep `Repo`. A
  bad id is `400`, a route without the parameter `500`, a missing aggregate
  `404`, a deleted one `404` or `410` after `PathAggregate::DELETED =
  DeletedStatus::Gone`, a store failure `500`. With the `login` feature,
  `Authorized<A, P, S>` also runs `P: Access<A>`, a policy over the aggregate
  and the current user: nobody logged in is `401`, an anonymous identity under
  `Access::REGISTERED` is `403`, and a user who may not is `404` by default
  (hiding that the aggregate exists, and its deletion) or `403` with
  `Access::DENIED = DeniedStatus::Forbidden`. The `read` route of `axum-crud`
  and the `ticket_title` handler of the extractor tests move onto them.

- Login redirect in `event-sauce-axum`. `LoginRedirect::to(ReturnTo)` is a
  layer for the router of an HTML app: under it `CurrentUser`, `Registered` and
  `Authorized` answer a request nobody is logged in for with a `303` to
  `{login}?return_to={original path and query}` (percent-encoded; `.param(..)`
  renames the parameter) instead of `401`, and an anonymous identity where a
  registered one is required with a `303` to `.register_at(..)` when set. The
  page asked for is axum's `OriginalUri`, so a nested router keeps its prefix.
  A router without the layer, a JSON API next to the pages, keeps `401` and
  `403` on the same `AuthLayer`; `MaybeUser` and a missing `AuthLayer` are
  never redirected. Configuration lives on the router, so the seal of the
  session is untouched. `ReturnTo` (no feature) validates a same-origin path:
  it starts with `/` but not `//` and holds no `\` and no control character,
  and deserializes leniently (a target that is not local is `/`). A login form
  answers `(auth.finish(login).await?, return_to)` to keep the cookie.
  `AuthRejection` gains `Redirect { location }` and loses `Copy`, `status`
  takes `&self`; the `login` feature turns on `axum/original-uri` and adds
  `percent-encoding`, already in the tree.

- Command contexts in `event-sauce-axum`. `FromUser` builds an application's
  command context from the logged-in user (`type User`, a synchronous
  `from_user(Arc<AggregateRoot<Self::User>>)`), and the `Acting<Ctx>` extractor
  yields it for `Repository::execute` and units of work: `401` when nobody is
  logged in, a `303` under `LoginRedirect`, and the same `Arc` as
  `CurrentUser`, so a user is loaded once per request.

- Facade features `auth`, `auth-postgres`, `auth-moka`, `auth-redis`,
  `auth-reset` and `auth-totp` re-export `event-sauce-auth` as
  `event_sauce::auth`, and `axum`, `axum-login` and `axum-app` re-export
  `event-sauce-axum` as `event_sauce::axum`. `axum-login` implies `auth`,
  `axum-app` implies `axum-login` and `postgres`, and `full` turns them all
  on. `#[aggregate(user)]` resolves its paths through `event_sauce::auth`, so
  a crate that depends on the facade alone can use it. The `axum-auth`
  example (an in-memory axum app with a user aggregate, a password login and
  guarded routes, tested with `cargo test --examples`), the `docs/auth.md`
  and `docs/axum.md` guides, and a CI job that lints each feature of the
  new crates alone come with them.

- The `axum-crud` example: a full CRUD HTTP API with authentication on
  Postgres, behind `EventSauceApp::postgres`. Members register and log in
  with a password, and create, list, read, update and delete their own
  `Note`s. The note events carry the member as actor, so ownership is the
  actor validation (another member gets `404`), `GET /notes` is served from
  a transactional Postgres projection kept up to date by a leased worker,
  and every event records the request id. Its tests run against a Postgres
  container (`cargo test -p event-sauce --all-features --example
  axum-crud`).

- Per-aggregate snapshot strategy. `#[aggregate(snapshots(every = N))]`
  (also `always`, `never` and `with = "path::TO_STATIC"`) generates
  `Aggregate::snapshot_strategy()`, and `SnapshotConfig::resolve_strategy`
  applies it at commit between the store's per-type override and the store's
  default strategy. `SnapshotStrategy`, `AlwaysSnapshot`, `EveryNEvents` and
  `NeverSnapshot` are now exported without the `event-sourcing` feature,
  because `Aggregate::snapshot_strategy` names them. This change to the
  public API comes from removing the `#[cfg(feature = "event-sourcing")]`
  gates in event-sauce-core/src/lib.rs.

- Ambient event context. `EventContext` (a `Root` context starts a new flow
  and may carry a tenant, a nested one cannot), the `event_context!` macro,
  the `#[with_event_context]` attribute, `WithEventContextExt::with_event_context`
  for futures, `EventContext::current` to hand the context to a spawned task,
  and `entered`/`in_scope` for synchronous code. Events applied inside a scope
  get `tenant`, `correlation_id`, `correlation_path`, `command` and
  `additional` on their `EventMetadata`. Values convert through
  `Into<serde_json::Value>`, and the `%` sigil stores any `Display` type.
  `Uuid` goes through `%id`, `DateTime` needs `%at` or
  `at.to_rfc3339()`, `i128`, `u128` and `char` need `%`, and references
  such as `&String` need `.as_str()` or a clone. See
  `docs/event-context.md`.
- `EventMetadata::with_tenant`, `with_command`, `with_correlation_path`
  and `fill_missing_from`.
- `Command::name` and `UnitOfWorkCommand::name` record a command's name on
  the events it produces. `Repository::execute`, `Repository::modify`,
  `Repository::modify_deleted` and `UnitOfWorkStore::execute` also add a correlation id when no scope
  provides one, and policy reactions run in a root context seeded from the
  source event.
- Postgres persists `causation_chain`, `tenant`, `command` and
  `correlation_path`. `migrate()` adds the nullable `tenant`, `command`
  and `correlation_path` columns.
- `EventStore::fetch_batch` — fetches up to `limit` events after a
  position and drops the underlying stream before returning, for
  consumers (like `PolicyRunner`) that need a bounded, already-materialized
  batch rather than an open-ended stream.
- `PolicyRunner::with_worker_id`/`with_lease_duration`/`with_batch_size` —
  configure the identity, lease duration, and fetch batch size
  `process_pending` uses (sensible defaults: a generated per-instance id,
  30s, 500 events).
- `CheckpointStore::seed_checkpoint` — seeds a subscription at a position if
  it has none yet, without overwriting one that does. The provided default
  is load-then-save and racy under concurrent seeders, so a custom backend
  should override it; `InMemoryCheckpointStore` and `PostgresCheckpointStore`
  already do, with a single atomic insert-if-absent (`entry().or_insert`,
  `INSERT ... ON CONFLICT DO NOTHING`). `PolicyRunner` uses this to seed a
  never-before-seen policy, so a slower worker's seed never overwrites
  progress another worker already made under its lease.
- `CheckpointStore::save_checkpoint_fenced` — saves a checkpoint only while
  `worker_id` still holds the lease, returning `Error::LeaseLost`
  otherwise. The provided default is `renew_lease` then `save_checkpoint`,
  which leaves a race window; `InMemoryCheckpointStore` and
  `PostgresCheckpointStore` override it with one atomic check-and-write,
  and a custom backend should do the same.
- `StoredVersion` — an `AggregateVersion` of at least 1, the version type
  `AggregateRoot::restore` takes — and `InvalidStoredVersion`, the error its
  `try_from` returns for a lower version.
- `PostgresBackend::run_sticky_projection` — a leased projection runner that
  holds its lease across idle ticks (renewing and re-draining in a loop)
  instead of releasing and reacquiring it on every call, removing the
  contended relock every `NOTIFY` used to cause on every node.
- `PostgresPolicyOutbox::prune_done` — deletes old `'done'` outbox rows in
  bounded batches, since nothing removed them automatically before
  (`mark_done` only flips status, by design, to keep idempotency). The
  state outbox has no equivalent yet: its `mark_done` deletes the row
  outright, so it has no `'done'` rows to accumulate.
- `aggregate_command!` — the new name of `command_handler!`, saying that it
  generates aggregate commands rather than a service command handler.
- `commands` feature — `Command<A, Ctx = ()>`, a typed, lifecycle-aware
  command handler; `Root<A>`, an aggregate at whichever of its three
  lifecycle states (`Missing`/`Active`/`Deleted`) a command needs to match
  on or narrow with `?`; `Lifecycle` and `CommandError<E>`, turning a
  lifecycle mismatch into a typed error instead of a panic or a silent
  no-op; `RetryPolicy`, the attempt count and backoff a retry loop runs
  on; `ExecuteError` (`Load`/`Domain`/`Lifecycle`/`Save`) and `Executed`
  (the final `Root` plus the attempt count), the error and result of
  `execute`.
- `Repository::execute` — runs a `Command` against an aggregate's current
  lifecycle state and saves wherever it leaves it, retrying the whole
  load/handle/save cycle on a concurrency conflict up to a `RetryPolicy`'s
  attempt budget.
- `unit-of-work` feature — `UnitOfWorkStore`, `UnitOfWork`,
  `UnitOfWorkCommand` and `Tracked`: a command that loads, creates and
  changes any mix of event-sourced and state-stored aggregates, committed
  in one atomic `TransactionalStore::commit_atomic` call that also asserts
  every aggregate the command only read is still at the version it loaded,
  retrying the whole command on a concurrency conflict. The backend-facing
  contract is `TransactionalStore`, `AtomicCommit`, `PreparedWrite`,
  `StreamWrite`, `Expectation` and `UnitOfWorkRepository`; commands return
  `UnitOfWorkExecuted` or fail with `UnitOfWorkError`.
  `InMemoryTransactionalStore` and `PostgresTransactionalStore` implement
  `TransactionalStore` for the two built-in backends. The Postgres one
  requires both stores to share one database:
  `PostgresTransactionalStore::new` returns `Error::InvalidState` when the
  two pools differ in host, port or database.

### Deprecated

- `command_handler!` — renamed to `aggregate_command!`. It still expands to
  the same code and warns at each call site; replace
  `command_handler! { impl Order { ... } }` with
  `aggregate_command! { impl Order { ... } }`.

### Fixed

- **A load rewrites a stale snapshot.** A load that discards a snapshot
  (another schema version, an unreadable one) or replays past a boundary of
  the aggregate's snapshot strategy writes a fresh snapshot, best-effort,
  when snapshots are used on load. A stale snapshot no longer makes every
  load replay the whole stream until a commit crosses the next boundary.
- **`InMemoryEventStore` enforces uniqueness claims.** It used to accept
  every claim, so a duplicate passed in memory but was refused by
  PostgreSQL. `append` and `append_batch` now refuse a claim held by another
  aggregate with a claim conflict, release a changed or cleared claim, and
  reject a whole batch, claims included, when one commit conflicts. The
  in-memory unit of work refuses a conflicting stream claim atomically. The
  event store and the state store keep separate claim indexes.
- Loading a fully encrypted aggregate that was never created reports
  `Error::NotFound` instead of `Error::KeyNotFound`, so
  `Repository::execute` hands such an aggregate to its create command as
  `Root::Missing`. `KeyNotFound` is kept for an aggregate that has committed
  data and lost its key, as with field-level encryption.
- `PostgresEventStore` now persists `EventMetadata::causation_chain`. It
  used to store the causation id only, so a stored event read back with an
  empty chain and `PolicyRunner::max_cascade_depth` never stopped a
  cascade on Postgres. `migrate()` adds the column; events stored before
  the fix keep an empty chain, so their cascades restart counting from
  zero.
- `InMemoryEventStore::append_batch` is now atomic: every commit's expected
  version is checked under one pair of write locks before any commit in the
  batch is applied, so a batch that fails partway leaves every stream
  untouched instead of persisting the commits that came before the failure.
- `PolicyRunner::process_pending` now drains events in bounded
  `EventStore::fetch_batch` calls (configurable via
  `PolicyRunner::with_batch_size`, default 500) instead of holding one
  open-ended `stream_all` stream for the whole call — a connection or
  MVCC snapshot the store holds for a fetch no longer outlives the
  handlers that run between fetches, so a slow handler no longer pins a
  pooled connection or the vacuum horizon for the length of a whole catch-up
  run. `PostgresEventStore` overrides the new `EventStore::fetch_batch`
  (default: `stream_all` bounded by `limit`) with its existing
  `fetch_events_batch`. Checkpoints are saved after every batch instead of
  only once at the end, so a cancellation or a transient error partway
  through replays at most the batch in flight, never the whole call.
  Delivery stays at-least-once.
- `PolicyRunner::process_pending` is now safe to call from more than one
  process or pod: each registered policy is its own lease, acquired and
  renewed through the configured `CheckpointStore`
  (`try_acquire_lease`/`renew_lease`, mirroring the `PostgreSQL` projection
  runners), with checkpoint saves fenced on it via the new
  `CheckpointStore::save_checkpoint_fenced` (`InMemoryCheckpointStore` and
  `PostgresCheckpointStore` override the provided default with a single
  atomic check-and-write). A never-before-seen policy is seeded through the
  new, atomic `CheckpointStore::seed_checkpoint` instead of a racy
  load-then-save, and a seed or acquire failure releases every lease
  already acquired earlier in that same call instead of leaving them held
  until they expire. A per-policy lease alone doesn't stop two concurrent
  calls *on the same runner instance* (same worker id) from both acquiring
  it, so `process_pending` also serializes internally — a second
  concurrent call on the same instance waits for the first rather than
  racing it. Held leases are renewed through every backoff sleep and
  before every attempt of an `OnError::Retry`, so a long
  `RetryLimit::Indefinite` or `RetryLimit::MaxDuration`/`max_delay` keeps
  its lease instead of silently outliving it; if the lease is lost anyway,
  the retry aborts with `Error::LeaseLost` rather than running alongside
  the new holder. Renewal is also checked on every fetched event (matched
  or not) and again before every matching policy's handler call, so a held
  policy sitting ahead of the scan position (e.g. a checkpoint reset for a
  replay) is covered too. A single handler call still longer than roughly
  two thirds of `lease_duration` can lose the lease before a renewal lands
  — see `docs/policies.md`'s Multi-Instance Safety section.
- Postgres claim conflicts now wait instead of risking a deadlock, and a
  racing claim correctly reports `ClaimConflict` rather than a generic
  error.
- Concurrent `migrate()` calls across nodes no longer conflict.
- A snapshot race during concurrent commits keeps the newest snapshot
  instead of a stale one.
- Projections now checkpoint past unmatched events in a fetched batch, so a
  low-match-rate projection doesn't re-scan the same already-known-irrelevant
  events on every run.
- Slow outbox batches no longer ack rows whose lease has since expired and
  been reclaimed by another worker.
- `PolicyContext::flush()`'s `ConcurrencyConflict` now obeys the configured
  `OnError` (`Retry`/`Skip`/`Fail`) instead of always aborting
  `process_pending` regardless of it.
- Lease loss from `InMemoryCheckpointStore::renew_lease` now reports as
  `Error::LeaseLost` (so `is_lease_lost()` works) instead of a stringly
  `Error::Custom`.
- A failed or cancelled save (a `ConcurrencyConflict`, or one failed stream
  in a `save_all` batch) no longer silently drops the aggregate's pending
  events while leaving its version advanced — a retried save now actually
  retries instead of writing nothing and returning `Ok`.
- Deleting a crypto key now leaves a shredded tombstone (memory: an id set;
  Postgres: a nullable `key_data` plus a new `shredded_at` column, added as
  its own migration step and enforced by a `crypto_keys_shred_state` CHECK
  constraint requiring exactly one of the two to be set) instead of removing
  the row outright, so a stale or concurrent writer can no longer regenerate
  a key and write fresh PII for an aggregate that was crypto-shredded.
- A crate using `define_events!`/`command_handler!` needs no direct
  dependency beyond `event-sauce`/`event-sauce-core` and `serde` (with the
  `derive` feature) — the macros no longer require the caller to add
  `paste`, `uuid`, `serde_json`, `chrono`, or `async-trait` themselves.

### Changed

- `Repository::modify` is now built on `Repository::execute` internally;
  its signature and behaviour are unchanged.
- Postgres appends hold the global append-serialization lock for less of
  their critical section.
- The policy dispatcher batches its checkpoint writes per fetched batch (up
  to 500 events) instead of one write per event, so dispatch lag against a
  large log with a low match rate no longer scales with total event volume.
- The macros' internal `paste` dependency (unmaintained, RUSTSEC-2024-0436)
  is replaced by its maintained fork, `pastey`. Callers of
  `define_events!`/`command_handler!` are unaffected either way, since
  neither was ever a direct dependency.
### Migration Steps

- `add_crypto_keys_shredded_at` — relaxes `crypto_keys.key_data` to nullable,
  adds the `shredded_at` marker column, and adds the
  `crypto_keys_shred_state` CHECK constraint
  (`(key_data IS NULL) = (shredded_at IS NOT NULL)`). Runs automatically the
  next time `store.migrate()` is called; **fails on any existing row where
  both `key_data` and `shredded_at` are set, or neither is** — clean up such
  rows before upgrading.

[Unreleased]: https://github.com/obayemi/event-sauce/compare/master...HEAD
