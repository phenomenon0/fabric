// Package nats is BLUEPRINT §9's v0 transport: the §9.1 Bus over NATS, with
// the option of embedding the server in the same process (§9.3 — fabricd on
// omen embeds nats-server; workers dial it over Tailscale).
//
// Everything §9.2 names is here and nothing else: core request/reply and
// pub/sub for the task and command lanes, JetStream KV for FABRIC_WORKERS
// (liveness, TTL 15 s) and FABRIC_CELLS (§13's CAS lease), JetStream streams
// for the durable lane and an object store for FABRIC_OBJECTS.
package nats

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	neturl "net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/zeebo/blake3"

	jwt "github.com/nats-io/jwt/v2"
	natsserver "github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/phenomenon0/fabric/bus"
)

// WorkerTTL is bus.WorkerTTL used as the bucket's MaxAge: every advert expires
// 15 s after it was last written, so a worker heartbeating every 5 s survives
// two lost heartbeats. It is not the only liveness check and is not meant to
// be — the coordinator judges last_heartbeat_at against the same number (§8's
// filter), because a transport that drops an expiry notification must not
// leave a dead worker eligible. Two mechanisms, one number.
const WorkerTTL = bus.WorkerTTL

const (
	workersBucket = "FABRIC_WORKERS"
	cellsBucket   = "FABRIC_CELLS"
	objectsBucket = "FABRIC_OBJECTS"
)

// Config opens or dials one cell's bus.
//
// URL is the switch: dial it when set, start an embedded server when empty.
// There is no Embedded bool because it would be a second way to say the same
// thing and the two could disagree (§9.3's topology is "one embedded server,
// everyone else dials it").
type Config struct {
	// ProvisionStorage is for an explicitly authorized external coordinator,
	// never inferred from worker connection order. DurableReplicas=3 selects
	// protected storage; existing incompatible buckets are refused, not changed.
	ProvisionStorage bool
	DurableReplicas  int
	URL              string // "nats://100.108.6.13:4222"; empty starts an embedded server
	Cell             string // "home"
	Creds            string // §9.4 nkey credentials file; empty = no client auth

	// Host, Port and StoreDir configure the embedded server and are ignored
	// when URL is set. Port 0 means §9.3's 4222; -1 asks the OS for a free one,
	// which is what a test wants.
	Host     string
	Port     int
	StoreDir string

	// ServerAuth turns the embedded server on when set: the server starts in
	// §9.4's operator-trusted mode instead of with no auth at all. nil means
	// today's server exactly (TrustedKeys empty, no resolver), so every test
	// that dials without credentials is untouched. A caller that sets it must
	// also set Creds — the server now refuses anonymous connections — or Open
	// fails at connect, which is the honest error for an auth-enabled server
	// nobody can get into.
	ServerAuth *ServerAuth

	// AllowNonLoopback permits an unauthenticated embedded server to bind a
	// routable address. It is intentionally opt-in: without ServerAuth, every
	// reachable client has the account's full JetStream authority.
	AllowNonLoopback bool
}

// ServerAuth is what §9.4's fabricd hands embed(): the operator JWT that is
// the trust anchor and the account JWTs the in-process memory resolver serves.
// fabric enroll / fabricd's boot self-mint produce exactly these strings
// (spec A.2.1/A.2.5); the account JWT is what the resolver answers for a
// connecting user's account, and minting a new user needs no server reload as
// long as the account key signs it.
type ServerAuth struct {
	OperatorJWT string   // signed operator claims; its nkey is trusted
	Accounts    []string // account JWTs, keyed by account public key in the resolver
}

// apply writes the trusted-operator options into a server.Options. It is the
// in-process pattern of nats-server's own tests (TrustedOperators +
// MemAccResolver seeded by Store): a newly minted user JWT is accepted without
// any server reload, because the account it was signed by is already there.
func (sa *ServerAuth) apply(o *natsserver.Options) error {
	op, err := jwt.DecodeOperatorClaims(sa.OperatorJWT)
	if err != nil {
		return fmt.Errorf("fabric/bus/nats: decode operator JWT: %w", err)
	}
	o.TrustedOperators = []*jwt.OperatorClaims{op}
	// The operator's declared system account, if any. In trusted-operator mode
	// the server refuses an unsigned internal "$SYS" — JetStream's internal
	// subscriptions need a real account the operator signed — and the
	// config-file path defaults Options.SystemAccount from the operator claims
	// itself; the programmatic path does not, so embed() has to.
	if op.SystemAccount != "" {
		o.SystemAccount = op.SystemAccount
	}
	mr := &natsserver.MemAccResolver{}
	for _, aj := range sa.Accounts {
		acc, err := jwt.DecodeAccountClaims(aj)
		if err != nil {
			return fmt.Errorf("fabric/bus/nats: decode account JWT: %w", err)
		}
		if err := mr.Store(acc.Subject, aj); err != nil {
			return fmt.Errorf("fabric/bus/nats: resolver store %s: %w", acc.Subject, err)
		}
	}
	o.AccountResolver = mr
	return nil
}

// Bus is the §9.1 Bus and, for the CAS half, bus.KV.
type Bus struct {
	provisionStorage bool
	durableReplicas  int
	nc               *natsgo.Conn
	js               jetstream.JetStream
	srv              *natsserver.Server // nil unless embedded
	cell             string

	workers jetstream.KeyValue
	cells   jetstream.KeyValue

	// mu guards the lazily-created durable stream and object-store handles.
	// They are lazy because most nodes never touch either: a worker that runs
	// llm.generate publishes no durable events and stores no blobs, and
	// creating two more JetStream assets on every process start is two more
	// ways for a node to fail to come up.
	mu      sync.Mutex
	streams map[string]jetstream.Stream
	objects jetstream.ObjectStore
}

var _ bus.Bus = (*Bus)(nil)
var _ bus.KV = (*Bus)(nil)
var _ bus.Limits = (*Bus)(nil)

// Open dials (or starts) the bus and makes sure the two KV buckets §9.2 names
// exist. Both are created here rather than on first use because they are the
// registration path: a worker whose first act is Announce must not have that
// act be "create the bucket the coordinator is already watching".
func Open(ctx context.Context, cfg Config) (*Bus, error) {
	if cfg.Cell == "" {
		cfg.Cell = "home"
	}
	if cfg.DurableReplicas != 0 && cfg.DurableReplicas != 3 {
		return nil, errors.New("fabric/bus/nats: protected storage requires three replicas")
	}
	if cfg.DurableReplicas == 3 && cfg.URL == "" {
		return nil, errors.New("fabric/bus/nats: protected storage requires an independent NATS cluster")
	}
	b := &Bus{cell: cfg.Cell, streams: map[string]jetstream.Stream{}, provisionStorage: cfg.ProvisionStorage, durableReplicas: cfg.DurableReplicas}

	url := cfg.URL
	if url == "" {
		srv, err := embed(cfg)
		if err != nil {
			return nil, err
		}
		b.srv, url = srv, srv.ClientURL()
	}

	opts := []natsgo.Option{
		natsgo.Name("fabric/" + cfg.Cell),
		// Reconnect forever. A worker that gives up on the coordinator is a
		// node that has to be restarted by hand, and §9.3's fleet cell is
		// explicitly a link that comes and goes.
		natsgo.MaxReconnects(-1),
		// Async errors — above all §9.4 permission violations — arrive here or
		// nowhere. A refused publish still returns nil from nc.Publish, so
		// without this a credential that does not cover a subject the code
		// uses is not an error anywhere: the flow simply stops. That is
		// exactly how `fabricd -auth` shipped with a fleet that connected and
		// then served nothing, and the violations were only ever visible
		// because the server happened to log them on its own side.
		natsgo.ErrorHandler(func(_ *natsgo.Conn, sub *natsgo.Subscription, err error) {
			subject := ""
			if sub != nil {
				subject = sub.Subject
			}
			slog.Default().Error("fabric/bus/nats: async", "subject", subject, "err", err)
		}),
	}
	if cfg.Creds != "" {
		prefix, err := privateInboxPrefix(cfg.Creds)
		if err != nil {
			b.shutdown()
			return nil, err
		}
		opts = append(opts, natsgo.CustomInboxPrefix(prefix))
		opts = append(opts, natsgo.UserCredentials(cfg.Creds))
	}
	// `fabric enroll <node>` mints these credentials and their per-principal
	// permissions (§A.2.2); `fabricd -auth` self-mints the coordinator's own
	// and starts the embedded server operator-trusted. Without -auth the
	// embedded server still runs with no auth at all and v0 trusts Tailscale
	// membership, exactly as §9.4 says v0 does.
	nc, err := natsgo.Connect(url, opts...)
	if err != nil {
		b.shutdown()
		return nil, fmt.Errorf("fabric/bus/nats: connect %s: %w", redactedURL(url), err)
	}
	b.nc = nc

	js, err := jetstream.New(nc)
	if err != nil {
		b.Close()
		return nil, err
	}
	b.js = js
	// Only the process that owns the server owns the buckets. A worker that
	// created them would define FABRIC_WORKERS' TTL — and a worker that came up
	// first against a wiped store would define it *wrong*, silently, because
	// CreateOrUpdate takes whatever config the first caller passes. Workers
	// bind what fabricd made, and a worker started before its coordinator fails
	// to open rather than inventing §9.2's topology.
	if b.workers, err = b.openKV(ctx, jetstream.KeyValueConfig{
		Bucket: workersBucket, History: 1, TTL: WorkerTTL,
	}); err != nil {
		b.Close()
		return nil, fmt.Errorf("fabric/bus/nats: %s: %w", workersBucket, err)
	}
	// FABRIC_CELLS has no TTL on purpose. §13's lease expiry is the `until` in
	// the value, and the epoch beside it is monotonic — a challenger reads the
	// old epoch and writes prev+1. Letting the key expire would erase the
	// counter that Invariant XV's fence is built on, and the next holder would
	// start again at 1 while a partitioned worker still remembered 7.
	if b.cells, err = b.openKV(ctx, jetstream.KeyValueConfig{
		Bucket: cellsBucket, History: 1,
	}); err != nil {
		b.Close()
		return nil, fmt.Errorf("fabric/bus/nats: %s: %w", cellsBucket, err)
	}
	// §11's spill bucket, eagerly and for the same reason the two above are
	// eager: it used to be created lazily by whoever spilled first, and a
	// worker can be that first caller. Creating a stream is a
	// $JS.API.STREAM.CREATE, and a credential holding that verb holds it for
	// every stream in the account — including the FABRIC_CELLS bucket whose
	// epoch Invariant XV's fence is built on. Made here, the worker only ever
	// binds it and needs no such verb.
	if b.srv != nil || b.provisionStorage || b.durableReplicas == 3 {
		if _, err := b.objectStore(ctx); err != nil {
			b.Close()
			return nil, fmt.Errorf("fabric/bus/nats: %s: %w", objectsBucket, err)
		}
	}
	return b, nil
}

// redactedURL is used only in diagnostics. Config.URL may use NATS' URL-form
// credentials, and echoing it verbatim on a failed dial leaks both username and
// password into service logs. Drop all userinfo (not only the password) and
// fail closed for an unparsable URL, whose arbitrary text may also be secret.
func redactedURL(raw string) string {
	parts := strings.Split(raw, ",")
	for i, part := range parts {
		u, err := neturl.Parse(strings.TrimSpace(part))
		if err != nil {
			return "<invalid NATS URL>"
		}
		u.User = nil
		parts[i] = u.String()
	}
	return strings.Join(parts, ",")
}

// privateInboxPrefix derives the client-side inbox prefix from the signed user
// claim. The claim's subject is an nkey (a single safe NATS token), and the
// matching permission is minted by enroll.MintUser. Parsing the credential is
// necessary before Connect because nats.go creates request subscriptions from
// its configured prefix.
func privateInboxPrefix(credsPath string) (string, error) {
	b, err := os.ReadFile(credsPath)
	if err != nil {
		return "", fmt.Errorf("fabric/bus/nats: read credentials: %w", err)
	}
	tok, err := jwt.ParseDecoratedJWT(b)
	if err != nil {
		return "", fmt.Errorf("fabric/bus/nats: parse user credentials: %w", err)
	}
	uc, err := jwt.DecodeUserClaims(tok)
	if err != nil {
		return "", fmt.Errorf("fabric/bus/nats: decode user credentials: %w", err)
	}
	if uc.Subject == "" || strings.ContainsAny(uc.Subject, ".*> \t\r\n") {
		return "", errors.New("fabric/bus/nats: user credentials contain an unsafe inbox subject")
	}
	return "_INBOX." + uc.Subject, nil
}

// openKV creates the bucket when this process is the embedded server and binds
// it otherwise.
func (b *Bus) openKV(ctx context.Context, cfg jetstream.KeyValueConfig) (jetstream.KeyValue, error) {
	if b.durableReplicas == 3 {
		cfg.Replicas = 3
		kv, err := b.js.KeyValue(ctx, cfg.Bucket)
		if errors.Is(err, jetstream.ErrBucketNotFound) && b.provisionStorage {
			return b.js.CreateKeyValue(ctx, cfg)
		}
		if err != nil {
			return nil, err
		}
		if err := b.validateReplicatedStream(ctx, "KV_"+cfg.Bucket, false); err != nil {
			return nil, err
		}
		return kv, nil
	}
	if b.srv == nil {
		return b.js.KeyValue(ctx, cfg.Bucket)
	}
	return b.js.CreateOrUpdateKeyValue(ctx, cfg)
}

// embed is §9.3's "fabricd embeds nats-server with JetStream". With
// cfg.ServerAuth nil it is today's no-auth server; with it set, the server
// runs in §9.4's operator-trusted mode and refuses every connection that is
// not a valid user JWT of one of the served accounts (spec A.2.5).
func embed(cfg Config) (*natsserver.Server, error) {
	port := cfg.Port
	if port == 0 {
		port = 4222
	}
	dir := cfg.StoreDir
	if dir == "" {
		return nil, errors.New("fabric/bus/nats: embedded server needs Config.StoreDir for JetStream")
	}
	host := strings.TrimSpace(cfg.Host)
	if host == "" {
		host = "127.0.0.1"
	}
	if cfg.ServerAuth == nil && !cfg.AllowNonLoopback && !loopbackHost(host) {
		return nil, fmt.Errorf("fabric/bus/nats: unauthenticated embedded server refuses non-loopback host %q; set ServerAuth or AllowNonLoopback", host)
	}
	o := &natsserver.Options{
		Host: host, Port: port, JetStream: true, StoreDir: dir,
		NoLog: true, NoSigs: true,
	}
	if cfg.ServerAuth != nil {
		if err := cfg.ServerAuth.apply(o); err != nil {
			return nil, err
		}
	}
	srv, err := natsserver.NewServer(o)
	if err != nil {
		return nil, err
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		return nil, errors.New("fabric/bus/nats: embedded server did not start")
	}
	return srv, nil
}

// loopbackHost accepts the two names operators commonly use for local-only
// NATS and literal loopback addresses. An unresolvable hostname is treated as
// non-loopback: failing closed is the only safe choice for an unauthenticated
// listener.
func loopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// URL is where workers should dial. Useful mostly for the embedded case, where
// Port -1 means the port is not known until the server is up.
func (b *Bus) URL() string {
	if b.srv != nil {
		return b.srv.ClientURL()
	}
	return b.nc.ConnectedUrl()
}

func (b *Bus) Close() error {
	if b.nc != nil {
		b.nc.Close()
	}
	b.shutdown()
	return nil
}

func (b *Bus) shutdown() {
	if b.srv != nil {
		b.srv.Shutdown()
		b.srv.WaitForShutdown()
	}
}

// ---- core ----------------------------------------------------------------

func (b *Bus) Request(ctx context.Context, subject string, data []byte, timeout time.Duration) ([]byte, error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	m, err := b.nc.RequestWithContext(ctx, subject, data)
	switch {
	case errors.Is(err, natsgo.ErrNoResponders):
		// One round trip, not a timeout: §4.2's NO_WORKER is a fact the server
		// knows immediately when nothing is subscribed.
		return nil, bus.ErrNoResponders
	case err != nil:
		return nil, err
	}
	return m.Data, nil
}

// ponytail: bus.ErrNoReply has no NATS equivalent and is never returned here.
// A responder that runs and answers nothing is indistinguishable on the wire
// from one that is slow, so it surfaces as a timeout. Closing that gap means
// the responder sending an explicit empty ack, which would collide with §9.2's
// fenced writes, where a zero-byte reply already means "it landed".

func (b *Bus) Publish(ctx context.Context, subject string, data []byte) error {
	if err := b.nc.Publish(subject, data); err != nil {
		// A payload over the server's max_payload is not a slow link, and
		// §4.2's Retryable is what a caller loops on: a BestEffort cast that
		// retried a frame the wire can never carry would loop on one access
		// unit forever instead of dropping it (§12).
		if errors.Is(err, natsgo.ErrMaxPayload) {
			return fmt.Errorf("%s: %w: %v", subject, bus.ErrTooLarge, err)
		}
		return err
	}
	// Flushed, so Publish returning means the server has the message. §4's
	// Cancel publishes and returns, and an unflushed buffer makes "the worker
	// was told" unobservable to the caller and to any test of it.
	return b.nc.FlushWithContext(ctx)
}

func (b *Bus) Subscribe(subject, queueGroup string, h func(bus.Msg)) (bus.Sub, error) {
	cb := func(m *natsgo.Msg) {
		msg := bus.Msg{Subject: m.Subject, Data: m.Data}
		if m.Reply != "" {
			msg.Reply = func(r []byte) {
				// A failed Respond is silence on the caller's side, and every
				// caller here treats silence as a timeout it retries: the
				// coordinator gives the task to another worker, the worker
				// keeps the lease it was not told it lost. Both are correct
				// responses to the wrong diagnosis, so the one trace that says
				// the answer existed and did not leave this process has to be
				// in the log.
				if err := m.Respond(r); err != nil {
					slog.Default().Error("fabric/bus/nats: reply", "subject", m.Subject, "err", err)
				}
			}
		}
		h(msg)
	}
	var (
		s   *natsgo.Subscription
		err error
	)
	if queueGroup == "" {
		s, err = b.nc.Subscribe(subject, cb)
	} else {
		s, err = b.nc.QueueSubscribe(subject, queueGroup, cb)
	}
	if err != nil {
		return nil, err
	}
	// Flushed for the same reason Publish is: a subscription that has not
	// reached the server yet is a subscription that drops the next message,
	// and every caller here subscribes precisely because it is about to be
	// sent something.
	if err := b.nc.Flush(); err != nil {
		_ = s.Unsubscribe()
		return nil, err
	}
	return natsSub{s}, nil
}

type natsSub struct{ s *natsgo.Subscription }

func (s natsSub) Unsubscribe() error {
	err := s.s.Unsubscribe()
	if errors.Is(err, natsgo.ErrBadSubscription) || errors.Is(err, natsgo.ErrConnectionClosed) {
		return nil // idempotent, per bus.Sub
	}
	return err
}

// ---- durable -------------------------------------------------------------

// DurablePublish writes into a JetStream stream dedicated to the subject.
//
// ponytail: one stream per subject, created on demand, rather than §9.2's
// named FABRIC_EVT / FABRIC_TASK_EV / FABRIC_STREAM_<name>. Those names exist
// to bound how much a wildcard stream captures, and a stream whose only
// subject is the one being published to captures exactly as little. When
// phase 3 declares durable *topics* the mapping becomes name-driven and this
// becomes the fallback.
func (b *Bus) DurablePublish(ctx context.Context, subject string, data []byte) error {
	if _, err := b.stream(ctx, subject); err != nil {
		return err
	}
	if _, err := b.js.Publish(ctx, subject, data); err != nil {
		if full(err) {
			return bus.ErrFull
		}
		return err
	}
	return nil
}

// full recognises the server's refusal to store a message on a stream that is
// at its bound with Discard: New. It is matched on the description because the
// API code it arrives under (10077, JSStreamStoreFailedF) is the generic
// "store said no" and covers real IO failures too — which must stay errors,
// not backpressure a producer would sit and retry forever against.
func full(err error) bool {
	var api *jetstream.APIError
	if !errors.As(err, &api) {
		return false
	}
	return strings.Contains(api.Description, "maximum messages exceeded") ||
		strings.Contains(api.Description, "maximum bytes exceeded")
}

// LimitStream is bus.Limits: it declares subject as a bounded durable lane, or
// binds to the one that is already there.
//
// InterestPolicy and not WorkQueuePolicy: §4 names the write end Broadcast and
// the read end "subscribe to a named flow", so a second receiver on a Reliable
// stream must get its own copy of every frame. A work queue allows exactly one
// filtered consumer, so the second receiver was not slower or partial — it was
// refused at open with a raw JetStream error. Interest retention keeps a frame
// until every consumer that existed when it was published has acked it, which
// is the same bound measured against the slowest reader instead of the only
// one. Discard: New keeps the refusal on the *producer* (Reliable/Block), which
// is what separates it from BestEffort/DropOldest (§12).
//
// The bound belongs to the producer. It is declared once and then only checked
// against another *producer*: two of them on one flow have not agreed about
// when either blocks, and CreateOrUpdate would let whichever ran last silently
// rewrite the other's MaxMsgs, which makes Invariant V's bound a property of
// goroutine ordering. The read end calls BindStream instead and adopts whatever
// depth is there — a receiver's buffer is a local channel, and refusing a
// caller that named a different StreamPolicy.Buffer killed the task on this
// transport while the same program worked on bus/inproc (Invariant VII).
func (b *Bus) LimitStream(ctx context.Context, subject string, maxMsgs int) error {
	if maxMsgs <= 0 {
		return nil
	}
	cfg := streamCfg(subject)
	cfg.MaxMsgs = int64(maxMsgs)
	s, err := b.js.CreateStream(ctx, cfg)
	if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
		s, err = b.js.Stream(ctx, cfg.Name)
		if err != nil {
			return err
		}
		if err := compatibleReliableStream(ctx, s, subject); err != nil {
			return err
		}
		switch got := s.CachedInfo().Config.MaxMsgs; {
		case got == cfg.MaxMsgs:
		case got <= 0:
			// A lane a receiver opened, with no bound claimed yet. Claiming it
			// now is the producer arriving, not a second one disagreeing.
			//
			// Read back after the write, because the read above and this write
			// are not one operation: two producers coming up together both see
			// the unbounded lane a receiver created, both update, and whichever
			// landed last silently decides the depth for both. The loser has to
			// learn that, and ErrStreamBound is what it means (a retried
			// ProvideStream attempt reuses the stream's name, so the racing
			// pair is the ordinary retry, not an exotic case).
			//
			// ponytail: no test drives the interleaving. Two goroutines calling
			// UpdateStream on one stream trips a data race inside
			// nats-server v2.11.10 itself (jsAccount.tieredReservation, reached
			// from stream.updateWithAdvisory), so a test that produced the race
			// this guards would fail the suite on the server's bug rather than
			// on ours. It costs one Info round trip on the branch that claims
			// an unclaimed lane, which happens once per flow.
			if s, err = b.js.UpdateStream(ctx, cfg); err != nil {
				return err
			}
			info, err := s.Info(ctx)
			if err != nil {
				return err
			}
			if info.Config.MaxMsgs != cfg.MaxMsgs {
				return fmt.Errorf("fabric/bus/nats: %s is bounded at %d, not %d: %w",
					subject, info.Config.MaxMsgs, cfg.MaxMsgs, bus.ErrStreamBound)
			}
		default:
			return fmt.Errorf("fabric/bus/nats: %s is bounded at %d, not %d: %w",
				subject, got, cfg.MaxMsgs, bus.ErrStreamBound)
		}
	} else if err != nil {
		return err
	}
	b.cacheStream(subject, s)
	return nil
}

// BindStream is bus.Limits' read half: the lane has to exist before a durable
// consumer is bound to it, and creating it unbounded is the honest thing for an
// end that is not the one Invariant V's bound is about. The window in which the
// lane is unbounded has no publisher in it — a producer calls LimitStream
// before its first frame — so nothing can outrun the bound by arriving early.
func (b *Bus) BindStream(ctx context.Context, subject string) error {
	cfg := streamCfg(subject)
	cfg.MaxMsgs = -1
	s, err := b.js.CreateStream(ctx, cfg)
	if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
		s, err = b.js.Stream(ctx, cfg.Name)
		if err == nil {
			err = compatibleReliableStream(ctx, s, subject)
		}
	}
	if err != nil {
		return err
	}
	b.cacheStream(subject, s)
	return nil
}

// StreamReaders is bus.Readers: the number of consumers bound to subject's
// lane. Interest retention drops a frame published with none, so a producer
// asks this before its first Send rather than emitting into the void.
func (b *Bus) StreamReaders(ctx context.Context, subject string) (int, error) {
	s, err := b.stream(ctx, subject)
	if err != nil {
		return 0, err
	}
	info, err := s.Info(ctx)
	if err != nil {
		return 0, err
	}
	return info.State.Consumers, nil
}

func streamCfg(subject string) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name: streamName(subject), Subjects: []string{subject},
		Retention: jetstream.InterestPolicy, Discard: jetstream.DiscardNew,
	}
}

// compatibleReliableStream verifies the invariants a Reliable-stream handle
// obtained by name relies on. A stream name is derived from its subject, but
// an administrator (or an older buggy binary) can still have created that name
// with a different subject filter or retention policy. Binding to it would
// either drop this subject's messages
// or change Reliable broadcast into a work queue. MaxMsgs is deliberately not
// checked here: binding must preserve an existing producer's limit.
func compatibleReliableStream(ctx context.Context, s jetstream.Stream, subject string) error {
	info, err := s.Info(ctx)
	if err != nil {
		return err
	}
	cfg := info.Config
	if len(cfg.Subjects) != 1 || cfg.Subjects[0] != subject ||
		cfg.Retention != jetstream.InterestPolicy || cfg.Discard != jetstream.DiscardNew {
		return fmt.Errorf("fabric/bus/nats: stream %s has incompatible subjects/retention/discard", cfg.Name)
	}
	return nil
}

// compatibleStreamSubject is the generic durable-lane check. Generic durable
// topics use JetStream's default LimitsPolicy, while per-call Reliable streams
// use InterestPolicy; stream() can bind either but must never bind a hash-name
// collision or corrupted stream that does not actually carry this subject.
func compatibleStreamSubject(ctx context.Context, s jetstream.Stream, subject string) error {
	info, err := s.Info(ctx)
	if err != nil {
		return err
	}
	if cfg := info.Config; len(cfg.Subjects) != 1 || cfg.Subjects[0] != subject {
		return fmt.Errorf("fabric/bus/nats: stream %s does not carry subject %s", cfg.Name, subject)
	}
	return nil
}

// cacheStream stores the handle under the same key stream() uses, so a
// DurableSubscribe on this subject binds to the declared stream instead of
// racing to create another one beside it.
func (b *Bus) cacheStream(subject string, s jetstream.Stream) {
	b.mu.Lock()
	b.streams[subject] = s
	b.mu.Unlock()
}

// RemoveStream deletes the durable lane for subject and forgets it, so a
// per-call stream (§12: one flow per streaming task) does not outlive its call.
// Nothing else deletes a stream, and a fabricd that has run N streaming tasks
// would otherwise hold N streams, N consumers and N map entries for work that
// finished hours ago.
func (b *Bus) RemoveStream(ctx context.Context, subject string) error {
	b.mu.Lock()
	delete(b.streams, subject)
	b.mu.Unlock()
	err := b.js.DeleteStream(ctx, streamName(subject))
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil
	}
	return err
}

// DurableSubscribe binds a named durable consumer, so a subscriber that was
// away gets what it missed. That is the whole difference from Subscribe and
// the reason the consumer name is a parameter: it is the identity that owns
// the cursor.
func (b *Bus) DurableSubscribe(subject, consumer string, h func(bus.Msg) error) (bus.Sub, error) {
	ctx := context.Background()
	st, err := b.stream(ctx, subject)
	if err != nil {
		return nil, err
	}
	cons, err := st.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: consumer, AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: subject,
		// A handler that keeps failing must not become a busy loop. Without a
		// backoff a Nak is redelivered immediately, so one poisoned message
		// pins a core and drowns the log; without MaxDeliver it does that
		// forever. Five attempts over ~15 s, then JetStream stops offering it.
		MaxDeliver: 5,
		BackOff:    []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second},
		// A consumer nobody is pulling from is reaped. Unsubscribe stops this
		// process from consuming but leaves the durable object on the server,
		// and a §12 lane is InterestPolicy + DiscardNew with the producer's
		// MaxMsgs: an abandoned cursor keeps interest in every frame, so the
		// lane fills to the bound, the server refuses new frames and the next
		// producer's ErrFull retry never ends. It is a threshold and not a
		// delete-on-unsubscribe because "a reader that was briefly away
		// catches up" is the whole difference between this and Subscribe.
		//
		// ponytail: a reader that stops reading for longer than this loses its
		// place; a resume-after-restart property longer than the grace needs
		// the consumer name to be durable state the caller owns, which is a
		// second protocol on this lane.
		InactiveThreshold: consumerGrace,
	})
	if err != nil {
		return nil, err
	}
	cc, err := cons.Consume(func(m jetstream.Msg) {
		// The stream sequence travels with the message so a receiver can tell
		// a redelivery from a new frame (bus.Msg.Seq): a handler that holds a
		// message past AckWait — which is what a Reliable stream's
		// backpressure does by design — gets the same frame offered again.
		var seq uint64
		if md, err := m.Metadata(); err == nil {
			seq = md.Sequence.Stream
		}
		// Ack only on success: a handler that failed has not consumed the
		// message, and JetStream redelivering it is the point of the lane.
		if err := h(bus.Msg{Subject: m.Subject(), Data: m.Data(), Seq: seq}); err == nil {
			// A failed Ack means JetStream will redeliver a message this
			// process has already handled — the duplicate §4.1's idempotency
			// key exists for — and the only place that is visible.
			if err := m.Ack(); err != nil {
				slog.Default().Error("fabric/bus/nats: ack", "subject", m.Subject(), "err", err)
			}
		} else {
			// Delayed, so the retry is the BackOff above rather than an
			// instant redelivery of a message that just failed. A failed Nak
			// is worse than the handler failure it reports: the message is
			// neither acked nor returned, so it waits out AckWait instead of
			// the backoff, and the handler error would otherwise vanish
			// entirely.
			slog.Default().Warn("fabric/bus/nats: durable handler", "subject", m.Subject(), "err", err)
			if err := m.NakWithDelay(time.Second); err != nil {
				slog.Default().Error("fabric/bus/nats: nak", "subject", m.Subject(), "err", err)
			}
		}
	})
	if err != nil {
		return nil, err
	}
	return consumeSub{cc: cc, st: st, name: consumer}, nil
}

// consumerGrace is the backstop for a consumer whose process died without
// unsubscribing. Unsubscribe below deletes the consumer, so this only has to
// cover a crash — generous on purpose, because a Reliable receiver's
// backpressure is a handler that does not return, and a threshold short enough
// to be convenient in a test would reap the cursor of a consumer that is
// merely slow, which is the one thing §12's Reliable row promises not to do.
const consumerGrace = 5 * time.Minute

type consumeSub struct {
	cc   jetstream.ConsumeContext
	st   jetstream.Stream
	name string
}

// Unsubscribe stops consuming *and* deletes the durable consumer. Stopping
// alone leaves the cursor on the server, and on an InterestPolicy + DiscardNew
// lane a cursor nobody pulls from retains every frame: the stream fills to its
// MaxMsgs bound, the server refuses new frames, and the next producer blocks
// forever on a lane whose only reader is gone. It also made StreamReaders — the
// fact ProvideStream waits on — count readers that no longer exist.
func (s consumeSub) Unsubscribe() error {
	s.cc.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := s.st.DeleteConsumer(ctx, s.name)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		return nil
	}
	return err
}

func (b *Bus) stream(ctx context.Context, subject string) (jetstream.Stream, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if s, ok := b.streams[subject]; ok {
		return s, nil
	}
	// Create first and bind on a name conflict. CreateOrUpdate is unsafe here:
	// this path runs on every cache miss (including a process restart), and its
	// sparse config used to erase a producer's MaxMsgs, InterestPolicy and
	// DiscardNew from an existing live lane.
	// Generic durable topics retain messages even when their consumer is away;
	// per-call Reliable streams establish InterestPolicy explicitly through
	// BindStream/LimitStream before they reach this helper.
	cfg := jetstream.StreamConfig{Name: streamName(subject), Subjects: []string{subject}}
	s, err := b.js.CreateStream(ctx, cfg)
	if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
		s, err = b.js.Stream(ctx, cfg.Name)
		if err == nil {
			err = compatibleStreamSubject(ctx, s, subject)
		}
	}
	if err != nil {
		return nil, err
	}
	b.streams[subject] = s
	return s, nil
}

// streamName turns a subject into a legal stream name: NATS allows
// [A-Za-z0-9_-] there, and a §9.2 subject is dots and those.
//
// A hash and not a character filter. Punching '.' out to '_' is not injective —
// stream "a.b" and stream "a_b" both became "S_A_B" — and two live named flows
// sharing one JetStream stream is not a cosmetic clash: the second producer's
// CreateStream returns ErrStreamNameAlreadyInUse, it binds to the *other*
// flow's lane, its frames go to a subject that lane does not carry, and
// removeStreamLater tearing down either one deletes the other's live stream and
// everything still held in it. The same non-injectivity was fixed for the
// durable cursor (fabric.consumerName); this is the other half of it.
func streamName(subject string) string {
	sum := blake3.Sum256([]byte(subject))
	return "S_" + hex.EncodeToString(sum[:16])
}

// ---- liveness (FABRIC_WORKERS) -------------------------------------------

// Announce writes one liveness key. The bucket's TTL is the expiry, so the ttl
// argument is accepted and not used per key: §9.2 gives FABRIC_WORKERS one TTL
// for every advert in it, and a per-key TTL would be a second number that can
// disagree with the one the coordinator filters on.
func (b *Bus) Announce(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	kv, err := b.bucket(key)
	if err != nil {
		return err
	}
	_, err = kv.Put(ctx, key, val)
	return err
}

// Watch replays the current keys under prefix and then follows them.
//
// prefix is a subject prefix ending in "." (bus.KeyWorkers), which becomes a
// NATS key filter by appending ">". A delete and a purge arrive as gone=true.
//
// A bucket TTL expiry does NOT: JetStream removes the message and sends no
// delete marker, so the key simply stops being reported and a watcher started
// later never sees it at all. That is why §6's liveness is the coordinator's
// judgement on last_heartbeat_at and not this flag — the flag is the prompt
// path, the timestamp is the one that cannot be missed.
func (b *Bus) Watch(prefix string, h func(key string, val []byte, gone bool)) (bus.Sub, error) {
	kv, err := b.bucket(prefix)
	if err != nil {
		return nil, err
	}
	w, err := kv.Watch(context.Background(), strings.TrimSuffix(prefix, ".")+".>")
	if err != nil {
		return nil, err
	}
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			case e, ok := <-w.Updates():
				if !ok {
					return
				}
				// nil marks the end of the initial replay, not a key.
				if e == nil {
					continue
				}
				h(e.Key(), e.Value(), e.Operation() != jetstream.KeyValuePut)
			}
		}
	}()
	return &watchSub{w: w, done: done}, nil
}

type watchSub struct {
	w    jetstream.KeyWatcher
	done chan struct{}
	once sync.Once
}

func (s *watchSub) Unsubscribe() error {
	var err error
	s.once.Do(func() {
		close(s.done)
		err = s.w.Stop()
	})
	return err
}

// bucket routes a key to FABRIC_WORKERS or FABRIC_CELLS by its §9.2 prefix.
// The Bus interface has one Announce/Watch pair and §9.2 has two buckets, and
// the key already says which: the alternative is a bucket argument on the
// interface, which every transport that has one namespace would have to ignore.
func (b *Bus) bucket(key string) (jetstream.KeyValue, error) {
	switch {
	case strings.HasPrefix(key, bus.KeyWorkers(b.cell)):
		return b.workers, nil
	case strings.HasPrefix(key, bus.KeyCells(b.cell)):
		return b.cells, nil
	}
	return nil, fmt.Errorf("fabric/bus/nats: key %q is in no §9.2 bucket for cell %q", key, b.cell)
}

// ---- CAS (FABRIC_CELLS) --------------------------------------------------

func (b *Bus) Get(ctx context.Context, key string) (bus.Entry, error) {
	kv, err := b.bucket(key)
	if err != nil {
		return bus.Entry{}, err
	}
	e, err := kv.Get(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		// nats.go collapses a tombstone into ErrKeyNotFound — jetstream/kv.go
		// maps ErrKeyDeleted onto it in both Get and GetRevision — and the two
		// are not the same thing to Claim, which reads never-written as "nobody
		// has ever led this cell" and creates epoch 1. A deleted or purged
		// coord.<cell> would therefore reset the counter Invariant IV says only
		// rises, under workers that still remember epoch 7 and would refuse the
		// new leader forever with STALE_COORDINATOR. The history is the only
		// place the distinction survives, and it costs one extra round trip on
		// the miss — the path that was about to write the key anyway.
		if deleted(ctx, kv, key) {
			return bus.Entry{}, bus.ErrKeyDeleted
		}
		return bus.Entry{}, bus.ErrKeyNotFound
	}
	if err != nil {
		return bus.Entry{}, err
	}
	return bus.Entry{Value: e.Value(), Revision: e.Revision()}, nil
}

// deleted reports whether the last thing that happened to key was a delete or
// purge marker. A history read that fails is reported as not-deleted: the
// caller is on the not-found path either way, and turning a bus hiccup into
// ErrKeyDeleted would wedge Claim on a cell nobody has ever led.
func deleted(ctx context.Context, kv jetstream.KeyValue, key string) bool {
	h, err := kv.History(ctx, key)
	if err != nil || len(h) == 0 {
		return false
	}
	return h[len(h)-1].Operation() != jetstream.KeyValuePut
}

func (b *Bus) Create(ctx context.Context, key string, val []byte) (uint64, error) {
	kv, err := b.bucket(key)
	if err != nil {
		return 0, err
	}
	rev, err := kv.Create(ctx, key, val)
	if errors.Is(err, jetstream.ErrKeyExists) {
		return 0, bus.ErrConflict
	}
	return rev, err
}

func (b *Bus) Update(ctx context.Context, key string, val []byte, rev uint64) (uint64, error) {
	kv, err := b.bucket(key)
	if err != nil {
		return 0, err
	}
	got, err := kv.Update(ctx, key, val, rev)
	if err != nil && isWrongRevision(err) {
		return 0, bus.ErrConflict
	}
	return got, err
}

// isWrongRevision is the CAS refusal. JetStream reports it as a wrong
// last-sequence API error rather than a sentinel, so it is matched on the
// error code the server sends.
func isWrongRevision(err error) bool {
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence
	}
	return false
}

// ---- objects (FABRIC_OBJECTS) --------------------------------------------

func (b *Bus) PutObject(ctx context.Context, name string, r io.Reader) error {
	if b.durableReplicas == 3 {
		if err := b.validateReplicatedStream(ctx, "OBJ_"+objectsBucket, true); err != nil {
			return err
		}
	}
	os, err := b.objectStore(ctx)
	if err != nil {
		return err
	}
	_, err = os.Put(ctx, jetstream.ObjectMeta{Name: name}, r)
	return err
}

func (b *Bus) GetObject(ctx context.Context, name string) (io.ReadCloser, error) {
	os, err := b.objectStore(ctx)
	if err != nil {
		return nil, err
	}
	res, err := os.Get(ctx, name)
	if errors.Is(err, jetstream.ErrObjectNotFound) {
		return nil, bus.ErrKeyNotFound
	}
	return res, err
}

func (b *Bus) objectStore(ctx context.Context) (jetstream.ObjectStore, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.objects != nil {
		return b.objects, nil
	}
	// openKV's rule, which this used to be the one exception to: the process
	// that owns the server owns the topology, and everyone else binds what it
	// made. The exception was not visible as a bug because CreateOrUpdate
	// succeeds either way — it cost a worker the $JS.API.STREAM.CREATE verb,
	// account-wide, to do what a bind does.
	open := b.js.ObjectStore
	if b.durableReplicas == 3 {
		os, err := open(ctx, objectsBucket)
		if errors.Is(err, jetstream.ErrBucketNotFound) && b.provisionStorage {
			os, err = b.js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: objectsBucket, Storage: jetstream.FileStorage, Replicas: 3})
		}
		if err != nil {
			return nil, err
		}
		if err := b.validateReplicatedStream(ctx, "OBJ_"+objectsBucket, true); err != nil {
			return nil, err
		}
		b.objects = os
		return os, nil
	}
	if b.srv != nil {
		open = func(ctx context.Context, _ string) (jetstream.ObjectStore, error) {
			return b.js.CreateOrUpdateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: objectsBucket})
		}
	}
	os, err := open(ctx, objectsBucket)
	if err != nil {
		return nil, err
	}
	b.objects = os
	return os, nil
}
