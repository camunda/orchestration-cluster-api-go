package camunda

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/auth"
	"github.com/camunda/orchestration-cluster-api-go/v11/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// oauthPerRPC attaches an OAuth bearer token to each gRPC call.
type oauthPerRPC struct {
	ts     *auth.TokenSource
	secure bool
}

func (o *oauthPerRPC) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	tok, err := o.ts.Token(ctx)
	if err != nil {
		return nil, err
	}
	return map[string]string{"authorization": "Bearer " + tok}, nil
}

func (o *oauthPerRPC) RequireTransportSecurity() bool { return o.secure }

// staticBearerPerRPC attaches a static bearer token to each gRPC call.
type staticBearerPerRPC struct {
	token  string
	secure bool
}

func (s *staticBearerPerRPC) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + s.token}, nil
}

func (s *staticBearerPerRPC) RequireTransportSecurity() bool { return s.secure }

// grpcConn dials the Zeebe gRPC gateway using the client's transport-security and
// auth configuration. Transport security is enabled when mTLS material is
// configured or the REST address is https; otherwise the connection is plaintext.
func (c *CamundaClient) grpcConn() (*grpc.ClientConn, error) {
	// Read any TLS files once (New already did unless a custom HTTP option
	// bypassed SDK TLS), so the dial and the inspection share the same bytes.
	tlsMat, err := c.tlsMaterial()
	if err != nil {
		return nil, err
	}
	tlsConf, err := buildTLSConfig(tlsMat)
	if err != nil {
		return nil, err
	}
	if tlsConf != nil && (c.cfg.HTTPClient != nil || c.cfg.Transport != nil) {
		// New skipped the CNSA inspection (REST bypasses SDK TLS), but this
		// dial uses the SDK TLS material, so inspect it now.
		logWeakTLSKeys(c.logger, tlsMat)
	}
	var creds credentials.TransportCredentials
	secure := false
	switch {
	case tlsConf != nil:
		creds = credentials.NewTLS(tlsConf)
		secure = true
	case strings.HasPrefix(strings.ToLower(c.cfg.RestAddress), "https"):
		creds = credentials.NewTLS(systemTLSConfig())
		secure = true
	default:
		creds = insecure.NewCredentials()
	}

	opts := []grpc.DialOption{grpc.WithTransportCredentials(creds), grpc.WithUserAgent(userAgent(c.cfg))}
	if c.cfg.AuthStrategy == AuthOAuth {
		// Reuse the material read above instead of rereading the files.
		rc := *c.cfg
		rc.TLS = tlsMat
		ts, err := newOAuthTokenSource(&rc, c.clock)
		if err != nil {
			return nil, err
		}
		opts = append(opts, grpc.WithPerRPCCredentials(&oauthPerRPC{ts: ts, secure: secure}))
	}
	if c.cfg.AuthStrategy == AuthBearer {
		opts = append(opts, grpc.WithPerRPCCredentials(&staticBearerPerRPC{token: c.cfg.BearerToken, secure: secure}))
	}
	return grpc.NewClient(c.cfg.GrpcAddress, opts...)
}

// StreamJobWorker activates jobs over the Zeebe gRPC StreamActivatedJobs stream
// and completes (with any job result, see CompletionHandler), fails, or throws
// BPMN errors over gRPC. Unlike the REST JobWorker it does not poll: the engine
// pushes jobs as they become available.
type StreamJobWorker struct {
	client           *CamundaClient
	jobType          string
	handler          JobHandler
	name             string
	maxConcurrent    int
	timeout          time.Duration
	fetchVariables   []string
	reconnectBackoff time.Duration
	pollInterval     time.Duration
	pollMaxJobs      int
	pollBackoff      StreamPollBackoff
	tenantIDs        []string
	tenantFilter     TenantFilterEnum
	withLease        bool
	jobCommandRetry  *JobCommandRetryConfig
	jobCmd           JobCommandRetryConfig // resolved once in NewStreamJobWorker
	// streamUp reports whether a gRPC stream is currently open. The sidecar poll
	// only backs off while it is: during a stream outage the poll is the only
	// delivery channel and must run at the base interval.
	streamUp atomic.Bool
	// streamChanged is signalled (non-blocking, capacity 1) whenever streamUp
	// flips, so a sidecar sleeping out a backed-off delay wakes immediately and
	// polls again from the base interval.
	streamChanged chan struct{}
	// maxLifetime and inactivityTimeout bound each stream; <= 0 disables. See
	// WithStreamMaxLifetime and WithStreamInactivityTimeout.
	maxLifetime       time.Duration
	inactivityTimeout time.Duration
	// startupDelay is drawn once, when the worker is built; see startupJitter.
	startupDelay time.Duration
	// configErr is set when a worker option (the job-command retry override
	// or the tenant filter) is invalid; Run returns it before starting.
	configErr error

	// dial is an injectable seam for tests; nil means use client.grpcConn.
	dial func(ctx context.Context) (*grpc.ClientConn, error)
}

// StreamWorkerOption customizes a StreamJobWorker.
type StreamWorkerOption func(*StreamJobWorker)

// WithStreamWorkerName sets the worker name reported to the engine.
func WithStreamWorkerName(name string) StreamWorkerOption {
	return func(w *StreamJobWorker) { w.name = name }
}

// WithStreamMaxConcurrentJobs caps the number of jobs handled concurrently.
func WithStreamMaxConcurrentJobs(n int) StreamWorkerOption {
	return func(w *StreamJobWorker) {
		if n > 0 {
			w.maxConcurrent = n
		}
	}
}

// WithStreamJobTimeout sets how long a streamed job is exclusively locked to this worker.
func WithStreamJobTimeout(d time.Duration) StreamWorkerOption {
	return func(w *StreamJobWorker) { w.timeout = d }
}

// WithStreamFetchVariables restricts the variables fetched with each job. Empty fetches all.
func WithStreamFetchVariables(vars ...string) StreamWorkerOption {
	return func(w *StreamJobWorker) { w.fetchVariables = vars }
}

// defaultStreamReconnectBackoff is the pause before reopening an ended stream
// when none is configured.
const defaultStreamReconnectBackoff = time.Second

// WithStreamReconnectBackoff sets the pause before reopening the stream after it
// ends. A non-positive d means the default of 1s: nothing else paces reconnects,
// so a stream that keeps failing would otherwise be reopened in a tight loop.
func WithStreamReconnectBackoff(d time.Duration) StreamWorkerOption {
	// Normalize here, not in the closure: one option may be applied to several
	// workers concurrently, so the closure must only read d.
	if d <= 0 {
		d = defaultStreamReconnectBackoff
	}
	return func(w *StreamJobWorker) { w.reconnectBackoff = d }
}

// WithStreamPollInterval sets the interval between REST sidecar-poll cycles. The
// sidecar poll is a low-frequency safety net that picks up jobs the stream may
// have missed (e.g. jobs re-queued after a timeout or during a brief reconnect).
// A value <= 0 disables the sidecar poll entirely (pure gRPC streaming).
func WithStreamPollInterval(d time.Duration) StreamWorkerOption {
	return func(w *StreamJobWorker) { w.pollInterval = d }
}

// StreamPollBackoff configures how the REST sidecar poll backs off while it
// keeps coming back empty (Camunda Java client parity). After a poll that
// activates no jobs, the next delay is the current delay × Multiplier, capped at
// Max, then jittered by ±Jitter (a fraction of the delay) and clamped to Max
// again. Backoff applies only while the gRPC stream is open; while it is
// disconnected the poll runs at the poll interval. A poll that activates
// at least one job resets the delay to the poll interval (WithStreamPollInterval).
// A failed poll waits the kernel retry delay (doubling from 100 ms, capped at
// 2 s, jittered), never less than the current delay.
//
// A Multiplier <= 1 disables the backoff: the poll then runs at the fixed poll
// interval regardless of the result.
type StreamPollBackoff struct {
	Multiplier float64
	Jitter     float64
	Max        time.Duration
}

// DefaultStreamPollBackoff is the sidecar-poll empty-result backoff the Camunda
// Java client uses: ×1.6, ±10% jitter, capped at 60 s.
var DefaultStreamPollBackoff = StreamPollBackoff{Multiplier: 1.6, Jitter: 0.1, Max: time.Minute}

// WithStreamPollBackoff sets the empty-poll backoff of the REST sidecar poll.
// Defaults to DefaultStreamPollBackoff; pass StreamPollBackoff{} to disable it
// and poll at the fixed WithStreamPollInterval.
func WithStreamPollBackoff(b StreamPollBackoff) StreamWorkerOption {
	return func(w *StreamJobWorker) { w.pollBackoff = b }
}

// nextDelay returns the delay before the next sidecar poll, given the delay
// that preceded the poll just made and how many jobs it activated. base is the
// configured poll interval; the result is never below it.
func (b StreamPollBackoff) nextDelay(current, base time.Duration, activated int, r Random) time.Duration {
	if activated > 0 || b.Multiplier <= 1 {
		return base
	}
	next := float64(current) * b.Multiplier
	if b.Max > 0 && next > float64(b.Max) {
		next = float64(b.Max)
	}
	if b.Jitter > 0 && r != nil {
		next += next * b.Jitter * (r.Float64()*2 - 1)
	}
	if b.Max > 0 && next > float64(b.Max) {
		next = float64(b.Max)
	}
	d := time.Duration(next)
	if d < base {
		d = base
	}
	return d
}

// sidecarDelay returns the next sidecar-poll delay. While the gRPC stream is
// down the poll is the only delivery channel, so it runs at the base interval
// instead of backing off.
func (w *StreamJobWorker) sidecarDelay(current time.Duration, activated int, streamUp bool) time.Duration {
	if !streamUp {
		return w.pollInterval
	}
	return w.pollBackoff.nextDelay(current, w.pollInterval, activated, w.client.random)
}

// WithStreamPollMaxJobs caps the number of jobs activated per REST sidecar-poll cycle.
func WithStreamPollMaxJobs(n int) StreamWorkerOption {
	return func(w *StreamJobWorker) {
		if n > 0 {
			w.pollMaxJobs = n
		}
	}
}

// WithStreamTenantIDs restricts job activation to the given tenant ids,
// overriding the client's default tenant. An empty list keeps the default. The
// engine ignores the list under TENANTFILTERENUM_ASSIGNED (WithStreamTenantFilter).
func WithStreamTenantIDs(ids ...string) StreamWorkerOption {
	return func(w *StreamJobWorker) { w.tenantIDs = ids }
}

// WithStreamTenantFilter sets how the engine selects the tenants to activate
// jobs for, on both the gRPC stream and the REST sidecar poll:
//   - TENANTFILTERENUM_PROVIDED (the default) uses the worker's tenant ids: those
//     of WithStreamTenantIDs, or the client's default tenant.
//   - TENANTFILTERENUM_ASSIGNED uses every tenant assigned to the authenticated
//     principal. The client's default tenant is then not sent.
//
// An empty filter keeps the default; any other value makes Run return an
// ErrConfig error.
func WithStreamTenantFilter(filter TenantFilterEnum) StreamWorkerOption {
	return func(w *StreamJobWorker) { w.tenantFilter = filter }
}

// WithStreamJobCommandRetry sets this worker's job-command retry configuration,
// overriding the client's (WithJobCommandRetry, then the environment). An empty
// mode or a non-positive margin keeps the client's value for that field.
func WithStreamJobCommandRetry(jc JobCommandRetryConfig) StreamWorkerOption {
	return func(w *StreamJobWorker) {
		cp := jc // each worker owns its copy, even when the option is shared
		w.jobCommandRetry = &cp
	}
}

// WithStreamJobLease requests leased jobs. Each job then carries a distinct
// lease token, which this worker sends back on complete, fail, and throw-error.
// The engine rejects a command bearing a stale token, fencing the job against a
// superseded activation — for example after the job timed out and another worker
// picked it up.
//
// Off by default, matching the gateway's own default. Enabling it requires an
// engine that supports job leases: a gateway that ignores the field would leave
// every acknowledgement unfenced, so a job arriving without a token fails the
// activation with ErrLeaseNotHonored rather than being handled unfenced. It
// covers both channels: the gRPC stream and the REST sidecar poll (see
// WithStreamPollInterval).
func WithStreamJobLease(enabled bool) StreamWorkerOption {
	return func(w *StreamJobWorker) { w.withLease = enabled }
}

// Defaults for the stream-lifecycle safeguards, matching the Camunda Java client.
const (
	DefaultStreamMaxLifetime       = 8 * time.Hour
	DefaultStreamInactivityTimeout = 10 * time.Minute
)

// streamDeadlineJitter is the fraction by which each stream's lifetime and
// inactivity deadlines are shortened at random: a deadline is drawn uniformly
// from [(1-streamDeadlineJitter)*d, d], so a fleet started together does not
// recycle all its streams in the same instant.
const streamDeadlineJitter = 0.1

// errStreamRecycled is the cancellation cause for a stream the worker recycles
// itself (max lifetime or inactivity). Run reopens such a stream immediately.
var errStreamRecycled = errors.New("job stream recycled")

// WithStreamMaxLifetime sets the maximum lifetime of one job stream (default
// DefaultStreamMaxLifetime, 8h). When it is reached the stream is closed and a
// new one opened at once, so streams rebalance across gateways after a scale-out
// or restart. Jobs already received keep running and are acknowledged normally.
// Each stream's deadline is jittered down by up to 10% to spread recycling
// across a fleet. A value <= 0 disables it.
//
// Rebalancing only helps when a new stream can reach a different gateway: true
// behind a request-level (L7) gRPC load balancer, but not behind a plain L4 load
// balancer, because the worker reuses its HTTP/2 connection. L4 deployments need
// DNS or client-side balancing to benefit.
func WithStreamMaxLifetime(d time.Duration) StreamWorkerOption {
	return func(w *StreamJobWorker) { w.maxLifetime = d }
}

// WithStreamInactivityTimeout sets how long a stream may go without delivering a
// job before it is canceled and reopened (default
// DefaultStreamInactivityTimeout, 10m). The timer resets on every received job,
// and is jittered down by up to 10%. It catches streams whose transport stays
// healthy but which no longer deliver jobs. A value <= 0 disables it. When both
// are enabled it must be less than the max lifetime, or Run returns an ErrConfig
// error.
func WithStreamInactivityTimeout(d time.Duration) StreamWorkerOption {
	return func(w *StreamJobWorker) { w.inactivityTimeout = d }
}

// jitterDeadline draws a deadline uniformly from [(1-streamDeadlineJitter)*d, d].
func jitterDeadline(r Random, d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return d - time.Duration(r.Float64()*streamDeadlineJitter*float64(d))
}

// NewStreamJobWorker creates a gRPC streaming worker for jobType. Defaults are
// seeded from the client's CAMUNDA_WORKER_* configuration and can be overridden
// with options.
func (c *CamundaClient) NewStreamJobWorker(jobType string, handler JobHandler, opts ...StreamWorkerOption) *StreamJobWorker {
	wd := c.cfg.WorkerDefaults
	w := &StreamJobWorker{
		client:           c,
		jobType:          jobType,
		handler:          handler,
		name:             wd.Name,
		maxConcurrent:    wd.MaxConcurrentJobs,
		timeout:          time.Duration(wd.TimeoutMs) * time.Millisecond,
		reconnectBackoff: defaultStreamReconnectBackoff,
		streamChanged:    make(chan struct{}, 1),
		pollInterval:     30 * time.Second,
		pollMaxJobs:      32,
		pollBackoff:      DefaultStreamPollBackoff,

		maxLifetime:       DefaultStreamMaxLifetime,
		inactivityTimeout: DefaultStreamInactivityTimeout,
	}
	if w.maxConcurrent <= 0 {
		w.maxConcurrent = 1
	}
	for _, o := range opts {
		o(w)
	}
	c.registerWorkerCapacity(w.maxConcurrent)
	var tenantErr error
	w.tenantIDs, w.tenantFilter, tenantErr = c.resolveWorkerTenants(w.tenantIDs, w.tenantFilter)
	// Resolve once, into a value the worker owns: later client or option
	// changes cannot reach this worker, and its acks read no shared state.
	w.jobCmd = c.resolveJobCommandRetry(w.jobCommandRetry)
	w.configErr = errors.Join(validateJobCommandRetry(w.jobCmd), tenantErr)
	w.startupDelay = startupJitter(c.random, wd.StartupJitterMaxSeconds)
	return w
}

// Run opens the job stream and dispatches jobs until ctx is canceled. The gRPC
// connection is held for the worker's lifetime and the stream is reopened (after
// reconnectBackoff) whenever it ends, so in-flight acknowledgements are never cut
// off by a reconnect. Run blocks; call it in a goroutine to run alongside other
// work.
//
// A worker configured with a startup jitter (CAMUNDA_WORKER_STARTUP_JITTER_MAX_SECONDS)
// first waits out its delay on the client's clock.
//
// If the client's Clock fails while ctx is live, the worker cannot pace its
// reconnects: it stops, waits for in-flight handlers and returns that error.
func (w *StreamJobWorker) Run(ctx context.Context) error {
	if w.configErr != nil {
		return w.configErr
	}
	if w.maxLifetime > 0 && w.inactivityTimeout > 0 && w.inactivityTimeout >= w.maxLifetime {
		return configErrorf("stream inactivity timeout (%s) must be less than the max stream lifetime (%s)",
			w.inactivityTimeout, w.maxLifetime)
	}
	if err := waitStartup(ctx, w.client.clock, w.startupDelay); err != nil {
		return err
	}
	dial := w.dial
	if dial == nil {
		dial = func(context.Context) (*grpc.ClientConn, error) { return w.client.grpcConn() }
	}
	conn, err := dial(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	gw := pb.NewGatewayClient(conn)
	sem := make(chan struct{}, w.maxConcurrent)
	var wg sync.WaitGroup

	// Sidecar poll: a low-frequency REST safety net running alongside the stream,
	// sharing the same concurrency limit. Poll-activated jobs are acknowledged
	// over REST (they carry no gRPC lease token); the broker guarantees single
	// activation, so a job is never delivered by both the stream and the poll.
	pollCtx, stopPoll := context.WithCancel(ctx)
	defer stopPoll()
	if w.pollInterval > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.runSidecarPoll(pollCtx, ctx, sem, &wg); liveClockErr(pollCtx, err) != nil {
				w.client.logger.Warn("sidecar poll stopped: its clock failed", "type", w.jobType, "error", err)
			}
		}()
	}

	var clockErr error
	for ctx.Err() == nil {
		streamErr := w.streamOnce(ctx, gw, sem, &wg)
		if ctx.Err() != nil {
			break
		}
		if errors.Is(streamErr, errStreamRecycled) {
			// A deliberate recycle: reopen at once, with no backoff.
			continue
		}
		if streamErr != nil {
			w.client.logger.Warn("job stream ended; reconnecting", "type", w.jobType, "error", streamErr)
		}
		if err := w.client.clock.Sleep(ctx, w.reconnectBackoff); err != nil {
			clockErr = liveClockErr(ctx, err)
			break
		}
	}

	if clockErr != nil {
		w.client.logger.Error("worker stopping: its clock failed", "type", w.jobType, "error", clockErr)
	}
	stopPoll()
	wg.Wait()
	if clockErr != nil {
		return clockErr
	}
	return ctx.Err()
}

// streamOnce opens a single StreamActivatedJobs stream and dispatches jobs until
// the stream ends or ctx is canceled. It returns the stream's terminating error
// (nil on a clean close).
func (w *StreamJobWorker) streamOnce(ctx context.Context, gw pb.GatewayClient, sem chan struct{}, wg *sync.WaitGroup) error {
	req := &pb.StreamActivatedJobsRequest{
		Type:      w.jobType,
		Worker:    w.name,
		Timeout:   w.timeout.Milliseconds(),
		WithLease: w.withLease,
	}
	if len(w.fetchVariables) > 0 {
		req.FetchVariable = w.fetchVariables
	}
	if len(w.tenantIDs) > 0 {
		req.TenantIds = w.tenantIDs
	}
	if w.tenantFilter == TENANTFILTERENUM_ASSIGNED {
		req.TenantFilter = pb.TenantFilter_ASSIGNED
	}

	// The RPC outlives this call unless its context is canceled: returning while the
	// stream is still healthy (a rejected lease) would leave the gateway holding it
	// open and delivering onto it while Run reconnects. Handlers keep the worker's
	// ctx, so canceling this one does not disturb jobs already dispatched.
	streamCtx, cancelStream := context.WithCancelCause(ctx)
	defer cancelStream(nil)

	stream, err := gw.StreamActivatedJobs(streamCtx, req)
	if err != nil {
		return err
	}
	// A deliberate recycle (max lifetime / inactivity) is not an outage: the
	// sidecar-visible stream state stays up across it, so a healthy recycle
	// neither wakes a backed-off poll nor resets its delay. Only a real
	// disconnect -- a failed open or a stream that ends for any other reason --
	// flips it down (and back up once a new stream actually opens).
	if !w.streamUp.Load() {
		w.setStreamUp(true)
	}
	defer func() {
		if !errors.Is(context.Cause(streamCtx), errStreamRecycled) {
			w.setStreamUp(false)
		}
	}()

	activity := make(chan struct{}, 1)
	watchDone := make(chan struct{})
	// Cancel before waiting: the watcher only returns once the stream ends.
	defer func() { cancelStream(nil); <-watchDone }()
	go func() {
		defer close(watchDone)
		w.watchStream(streamCtx, cancelStream, activity)
	}()

	for {
		aj, err := stream.Recv()
		if err != nil {
			if cause := context.Cause(streamCtx); errors.Is(cause, errStreamRecycled) && ctx.Err() == nil {
				return cause
			}
			return err
		}
		select {
		case activity <- struct{}{}:
		default:
		}
		// Ending the stream rather than skipping the job: the reconnect loop logs and
		// backs off, where skipping would spin silently on every job the server sends.
		if err := requireLeasePresence(w.withLease, aj.GetJobLeaseToken()); err != nil {
			return err
		}
		job := newGRPCJob(aj, w.client.clock)
		// Track before waiting for a handler slot, so an older activation
		// already being handled sees this newer one at once (jobSuperseded).
		untrack := w.client.trackActivation(job)
		// A deliberately recycled stream must not wait on a free handler slot to
		// reopen: with every slot busy, parking here only on the worker context
		// would miss the recycle -- the watchdog cancels streamCtx and returns,
		// so nothing wakes this select until a handler finishes, and with a
		// permanently parked handler the stream would never be recycled nor
		// reopened. Select on streamCtx too, so the recycle interrupts the wait
		// and Run reopens the stream at once; the received job is not lost,
		// because the gateway requeues an activated job that is never
		// acknowledged once its lock expires.
		select {
		case sem <- struct{}{}:
		case <-streamCtx.Done():
			untrack()
			if cause := context.Cause(streamCtx); errors.Is(cause, errStreamRecycled) && ctx.Err() == nil {
				return cause
			}
			return streamCtx.Err()
		case <-ctx.Done():
			untrack()
			return ctx.Err()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			defer untrack()
			w.handle(ctx, gw, job)
		}()
	}
}

// watchStream enforces the stream's max lifetime and inactivity timeout,
// canceling the stream with errStreamRecycled when either expires. It returns
// when the stream context ends. Each received job is signaled on activity.
//
// The deadlines are real time, not the injected clock: they bound a transport,
// so they must pass in wall time even for a client running on an EngineClock,
// whose After would advance engine time instead of waiting.
func (w *StreamJobWorker) watchStream(ctx context.Context, cancel context.CancelCauseFunc, activity <-chan struct{}) {
	rnd := w.client.random
	var lifetimeC <-chan time.Time
	if d := jitterDeadline(rnd, w.maxLifetime); d > 0 {
		lifetimeC = time.After(d) //nolint:forbidigo // a transport bound, not cadence: engine time would misfire it
	}
	// One inactivity timer per stream, reset on activity: the receive path is
	// hot, so it must not allocate a fresh timer per job.
	var idle *time.Timer
	var idleC <-chan time.Time
	if d := jitterDeadline(rnd, w.inactivityTimeout); d > 0 {
		idle = time.NewTimer(d) //nolint:forbidigo // a transport bound, not cadence: engine time would misfire it
		defer idle.Stop()
		idleC = idle.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-activity:
			// A job arrived: restart the inactivity timer. Since Go 1.23 Reset
			// on an unstopped timer discards any stale pending value.
			if idle != nil {
				idle.Reset(jitterDeadline(rnd, w.inactivityTimeout))
			}
		case <-lifetimeC:
			w.client.logger.Debug("job stream reached max lifetime; recycling", "type", w.jobType)
			cancel(fmt.Errorf("%w: max lifetime reached", errStreamRecycled))
			return
		case <-idleC:
			w.client.logger.Debug("job stream inactive; recycling", "type", w.jobType)
			cancel(fmt.Errorf("%w: inactivity timeout", errStreamRecycled))
			return
		}
	}
}

// runSidecarPoll runs an immediate backfill poll and then a recurring poll until
// ctx is canceled. The delay starts at pollInterval, grows by pollBackoff while
// polls come back empty while the stream is open, and resets to pollInterval when a poll activates jobs or the stream is down. Poll errors are swallowed (the stream is
// the primary channel); the next cycle retries. Poll-activated jobs are
// acknowledged over REST. Handlers run under handlerCtx, which outlives a poll
// stopped on its own. It returns the error of the wait that ended it, or nil.
func (w *StreamJobWorker) runSidecarPoll(ctx, handlerCtx context.Context, sem chan struct{}, wg *sync.WaitGroup) error {
	idle := w.pollInterval // empty-poll cadence, independent of error backoff
	failures := 0          // consecutive failed polls; drives the error backoff
	// The kernel's activation limiter sizes the batch; a poll never overlaps
	// the dispatch of the one before.
	limit := newActivationLimiter(w.pollMaxJobs, w.client.cfg.BackpressureProfile == ProfileLegacy)
	for ctx.Err() == nil {
		// activate.auth-backoff: the sidecar shares the client's auth window.
		if allowed, wait, cleared := w.client.auth.probe(); !allowed {
			if err := sleepAuth(ctx, w.client.clock, cleared, wait, 0); err != nil {
				return err
			}
			continue
		}
		jobs, err := w.pollOnce(ctx, limit.CurrentLimit)
		limit = activationOutcome(limit, err)
		var authWait time.Duration
		var authCleared <-chan struct{}
		if err != nil && ctx.Err() == nil && classifyActivationError(err) == contract.ErrAuth {
			authWait, authCleared = w.client.auth.rejected()
		}
		if err != nil && ctx.Err() == nil {
			if errors.Is(err, ErrLeaseNotHonored) {
				// The documented fail-loud path. An ordinary sidecar failure stays at
				// Debug because the stream is the primary channel and the next cycle
				// retries, but a lease-incompatible server rejects every poll forever,
				// so it must be visible at the default level like the other two paths.
				w.client.logger.Warn("sidecar poll rejected: server does not honor job leases",
					"type", w.jobType, "error", err)
			} else {
				w.client.logger.Debug("sidecar poll failed", "type", w.jobType, "error", err)
			}
		}
		// Track the whole batch before dispatch: every job in it is already
		// activated, so older activations must see them while slots are full.
		batch := make([]*Job, len(jobs))
		untracks := make([]func(), len(jobs))
		for i := range jobs {
			batch[i] = newRESTJob(jobs[i], w.client.clock)
			untracks[i] = w.client.trackActivation(batch[i])
		}
		for i, job := range batch {
			untrack := untracks[i]
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				for _, u := range untracks[i:] {
					u()
				}
				return nil
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				defer untrack()
				vars, herr := w.client.invokeHandler(handlerCtx, w.handler, job, w.jobCmd)
				ackCtx, cancel := context.WithTimeout(context.WithoutCancel(handlerCtx), commandAckTimeout)
				defer cancel()
				w.client.restAck(ackCtx, job, vars, herr, w.jobCmd)
			}()
		}
		var wait time.Duration
		if err == nil {
			failures = 0
			idle = w.sidecarDelay(idle, len(jobs), w.streamUp.Load())
			wait = idle
		} else {
			// Back off failed activations with the kernel retry delay, never
			// sooner than the current cadence (pollInterval while the stream
			// is down, the idle delay while it is up). The error wait is kept
			// separate from the idle cadence, so a failure never inflates the
			// empty-poll cadence that later polls (and failures) build on.
			failures++
			floor := idle
			if !w.streamUp.Load() {
				floor = w.pollInterval
			}
			wait = sidecarErrorDelay(w.client.random, failures, floor)
		}
		if authWait > 0 {
			// Hold the client's auth window (woken early when it clears),
			// never shorter than the sidecar's own error delay.
			if err := sleepAuth(ctx, w.client.clock, authCleared, authWait, wait); err != nil {
				return err
			}
			continue
		}
		start := w.client.clock.Now()
		woke, err := w.sidecarSleep(ctx, wait)
		if err != nil {
			return err
		}
		if woke {
			// Stream state changed mid-sleep: a disconnect makes the poll the only
			// channel, a reconnect starts a fresh idle backoff, so the idle cadence
			// restarts from pollInterval. The next poll still waits at least
			// pollInterval after the previous one (so a flapping stream cannot
			// drive REST polls at the reconnect cadence) and, after a failed poll,
			// the full error-retry delay: a wake never shortens the error backoff.
			idle = w.pollInterval
			minWait := w.pollInterval
			if failures > 0 {
				minWait = max(minWait, wait)
			}
			if rest := minWait - w.client.clock.Now().Sub(start); rest > 0 {
				if err := w.client.clock.Sleep(ctx, rest); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// setStreamUp records the stream state and wakes the sidecar poll if it changed.
func (w *StreamJobWorker) setStreamUp(up bool) {
	if w.streamUp.Swap(up) == up {
		return
	}
	select {
	case w.streamChanged <- struct{}{}:
	default:
	}
}

// sidecarSleep sleeps for d, returning early with woke=true when the stream
// state changes. It returns ctx's error if ctx is done.
func (w *StreamJobWorker) sidecarSleep(ctx context.Context, d time.Duration) (woke bool, err error) {
	sleepCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-w.streamChanged:
			woke = true
			cancel()
		case <-sleepCtx.Done():
		}
	}()
	serr := w.client.clock.Sleep(sleepCtx, d)
	cancel()
	<-done
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if woke {
		return true, nil
	}
	return false, serr
}

// pollOnce activates up to maxJobs jobs over REST.
func (w *StreamJobWorker) pollOnce(ctx context.Context, maxJobs int) ([]camundaapi.ActivatedJobResult, error) {
	req := camundaapi.NewJobActivationRequest(w.jobType, w.timeout.Milliseconds(), int32(maxJobs))
	if w.name != "" {
		req.SetWorker(w.name)
	}
	if len(w.fetchVariables) > 0 {
		req.SetFetchVariable(w.fetchVariables)
	}
	if len(w.tenantIDs) > 0 {
		req.SetTenantIds(toTenantIDs(w.tenantIDs))
	}
	req.SetTenantFilter(w.tenantFilter)
	if w.withLease {
		req.SetWithLease(true)
	}
	result, resp, err := w.client.raw.JobAPI.ActivateJobs(ctx).JobActivationRequest(*req).Execute()
	if err != nil {
		return nil, w.client.wrapError(resp, err)
	}
	jobs := result.GetJobs()
	for i := range jobs {
		if err := requireLeasePresence(w.withLease, string(jobs[i].GetJobLeaseToken())); err != nil {
			return nil, err
		}
	}
	return jobs, nil
}

func (w *StreamJobWorker) handle(ctx context.Context, gw pb.GatewayClient, job *Job) {
	vars, err := w.client.invokeHandler(ctx, w.handler, job, w.jobCmd)

	// Acknowledge even while shutting down so a completed handler's result is not
	// dropped because Run's ctx was canceled. Bound the ack with its own timeout.
	ackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandAckTimeout)
	defer cancel()

	var result *pb.JobResult
	if err == nil {
		var r *JobResult
		if r, err = completionResult(job, vars); err == nil {
			result, err = grpcJobResult(r)
		}
	}
	switch d := w.client.decideHandler(job, err); d.Command {
	case contract.HandlerThrow:
		w.throwError(ackCtx, gw, job, d.bpmn)
	case contract.HandlerFail:
		w.failJob(ackCtx, gw, job, d.failure)
	case contract.HandlerComplete:
		w.completeJob(ackCtx, gw, job, vars, result)
	}
}

func (w *StreamJobWorker) completeJob(ctx context.Context, gw pb.GatewayClient, job *Job, vars map[string]any, result *pb.JobResult) {
	key, err := strconv.ParseInt(job.key, 10, 64)
	if err != nil {
		w.client.logger.Error("complete job failed: invalid key", "job", job.key, "error", err)
		return
	}
	req := &pb.CompleteJobRequest{JobKey: key}
	if len(vars) > 0 {
		b, err := json.Marshal(vars)
		if err != nil {
			// Do not send the command without the variables the handler set:
			// the REST path fails the same way instead of dropping them.
			w.client.logger.Error("complete job failed: cannot encode variables", "job", job.key, "error", err)
			return
		}
		req.Variables = string(b)
	}
	req.Result = result
	if job.businessID != nil {
		bid := string(*job.businessID)
		req.BusinessId = &bid
	}
	if job.leaseToken != "" {
		req.JobLeaseToken = &job.leaseToken
	}
	w.client.runGRPCJobCommand(ctx, job, "completeJob", w.jobCmd,
		func(ctx context.Context) error {
			_, err := gw.CompleteJob(ctx, req)
			return err
		})
}

func (w *StreamJobWorker) failJob(ctx context.Context, gw pb.GatewayClient, job *Job, cause error) {
	key, err := strconv.ParseInt(job.key, 10, 64)
	if err != nil {
		w.client.logger.Error("fail job failed: invalid key", "job", job.key, "error", err)
		return
	}
	f := asJobFailure(cause)
	req := &pb.FailJobRequest{JobKey: key, Retries: f.failRetries(job), RetryBackOff: f.retryBackOffMillis()}
	if cause != nil {
		req.ErrorMessage = f.errorMessage()
	}
	if len(f.Variables) > 0 {
		b, err := json.Marshal(f.Variables)
		if err != nil {
			// Do not send the command without the variables the handler set:
			// the REST path fails the same way instead of dropping them.
			w.client.logger.Error("fail job failed: cannot encode variables", "job", job.key, "error", err)
			return
		}
		req.Variables = string(b)
	}
	if job.leaseToken != "" {
		req.JobLeaseToken = &job.leaseToken
	}
	w.client.runGRPCJobCommand(ctx, job, "failJob", w.jobCmd,
		func(ctx context.Context) error {
			_, err := gw.FailJob(ctx, req)
			return err
		})
}

func (w *StreamJobWorker) throwError(ctx context.Context, gw pb.GatewayClient, job *Job, bpmn *BpmnError) {
	key, err := strconv.ParseInt(job.key, 10, 64)
	if err != nil {
		w.client.logger.Error("throw job error failed: invalid key", "job", job.key, "error", err)
		return
	}
	req := &pb.ThrowErrorRequest{JobKey: key, ErrorCode: bpmn.Code, ErrorMessage: bpmn.Message}
	if len(bpmn.Variables) > 0 {
		b, err := json.Marshal(bpmn.Variables)
		if err != nil {
			// Do not send the command without the variables the handler set:
			// the REST path fails the same way instead of dropping them.
			w.client.logger.Error("throw job error failed: cannot encode variables", "job", job.key, "error", err)
			return
		}
		req.Variables = string(b)
	}
	if job.leaseToken != "" {
		req.JobLeaseToken = &job.leaseToken
	}
	w.client.runGRPCJobCommand(ctx, job, "throwError", w.jobCmd,
		func(ctx context.Context) error {
			_, err := gw.ThrowError(ctx, req)
			return err
		})
}
