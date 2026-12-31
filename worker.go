package camunda

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/falcon"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

// JobWorker polls for jobs of a given type and dispatches them to a handler with
// bounded concurrency. Job completion, failure, and BPMN-error operations are
// drain operations and bypass the client-side backpressure gate.
type JobWorker struct {
	client         *CamundaClient
	jobType        string
	handler        JobHandler
	name           string
	maxConcurrent  int
	timeout        time.Duration
	requestTimeout time.Duration
	pollInterval   time.Duration
	fetchVariables []string
	tenantIDs      []string
	tenantFilter   TenantFilterEnum
	withLease      bool
	// jobCommandRetry overrides the client's job-command retry configuration.
	jobCommandRetry *JobCommandRetryConfig
	// jobCmd is the effective job-command retry configuration, resolved once
	// when the worker is built.
	jobCmd JobCommandRetryConfig
	// startupDelay is drawn once, when the worker is built; see startupJitter.
	startupDelay time.Duration
	// configErr is set when a worker option (the job-command retry override
	// or the tenant filter) is invalid; Run returns it before starting.
	configErr error
}

// WorkerOption customizes a JobWorker.
type WorkerOption func(*JobWorker)

// WithWorkerName sets the worker name reported to the engine.
func WithWorkerName(name string) WorkerOption {
	return func(w *JobWorker) { w.name = name }
}

// WithMaxConcurrentJobs caps the number of jobs handled concurrently.
func WithMaxConcurrentJobs(n int) WorkerOption {
	return func(w *JobWorker) {
		if n > 0 {
			w.maxConcurrent = n
		}
	}
}

// WithJobTimeout sets how long an activated job is exclusively locked to this worker.
func WithJobTimeout(d time.Duration) WorkerOption {
	return func(w *JobWorker) { w.timeout = d }
}

// WithRequestTimeout sets the long-poll request timeout for job activation.
func WithRequestTimeout(d time.Duration) WorkerOption {
	return func(w *JobWorker) { w.requestTimeout = d }
}

// WithPollInterval sets the pause after a successful poll that returned no jobs.
// The interval applies to successful polls only: a poll that returns jobs
// re-polls at once, and a worker at capacity does not wait this interval
// either; it polls again as soon as enough slots free up.
//
// Failed activations do not follow this cadence; the wait depends on the
// failure class:
//   - Other errors back off by the kernel RetryDelay: an exponential delay
//     starting at 2s and capped at 60s, with equal jitter, floored at the poll
//     interval. The backoff resets on the next successful poll.
//   - A backpressure answer holds for a fixed max(poll interval, 100ms); it
//     does not grow the exponential backoff.
//   - An authentication failure (401/403) also opens the client-wide auth
//     gate shared by all workers: a non-jittered window of 2s, 4s, 8s…
//     capped at 60s. The worker waits the longer of that window and the poll
//     interval, or less if a successful request elsewhere clears the gate.
func WithPollInterval(d time.Duration) WorkerOption {
	return func(w *JobWorker) { w.pollInterval = d }
}

// WithFetchVariables restricts the variables fetched with each job. Empty fetches all.
func WithFetchVariables(vars ...string) WorkerOption {
	return func(w *JobWorker) { w.fetchVariables = vars }
}

// WithWorkerTenantIDs restricts job activation to the given tenant ids,
// overriding the client's default tenant. An empty list keeps the default. The
// engine ignores the list under TENANTFILTERENUM_ASSIGNED (WithWorkerTenantFilter).
func WithWorkerTenantIDs(ids ...string) WorkerOption {
	return func(w *JobWorker) { w.tenantIDs = ids }
}

// WithWorkerTenantFilter sets how the engine selects the tenants to activate
// jobs for:
//   - TENANTFILTERENUM_PROVIDED (the default) uses the worker's tenant ids: those
//     of WithWorkerTenantIDs, or the client's default tenant.
//   - TENANTFILTERENUM_ASSIGNED uses every tenant assigned to the authenticated
//     principal. The client's default tenant is then not sent.
//
// The FALCON command stream cannot carry the filter, so a worker using
// TENANTFILTERENUM_ASSIGNED always polls over REST. An empty filter keeps the
// default; any other value makes Run return an ErrConfig error.
func WithWorkerTenantFilter(filter TenantFilterEnum) WorkerOption {
	return func(w *JobWorker) { w.tenantFilter = filter }
}

// WithJobLease activates jobs with a lease. Each job then carries a lease token,
// which this worker sends back on complete, fail, and throw-error. The engine
// rejects a command bearing a stale token, fencing the job against a superseded
// activation — for example after the job timed out and another worker picked it
// up.
//
// Off by default, matching the engine's own default. Enabling it requires an
// engine that supports job leases: a server that ignores the flag would leave
// every acknowledgement unfenced, so a job arriving without a token fails the
// activation with ErrLeaseNotHonored rather than being handled unfenced. It has
// no effect when jobs arrive over the FALCON command stream, which activates them
// outside the REST activation API.
func WithJobLease(enabled bool) WorkerOption {
	return func(w *JobWorker) { w.withLease = enabled }
}

// WithWorkerJobCommandRetry sets this worker's job-command retry configuration,
// overriding the client's (WithJobCommandRetry, then the environment). An empty
// mode or a non-positive margin keeps the client's value for that field.
func WithWorkerJobCommandRetry(jc JobCommandRetryConfig) WorkerOption {
	return func(w *JobWorker) {
		cp := jc // each worker owns its copy, even when the option is shared
		w.jobCommandRetry = &cp
	}
}

// NewJobWorker creates a worker for jobType. Defaults are seeded from the
// client's CAMUNDA_WORKER_* configuration and can be overridden with options.
func (c *CamundaClient) NewJobWorker(jobType string, handler JobHandler, opts ...WorkerOption) *JobWorker {
	wd := c.cfg.WorkerDefaults
	w := &JobWorker{
		client:         c,
		jobType:        jobType,
		handler:        handler,
		name:           wd.Name,
		maxConcurrent:  wd.MaxConcurrentJobs,
		timeout:        time.Duration(wd.TimeoutMs) * time.Millisecond,
		requestTimeout: time.Duration(wd.RequestTimeoutMs) * time.Millisecond,
		pollInterval:   contractDefaultMs("worker.pollIntervalMs"),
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

// startupJitter draws the delay a worker waits before it first polls, spreading
// a fleet that restarts together. It is drawn when the worker is built rather
// than in Run: Run is normally started on its own goroutine, so drawing there
// would hand a seeded source's sequence to workers in scheduler order.
func startupJitter(r Random, maxSeconds int) time.Duration {
	if maxSeconds <= 0 {
		return 0
	}
	return time.Duration(r.Float64() * float64(maxSeconds) * float64(time.Second))
}

// waitStartup waits out a worker's startup delay on clock.
func waitStartup(ctx context.Context, clock Clock, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	return clock.Sleep(ctx, d)
}

// Run polls and dispatches jobs until ctx is canceled, then waits for in-flight
// handlers to finish and returns ctx.Err(). Run blocks; call it in a goroutine to
// run alongside other work.
//
// A worker configured with a startup jitter (CAMUNDA_WORKER_STARTUP_JITTER_MAX_SECONDS)
// first waits out its delay on the client's clock.
//
// When the gateway advertises the FALCON command stream (a nanobpmn gateway) and
// FALCON is enabled, jobs are pushed over a WebSocket subscription instead of
// REST long-polling. If the subscription cannot be established (e.g. a proxy
// blocks WebSockets), or is lost and cannot be restored, the worker transparently
// falls back to REST polling, and tries the stream again from time to time. A
// worker whose tenant filter is TENANTFILTERENUM_ASSIGNED never uses the stream,
// which cannot carry the filter.
//
// If the client's Clock fails while ctx is live, the worker cannot pace its polls:
// it stops activating jobs, waits for in-flight handlers and returns that error.
func (w *JobWorker) Run(ctx context.Context) error {
	if w.configErr != nil {
		return w.configErr
	}
	if err := waitStartup(ctx, w.client.clock, w.startupDelay); err != nil {
		return err
	}
	r := &workerRun{w: w, link: contract.NewDefaultFalconLink(),
		gate: newSlotGate(w.maxConcurrent, w.client.cfg.BackpressureProfile == ProfileLegacy),
		poll: contract.NewPoll(pollIntervalMs(w.pollInterval),
			int(activationRetryBase.Milliseconds()), int(activationRetryMax.Milliseconds()))}
	// The subscribe frame has no tenant filter: subscribing would silently
	// activate for the wrong tenants, so such a worker stays on REST.
	restOnly := w.tenantFilter == TENANTFILTERENUM_ASSIGNED
	var caps *falcon.Caps
	if !restOnly {
		caps = w.client.falconCaps(ctx)
	}
	if caps == nil && w.client.cfg.FalconEnabled() && ctx.Err() == nil {
		w.client.logger.Info("falcon enabled but command stream not in use; worker using REST job polling",
			"type", w.jobType)
	}
	var clockErr error
	for ctx.Err() == nil {
		if restOnly {
			// Unsupported is never probed again, so runRESTPoll only returns
			// when ctx ends or the clock fails.
			r.stepLink(contract.LinkProbeUnsupported)
		} else if caps == nil {
			r.stepLink(w.client.falconRejection())
		} else if err := r.runFalcon(ctx, caps); err != nil {
			r.stepLink(contract.LinkProbeRejected)
			w.client.logger.Warn("falcon subscribe failed; falling back to REST job polling",
				"type", w.jobType, "error", err)
		}
		if ctx.Err() != nil {
			break
		}
		// Returns when the kernel probes the stream again, ctx ends, or the
		// clock fails.
		if clockErr = r.runRESTPoll(ctx); clockErr != nil {
			w.client.logger.Error("worker stopping: its clock failed", "type", w.jobType, "error", clockErr)
			break
		}
		if ctx.Err() == nil && !restOnly {
			caps = w.client.refreshFalconCaps(ctx)
		}
	}
	r.gate.stop()
	r.wg.Wait()
	r.closeStream()
	if clockErr != nil {
		return clockErr
	}
	return ctx.Err()
}

// workerRun is the state of one Run, shared by its transports: a worker that
// changes transport keeps its slots, its running handlers and its poll backoff.
type workerRun struct {
	w    *JobWorker
	gate *slotGate
	wg   sync.WaitGroup
	// poll is the kernel poll machine (contract.PollState): it decides every
	// wait between activations. The worker only classifies the response.
	poll contract.PollState
	// link is the kernel's FALCON link machine: it decides when the worker
	// uses the stream, when it gives it up, and when it probes it again.
	link contract.FalconLink

	// mu guards the current subscription. A slot freed while one is live is
	// returned to it as a delivery credit, whichever transport activated the
	// job; owed counts those freed while it is being established.
	mu   sync.Mutex
	sw   *falcon.StreamWorker
	owed int64
}

func (r *workerRun) stepLink(ev contract.LinkEvent) contract.LinkOutput {
	out, next := r.link.Step(ev, falcon.LinkNowMs(r.w.client.clock))
	r.link = next
	return out
}

// dispatch runs handle for a job whose slot is already reserved.
func (r *workerRun) dispatch(untrack func(), handle func()) {
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer r.release()
		defer untrack()
		handle()
	}()
}

// release frees a slot, then returns the delivery credit it occupied.
func (r *workerRun) release() {
	r.mu.Lock()
	r.gate.release()
	sw := r.sw
	if sw == nil {
		r.owed++
	}
	r.mu.Unlock()
	if sw != nil {
		sw.Replenish(1)
	}
}

func (r *workerRun) closeStream() {
	r.mu.Lock()
	sw := r.sw
	r.sw = nil
	r.mu.Unlock()
	if sw != nil {
		sw.Close()
	}
}

// subscribe establishes the job subscription. Jobs still running from an earlier
// transport keep their part of the credit window.
func (r *workerRun) subscribe(caps *falcon.Caps) (*falcon.StreamWorker, error) {
	w := r.w
	r.mu.Lock()
	held := r.gate.inFlight()
	r.owed = 0
	r.mu.Unlock()
	sw, err := falcon.Subscribe(caps.Endpoints, w.client.falconDialer, falcon.SubscribeArgs{
		JobType:        w.jobType,
		JobCredits:     int64(w.maxConcurrent),
		Held:           int64(held),
		FetchVariables: w.fetchVariables,
		TimeoutMs:      w.timeout.Milliseconds(),
		Worker:         w.name,
		TenantIDs:      w.tenantIDs,
		Link:           r.link,
		OnActivation: func(route contract.FrameRoute) {
			w.client.bp.RouteOutcome(route.Class, route.Status)
		},
	})
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.sw = sw
	owed := r.owed
	r.mu.Unlock()
	if owed > 0 {
		sw.Replenish(owed)
	}
	return sw, nil
}

// runFalcon subscribes to the command stream and dispatches pushed jobs. It
// returns nil once ctx is canceled or the kernel gave the link up (r.link then
// says when to probe again), or a non-nil error if the initial subscribe fails.
func (r *workerRun) runFalcon(ctx context.Context, caps *falcon.Caps) error {
	w := r.w
	sw, err := r.subscribe(caps)
	if err != nil {
		return err
	}
	// The gate bounds in-flight jobs plus unacknowledged job commands by
	// maxConcurrent: a slot (and the job's delivery credit) is returned only
	// once the job's command is settled by its commandResult.
	for ctx.Err() == nil {
		// Read before NextJob, so a job pushed just before the end is not missed.
		link, gaveUp := sw.GaveUp()
		raw, ok := sw.NextJob(ctx, 500*time.Millisecond)
		if !ok {
			if gaveUp {
				r.link = link
				r.closeStream()
				w.client.logger.Info("falcon link given up; worker using REST job polling",
					"type", w.jobType, "failures", link.MaxFailures, "reprobeMs", link.ReprobeMs)
				return nil
			}
			continue
		}
		var ajr camundaapi.ActivatedJobResult
		if err := json.Unmarshal(raw, &ajr); err != nil {
			// Undecodable push (protocol drift or a gateway bug): log a diagnostic,
			// replenish the consumed credit, and skip rather than losing the slot
			// silently. The raw payload is omitted as it may be large or sensitive.
			w.client.logger.Warn("falcon: skipping undecodable job frame", "type", w.jobType, "error", err)
			sw.Replenish(1)
			continue
		}
		job := newRESTJob(ajr, w.client.clock)
		untrack := w.client.trackActivation(job)
		for r.gate.acquire(1) == 0 {
			if r.gate.wait(ctx) != nil {
				untrack()
				return nil
			}
		}
		r.dispatch(untrack, func() { w.handleFalcon(ctx, sw, job) })
	}
	return nil
}

// falconJobResultUnsupported is the failure message for a job completed with a
// job result over the FALCON command stream.
const falconJobResultUnsupported = "Job results (user task corrections/denial, ad-hoc sub-process results) " +
	"cannot be sent over the FALCON command stream; set CAMUNDA_FORCE_REST=true to use the REST transport"

// handleFalcon runs the handler and acknowledges the job over the command
// stream. It returns once the acknowledgement is settled by its commandResult
// or its REST fallback ends; the caller then frees the slot and replenishes one
// delivery credit. A lost link or a missing ack is an unknown outcome, never
// success, and is not resent.
//
// The command stream's completeJob frame has no result field, so a completion
// carrying a job result fails the job instead. Completing it without the result
// would be wrong, not just lossy: it would approve a task the handler denied.
func (w *JobWorker) handleFalcon(ctx context.Context, sw *falcon.StreamWorker, job *Job) {
	vars, err := w.client.invokeHandler(ctx, w.handler, job, w.jobCmd)
	// As on REST: acknowledge even while the worker shuts down, bounded by its
	// own timeout.
	ackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandAckTimeout)
	defer cancel()
	_ = w.client.falconAck(ackCtx, sw, job, vars, err, w.jobCmd)
}

// slotGate is the worker's adapter around the contract kernel's slot machine
// (contract.SlotState): it owns the lock and the wake channel, and changes the
// in-flight count only through the kernel.
//
// It also holds the kernel's activation limiter (contract.Backpressure): a
// 429/503 answer to an activation lowers the number of jobs the worker keeps
// activated, a streak of healthy ones raises it back to maxConcurrent.
//
// The poll loop never sleeps a fixed interval while at capacity: it blocks on
// wake, so the kernel's wakePoller (full -> not full: do not wait out
// pollInterval) always holds. Release signals wake once the free part of the
// current limit reaches the kernel's ActivationFloor (a quarter of the limit, at
// least one) or the worker becomes idle. The floor stops a large worker from
// micro-polling one job at a time; the idle rule ensures a tail of fewer jobs
// never stalls the worker.
type slotGate struct {
	mu    sync.Mutex
	slots contract.SlotState
	bp    contract.Backpressure
	// wake has capacity one, so a release while the poller is not waiting is
	// remembered instead of lost, and releases never block.
	wake chan struct{}
	// eager makes every release wake the poller, whatever the floor. It
	// is set while activated overflow jobs wait for a slot: their leases are
	// already running, so any freed slot must be used at once.
	eager bool
}

// activationRecoveryWindow is how many healthy activations in a row raise a
// lowered activation limit by one step.
const activationRecoveryWindow = 16

// newActivationLimiter builds the kernel's activation limiter for up to maxJobs
// jobs, never lowered below the kernel's ActivationFloor.
func newActivationLimiter(maxJobs int, observeOnly bool) contract.Backpressure {
	return contract.NewBackpressure(contract.ActivationFloor(maxJobs), maxJobs, activationRecoveryWindow, observeOnly)
}

// activationOutcome feeds the outcome of an activation to the limiter. An error
// that is not backpressure says nothing about load.
func activationOutcome(bp contract.Backpressure, err error) contract.Backpressure {
	if err == nil {
		return bp.OnHealthy()
	}
	if status, ok := StatusCode(err); ok && contract.IsBackpressureStatus(status) {
		return bp.OnBackpressure()
	}
	return bp
}

func newSlotGate(maxConcurrent int, observeOnly bool) *slotGate {
	if maxConcurrent < 1 {
		maxConcurrent = 1
	}
	// The activation request carries maxJobs as int32.
	if maxConcurrent > math.MaxInt32 {
		maxConcurrent = math.MaxInt32
	}
	return &slotGate{
		slots: contract.NewSlotState(maxConcurrent),
		bp:    newActivationLimiter(maxConcurrent, observeOnly),
		wake:  make(chan struct{}, 1),
	}
}

// observe feeds the outcome of an activation to the limiter.
func (g *slotGate) observe(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.bp = activationOutcome(g.bp, err)
}

// room returns how many jobs the kernel lets the worker activate now, 0 when it
// does not admit the activation. The caller holds mu.
func (g *slotGate) room() int {
	if !g.bp.AdmitsRPC(contract.RPCActivate, g.slots.InFlight) {
		return 0
	}
	return g.slots.RequestedBatchSize(g.bp.CurrentLimit - g.slots.InFlight)
}

// free returns the batch size the kernel allows the worker to request now, or 0
// when it should wait: below the floor while jobs are still in flight.
func (g *slotGate) free() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	n := g.room()
	if n < contract.ActivationFloor(g.bp.CurrentLimit) && g.slots.InFlight > 0 {
		return 0
	}
	return n
}

// acquire reserves slots for n activated jobs and returns how many the kernel
// granted (fewer only if the broker returned more jobs than requested). In the
// same critical section it sets eager when jobs are left over, so a release
// racing the caller can never miss the overflow and drop a wake.
func (g *slotGate) acquire(n int) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	var taken int
	taken, g.slots = g.slots.Reserve(n)
	g.eager = taken < n
	return taken
}

// release frees one slot and wakes the poller if the free part of
// the limit reached the floor.
func (g *slotGate) release() {
	g.mu.Lock()
	_, g.slots = g.slots.Release(1)
	wake := g.eager || g.slots.InFlight == 0 || g.room() >= contract.ActivationFloor(g.bp.CurrentLimit)
	g.mu.Unlock()
	if wake {
		select {
		case g.wake <- struct{}{}:
		default:
		}
	}
}

// inFlight returns the number of reserved slots.
func (g *slotGate) inFlight() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.slots.InFlight
}

// setEager switches wake-on-any-release on or off (see eager).
func (g *slotGate) setEager(on bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.eager = on
}

// stop marks the slot machine stopped: it requests no further batch.
func (g *slotGate) stop() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.slots = g.slots.MarkStopped()
}

// wait blocks until release signals or ctx is canceled.
func (g *slotGate) wait(ctx context.Context) error {
	select {
	case <-g.wake:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// queuedJob is an activated job waiting for a slot. It is registered with the
// client (trackActivation) on receipt, so jobSuperseded sees it while queued.
type queuedJob struct {
	job     *Job
	untrack func()
}

// dropExpired discards queued activations whose deadline has passed: their
// lease is gone, so another worker may already hold the job and running the
// handler could duplicate its side effects. Jobs with no deadline are kept.
// Dropped jobs are unregistered.
func dropExpired(jobs []queuedJob, now time.Time) []queuedJob {
	kept := jobs[:0]
	for _, q := range jobs {
		if dl := q.job.deadline; !dl.IsZero() && !now.Before(dl) {
			q.untrack()
			continue
		}
		kept = append(kept, q)
	}
	return kept
}

// runRESTPoll is the REST long-polling worker loop (also the FALCON fallback).
//
// At capacity it waits for a slot to open rather than for pollInterval; the
// interval paces empty successful polls only. Failed activations back off by
// the kernel RetryDelay (activationRetryBase doubling to activationRetryMax),
// floored at pollInterval.
//
// It returns nil when ctx ends or the stream is due a probe, and the clock's error
// when a wait fails while ctx is live: polling on would skip the required delay.
func (r *workerRun) runRESTPoll(ctx context.Context) error {
	w, gate := r.w, r.gate
	// overflow holds jobs the broker returned beyond the requested batch. They
	// are dispatched only once a slot is reserved for each, so every running
	// handler stays accounted for, and no new activation happens meanwhile.
	// They are registered on receipt so a newer activation is never missed by
	// the supersession fence while it waits.
	var overflow []queuedJob

	dispatch := func(q queuedJob) {
		r.dispatch(q.untrack, func() { w.handle(ctx, q.job) })
	}
	defer func() {
		for _, q := range overflow {
			q.untrack()
		}
	}()

	for ctx.Err() == nil {
		if len(overflow) > 0 {
			overflow = dropExpired(overflow, w.client.clock.Now())
			if len(overflow) == 0 {
				gate.setEager(false)
				continue
			}
			taken := gate.acquire(len(overflow))
			for _, q := range overflow[:taken] {
				dispatch(q)
			}
			// acquire left eager set if jobs remain: they are already
			// activated, so any freed slot must wake the poller.
			overflow = overflow[taken:]
			if len(overflow) > 0 {
				if err := gate.wait(ctx); err != nil {
					break
				}
			}
			continue
		}

		if r.stepLink(contract.LinkTick).Action == contract.LinkActionDial {
			return nil
		}

		free := gate.free()
		if free <= 0 {
			if err := r.waitForSlot(ctx); err != nil {
				return err
			}
			continue
		}

		// activate.auth-backoff: while the client is rejected, only one
		// probe per kernel window goes out across all its workers.
		if allowed, wait, cleared := w.client.auth.probe(); !allowed {
			if err := sleepAuth(ctx, w.client.clock, cleared, wait, 0); err != nil {
				return liveClockErr(ctx, err)
			}
			continue
		}

		jobs, err := w.activate(ctx, free)
		gate.observe(err)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			class := classifyActivationError(err)
			out, next := r.poll.Step(contract.PollActivateError, 0, class, 0)
			r.poll = next
			wait := pollWait(w.client.random, out)
			var authWait time.Duration
			var cleared <-chan struct{}
			if class == contract.ErrAuth {
				authWait, cleared = w.client.auth.rejected()
			}
			w.client.logger.Warn("activate jobs failed", "type", w.jobType, "error", err, "attempt", r.poll.Streak)
			if err := sleepAuth(ctx, w.client.clock, cleared, authWait, wait); err != nil {
				return liveClockErr(ctx, err)
			}
			continue
		}
		// activate.backoff-reset: any successful activation, with or
		// without jobs, resets the streak.
		out, next := r.poll.Step(contract.PollActivateOk, len(jobs), contract.ErrTransient, 0)
		r.poll = next

		// Register the whole batch before dispatching any of it.
		batch := make([]queuedJob, len(jobs))
		for i := range jobs {
			job := newRESTJob(jobs[i], w.client.clock)
			batch[i] = queuedJob{job: job, untrack: w.client.trackActivation(job)}
		}
		taken := gate.acquire(len(batch))
		for _, q := range batch[:taken] {
			dispatch(q)
		}
		overflow = append(overflow, batch[taken:]...)

		if !out.Ready {
			if err := sleepCtx(ctx, w.client.clock, pollWait(w.client.random, out)); err != nil {
				return liveClockErr(ctx, err)
			}
		}
	}
	return nil
}

// liveClockErr is the error of a failed wait, or nil when the wait only ended
// because ctx did.
func liveClockErr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return nil
	}
	return err
}

// waitForSlot waits until the gate signals a free slot, ctx ends, or the
// kernel's link machine is due to probe the stream again: busy handlers must not
// hold that back. It returns the clock's error when that wait fails.
func (r *workerRun) waitForSlot(ctx context.Context) error {
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	failed := make(chan error, 1)
	if r.link.Supported && r.link.ReprobeMs > 0 {
		clock := r.w.client.clock
		elapsed := falcon.LinkNowMs(clock) - r.link.SinceMs
		if elapsed < 0 {
			elapsed += contract.GateMsLast + 1 // the reading wrapped
		}
		left := max(r.link.ReprobeMs-elapsed, 1)
		go func() {
			err := clock.Sleep(wctx, time.Duration(left)*time.Millisecond)
			if err = liveClockErr(wctx, err); err != nil {
				failed <- err
			}
			cancel()
		}()
	}
	_ = r.gate.wait(wctx)
	select {
	case err := <-failed:
		return liveClockErr(ctx, err)
	default:
		return nil
	}
}

// toTenantIDs brands a slice of plain tenant-id strings as []camundaapi.TenantId for
// the generated request setters.
func toTenantIDs(ids []string) []camundaapi.TenantId {
	out := make([]camundaapi.TenantId, len(ids))
	for i, id := range ids {
		out[i] = camundaapi.TenantId(id)
	}
	return out
}

func (w *JobWorker) activate(ctx context.Context, maxJobs int) ([]camundaapi.ActivatedJobResult, error) {
	// newSlotGate already caps capacity, but the bound must hold here, at the
	// conversion, for every caller. The conversion sits inside the guard so
	// CodeQL can see the bound (it does not follow a clamp-then-convert).
	batch := int32(math.MaxInt32)
	if maxJobs < math.MaxInt32 {
		batch = int32(maxJobs)
	}
	req := camundaapi.NewJobActivationRequest(w.jobType, w.timeout.Milliseconds(), batch)
	if w.name != "" {
		req.SetWorker(w.name)
	}
	if w.requestTimeout > 0 {
		req.SetRequestTimeout(w.requestTimeout.Milliseconds())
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
	// The poll loop owns activation backoff and the transient streak, so a
	// failure must reach it rather than be retried inside the transport.
	result, resp, err := w.client.raw.JobAPI.ActivateJobs(retry.WithSingleAttempt(ctx)).JobActivationRequest(*req).Execute()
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

// invokeHandler runs h and converts a panic into an ordinary handler error, so
// the caller's existing fail path applies.
//
// A job handler runs on its own goroutine, and in Go an unrecovered panic on any
// goroutine terminates the whole process. Without this, one handler that writes
// to a nil map, indexes out of range, or asserts the wrong type on a job
// variable takes down the host application — and because the job is never
// acknowledged, it also sits unavailable until its timeout expires instead of
// being retried promptly. Recovering turns that into one failed job.
//
// The panic value and its stack go to the SDK log at error level, where a
// crashing process would have printed them anyway. They are kept out of the
// returned error, because that message is sent to the cluster as the incident's
// error message, where it is both widely visible and durable, and a panic value
// can carry job-variable content (see camunda/sdk-infra#89).
func (c *CamundaClient) invokeHandler(ctx context.Context, h JobHandler, job *Job,
	jc JobCommandRetryConfig) (vars map[string]any, err error) {
	// The trace is scoped to this client: a same-numbered job on another
	// cluster, sent with a shared context, neither blocks nor suppresses
	// this job's commands.
	trace := &retry.CommandTrace{Scope: c.traceScope}
	// A command sent outside an activated-job helper (the raw or generated
	// client) is warned about the moment its outcome becomes unknown, so a
	// slow or blocked handler never delays or suppresses the warning.
	trace.OnUnknown = func(tc retry.TracedCommand) {
		c.logProvisionalUnknownJobCommand(jobCommandName(tc.Kind), tc.JobKey, tc.Result.Attempts)
	}
	// The job's own ledger: activated-job helpers record into it whatever
	// context the handler passes them.
	job.ledger = trace
	// The worker's resolved configuration travels by value: a handler's
	// commands never read state the worker (or anyone else) can change.
	ctx = context.WithValue(ctx, workerJobCommandRetryKey{}, jc)
	// A command for this job sent through the generated client (not a
	// *ActivatedJob helper) follows the same retry rule and lease deadline as
	// the worker's own commands. Each command keeps its own result.
	policy := c.jobCommandPolicy(job, jc)
	policy.Result, policy.JobKey, policy.Scope = nil, job.key, c.traceScope
	ctx = retry.WithJobCommandPolicy(ctx, policy)
	// The panic is recovered inside callHandler, so the one-terminal-command
	// guard below also runs when a handler completes its job and then panics:
	// the worker must then not send failJob as a second terminal command.
	vars, err = c.callHandler(retry.WithCommandTrace(ctx, trace), h, job)
	// Take the job over before deciding on the worker's own acknowledgement:
	// a command the handler still has in flight (for example from a goroutine
	// it left running) is refused from here on, and one already in flight
	// means the worker must not send its own.
	// Only this activation is sealed and consulted: a command for another
	// lease token of the job is another activation's (an unfenced command
	// cannot be told apart, so it still counts).
	ackAllowed := trace.SealActivation(job.key, job.leaseToken)
	// Every possibly-applied command nobody logged gets its warning, once,
	// whichever activation it targeted and whatever the handler returned.
	defer c.warnUnloggedUnknown(trace, job)
	if err = c.markTracedJobCommandErr(err, job, trace); err != nil {
		if _, ok := ownJobCommandErr(err, job); ok {
			// The returned command error may not be the one with an unknown
			// outcome (a refusal, or a helper's earlier 400 returned while a
			// generated FailJob 504 was swallowed): warn about any
			// possibly-applied command nobody has logged, exactly once.
			c.warnUnloggedUnknown(trace, job)
			return vars, err
		}
	}
	// The handler sent a terminal command for its own job that may have been
	// applied (success, settled retry, or an unknown outcome). Whatever the
	// handler returns, the worker must send no second terminal command (no
	// completion, and no failJob/throwError follow-up).
	if tc, ok := trace.PossiblyAppliedActivation(job.key, job.leaseToken); ok {
		// A failed command with an unknown outcome that no helper logged (for
		// example the generated CompleteJob, whose error the handler swallowed)
		// gets its aggregated warning here, once.
		c.warnUnloggedUnknown(trace, job)
		cause := err
		if cause == nil {
			cause = errHandlerAcknowledged
		}
		return nil, &jobCommandError{command: jobCommandName(tc.Kind), jobKey: job.key, leaseToken: job.leaseToken, err: cause,
			attempts: tc.Result.Attempts, unknown: tc.Result.Unknown, logged: true, possiblyApplied: true}
	}
	if !ackAllowed {
		// A handler command for this job was still in flight when the handler
		// returned; its outcome decides the job, so the worker sends nothing.
		cause := err
		if cause == nil {
			cause = errHandlerAcknowledged
		}
		return nil, &jobCommandError{command: "job command", jobKey: job.key, leaseToken: job.leaseToken, err: cause,
			logged: true, possiblyApplied: true, unknown: true}
	}
	return vars, err
}

// callHandler runs h, converting a panic into ErrHandlerPanic.
func (c *CamundaClient) callHandler(ctx context.Context, h JobHandler, job *Job) (vars map[string]any, err error) {
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		// Every attacker-influenceable field is quoted, not just the stack. The
		// logger writes field values verbatim and one record per line, so a
		// newline in a panic value — which may be job-variable content — would
		// otherwise let a handler forge log records. %q escapes newlines and
		// other control characters while keeping the detail readable.
		c.logger.Error("job handler panicked; failing the job unless it already sent a terminal command",
			"job", fmt.Sprintf("%q", job.Key()),
			"type", fmt.Sprintf("%q", job.Type()),
			"panic", fmt.Sprintf("%q", fmt.Sprintf("%v", r)),
			"stack", fmt.Sprintf("%q", debug.Stack()))
		// Discard anything the handler returned before panicking. A handler
		// that sent a terminal command for its job before panicking gets no
		// automatic failJob either: invokeHandler consults the ledger next.
		vars, err = nil, ErrHandlerPanic
	}()
	return h(ctx, job)
}

// errHandlerAcknowledged stands in for a nil handler error when the handler
// already sent a terminal command for its job.
var errHandlerAcknowledged = errors.New("camunda: the handler already sent a terminal command for this job")

func (w *JobWorker) handle(ctx context.Context, job *Job) {
	vars, err := w.client.invokeHandler(ctx, w.handler, job, w.jobCmd)

	// Acknowledge the job even while the worker is shutting down: a handler that
	// already did its work must not have its result dropped because Run's ctx was
	// canceled. Bound the ack with its own timeout.
	ackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandAckTimeout)
	defer cancel()

	w.client.restAck(ackCtx, job, vars, err, w.jobCmd)
}

// restAck completes, fails, or throws a BPMN error for a REST-activated job based
// on the handler outcome. It is used by the REST JobWorker and by the gRPC stream
// worker's REST sidecar poll (poll-activated jobs are acknowledged over REST).
//
// handlerErr is the handler's own error. An error from the job command itself
// (including its retries) is only logged: it never leads to failJob.
func (c *CamundaClient) restAck(ctx context.Context, job *Job, vars map[string]any, handlerErr error, jc JobCommandRetryConfig) {
	var result *JobResult
	if handlerErr == nil {
		result, handlerErr = completionResult(job, vars)
	}
	_ = c.restSettle(ctx, job, c.decideHandler(job, handlerErr), vars, result, jc, nil)
}

// logOwnJobCommandErr logs a handler error that came from the handler's own
// command on its job; no automatic acknowledgement follows it.
//
// A *ActivatedJob helper has already logged its aggregated outcome, so only a
// debug record follows; a command sent through any other call (for example
// the generated CompleteJob) is logged here, once, with its aggregated outcome.
func (c *CamundaClient) logOwnJobCommandErr(job *Job, jce *jobCommandError) {
	if jce.possiblyApplied && !jce.logged {
		// A synthesized unknown outcome no trace warning covers (for example
		// an untraced raw request error behind a truncated adapter walk):
		// warn once, and still send no automatic command.
		c.logJobCommandFailure(jce.command, job.key, jobCommandUnknown, jce.attempts, jce.err)
		return
	}
	if jce.possiblyApplied {
		c.logger.Debug("skipping the automatic job command: the handler already sent "+jce.command+" for this job",
			"job", job.key, "handlerError", jce.err)
		return
	}
	if jce.logged {
		c.logger.Debug(jce.command+" sent by the handler failed; not acknowledging the job again",
			"job", job.key, "error", jce.err)
		return
	}
	c.logJobCommandFailure(jce.command, job.key,
		aggregateOutcome(classifyRESTJobCommandErr(jce.err), jce.unknown), jce.attempts, jce.err)
}

// CompleteActivatedJob completes an activated job, sending its lease token when
// it has one, under the job-command retry rule (see the README, "Job commands").
// Use it instead of CompleteJob when you hold the *Job, so a leased job is not
// rejected for a missing token.
//
// To also send a job result or a business id, use CompleteActivatedJobWith.
func (c *CamundaClient) CompleteActivatedJob(ctx context.Context, job *Job, vars map[string]any) error {
	result, err := completionResult(job, vars)
	if err != nil {
		return err
	}
	return c.runActivatedJobCommand(ctx, "completeJob", job, func(ctx context.Context) error {
		return c.restCompleteJob(ctx, job, vars, result)
	})
}

// CompleteActivatedJobWith completes an activated job with every field of a
// JobCompletion (variables, job result and business id), sending its lease
// token when it has one, under the job-command retry rule. It replaces any
// result or business id a CompletionHandler attached to job.
func (c *CamundaClient) CompleteActivatedJobWith(ctx context.Context, job *Job, completion JobCompletion) error {
	// A per-call job built from the activation fields only: concurrent calls
	// on the same job must not race on (or mix) each other's result and
	// business id, and job.result/job.businessID are never read here (a
	// CompletionHandler adapter may be writing them). The copy shares the
	// job's ledger and lease token, so the terminal-command guard still holds.
	jc := Job{
		key:                job.key,
		jobType:            job.jobType,
		retries:            job.retries,
		processInstanceKey: job.processInstanceKey,
		elementID:          job.elementID,
		customHeaders:      job.customHeaders,
		variables:          job.variables,
		leaseToken:         job.leaseToken,
		deadline:           job.deadline,
		clock:              job.clock,
		ledger:             job.ledger,
		result:             completion.Result,
		businessID:         completion.BusinessID,
	}
	return c.CompleteActivatedJob(ctx, &jc, completion.Variables)
}

// jobCommandError marks an error returned by a *ActivatedJob method, so a
// worker whose handler returns it does not send a follow-up failJob/throwError
// for the same job (the command may already have landed). It unwraps to the
// underlying error, so errors.As(err, &*APIError) still works.
type jobCommandError struct {
	command string
	jobKey  string
	// activation and leaseToken identify the activation the command
	// targeted (its ledger and lease token), when known. An error is only
	// ever attributed to that activation, never to a later (or earlier)
	// activation of the same job key.
	activation *retry.CommandTrace
	leaseToken string
	err        error
	attempts   int
	unknown    bool
	// logged is set when the failure was already logged where it happened.
	logged bool
	// possiblyApplied is set when the handler's command may have been applied
	// (it succeeded, or its outcome is unknown).
	possiblyApplied bool
}

// sameActivation reports whether e may belong to job's activation: it does
// unless e records an activation identity (ledger or lease token) that differs
// from job's.
func (e *jobCommandError) sameActivation(job *Job) bool {
	if e.activation != nil && job.ledger != nil && e.activation != job.ledger {
		return false
	}
	if e.leaseToken != "" && job.leaseToken != "" && e.leaseToken != job.leaseToken {
		return false
	}
	return true
}

func (e *jobCommandError) Error() string { return e.err.Error() }
func (e *jobCommandError) Unwrap() error { return e.err }

// runActivatedJobCommand sends one job command for a *ActivatedJob helper under
// the job-command retry rule, logs a failure once with its aggregated outcome,
// and marks the returned error as the handler's own command error.
func (c *CamundaClient) runActivatedJobCommand(ctx context.Context, command string, job *Job,
	send func(context.Context) error) error {
	// A handler's helper commands follow its worker's resolved configuration;
	// outside a worker, the client's.
	jc, ok := ctx.Value(workerJobCommandRetryKey{}).(JobCommandRetryConfig)
	if !ok {
		jc = c.resolveJobCommandRetry(nil)
	}
	policy := c.jobCommandPolicy(job, jc)
	// Record the command in the job's own ledger whatever context the handler
	// passed (context.Background() included), so the worker can tell this
	// helper's attempt from an unrelated handler error.
	ledger := job.ledger
	if ledger != nil && retry.FromContext(ctx) != ledger {
		ctx = retry.WithCommandTrace(ctx, ledger)
	}
	ctx, recorded := retry.WithRecordProbe(ctx)
	err := send(retry.WithJobCommandPolicy(ctx, policy))
	if errors.Is(err, retry.ErrTerminalCommandRefused) {
		// Nothing was sent: an earlier terminal command for this activation
		// may already have landed. The refusal belongs to this job's
		// activation only (see activation in jobCommandError).
		c.logger.Debug(command+" not sent: a terminal command for this job was already sent", "job", job.key)
		return &jobCommandError{command: command, jobKey: job.key, activation: job.ledger,
			leaseToken: job.leaseToken, err: err, logged: true, possiblyApplied: true}
	}
	outcome := jobCommandFailed
	if err != nil {
		outcome = aggregateOutcome(classifyRESTJobCommandErr(err), policy.Result.Unknown)
	}
	if !recorded.Load() {
		// The transport chain did not record it (a client built with
		// WithHTTPClient bypasses the SDK chain): record the attempt here,
		// already logged, and log its failure below.
		ledger.RecordHelper(job.key, jobCommandSegment(command), *policy.Result,
			err != nil && outcome == jobCommandUnknown, err)
		if err != nil {
			c.logJobCommandFailure(command, job.key, outcome, policy.Result.Attempts, err)
		}
	} else if err != nil && retry.ClaimLog(ctx, job.key, err) {
		// Claim the log for this exact command before logging, so the worker
		// never logs the same outcome concurrently.
		c.logJobCommandFailure(command, job.key, outcome, policy.Result.Attempts, err)
	}
	if err == nil {
		return nil
	}
	return &jobCommandError{command: command, jobKey: job.key, activation: job.ledger,
		leaseToken: job.leaseToken, err: err,
		attempts: policy.Result.Attempts, unknown: policy.Result.Unknown, logged: true}
}

// jobCommandSegment is the inverse of jobCommandName.
func jobCommandSegment(command string) string {
	switch command {
	case "completeJob":
		return "completion"
	case "failJob":
		return "failure"
	case "throwError":
		return "error"
	}
	return command
}

// markTracedJobCommandErr marks a handler error as the handler's own command
// error when it is (or wraps) the error of a failed job command the handler sent
// for job, even through a call that does not mark its errors (the generated
// CompleteJob, FailJob, …). An unrelated error is left as is, so the worker
// still fails the job.
func (c *CamundaClient) markTracedJobCommandErr(err error, job *Job, trace *retry.CommandTrace) error {
	if err == nil {
		return nil
	}
	// A join (possibly wrapped) is never attributed as a whole: the URL
	// fallback would see every part's request, including a saved error of
	// another activation, before that part's own boundary is checked. Its
	// parts are attributed one by one below.
	marked := err
	if !isJoinedErr(err) {
		marked = c.markTracedJobCommandErrOne(err, job, trace)
	}
	if _, ok := ownJobCommandErr(marked, job); ok {
		return marked
	}
	// A joined error (errors.Join, or fmt.Errorf with several %w) can combine
	// an error that is not this activation's own (for example a refusal of a
	// command on an earlier activation) with the error of this activation's
	// own command. The checks above stop at the first error of each kind in
	// the tree, so the stale part could hide the current one: attribute each
	// part on its own. If any part is this activation's own command error,
	// the whole error is (its outcome may be unknown or applied), and the
	// worker sends no automatic failJob.
	// Only a chain of plain single Unwrap() error links is attributed as a
	// whole (above). Any other shape (Unwrap() []error, an As hook, a
	// back-edge or a declined target) is attributed part by part where it
	// can be, and otherwise counts as incomplete attribution: when it carries
	// anything a job command can fail with, the outcome is unknown and the
	// worker sends no automatic failJob.
	if plainTree(err) && !isJoinedErr(err) {
		return marked
	}
	budget := maxHookWalkNodes
	if jce, ok := c.ownJoinedPart(err, job, trace, &budget); ok {
		whole := *jce
		whole.err = err
		return &whole
	}
	if budget <= 0 || (!plainTree(err) && carriesCommandErr(err, trace.UnknownActivation(job.key, job.leaseToken))) {
		return ambiguousOwn(job)
	}
	return marked
}

// plainTree reports whether every branch of err's tree is a plain chain:
// joins (Unwrap() []error) are allowed, but only of parts that are
// themselves plain trees, so each part is attributed on its own. An As hook
// anywhere, a cycle or a tree past the node budget is not plain.
func plainTree(err error) bool {
	budget := maxHookWalkNodes
	var walk func(error) bool
	walk = func(e error) bool {
		for e != nil {
			if budget--; budget < 0 {
				return false
			}
			if _, ok := e.(interface{ As(any) bool }); ok {
				return false
			}
			switch u := e.(type) {
			case interface{ Unwrap() []error }:
				for _, p := range u.Unwrap() {
					if !walk(p) {
						return false
					}
				}
				return true
			case interface{ Unwrap() error }:
				e = u.Unwrap()
			default:
				return true
			}
		}
		return true
	}
	return walk(err)
}

// carriesCommandErr reports whether err's tree has (or may have, when the
// walk cannot finish, or an As hook may hide it) an error a job command can
// fail with: a *jobCommandError, an error the SDK attributed to its request,
// or an *APIError. An As hook counts as possibly hiding one only when
// hookMayHide: the activation's trace holds a command whose outcome is
// unknown. With no such command (none sent, or only ones that definitely did
// not apply) a business-outcome adapter (BpmnError, JobFailure) keeps its
// meaning.
func carriesCommandErr(err error, hookMayHide bool) bool {
	found := false
	complete := walkTree(err, func(e error) bool {
		switch e.(type) {
		case *jobCommandError, *APIError, interface{ SDKRequest() (string, string) }:
			found = true
		case interface{ As(any) bool }:
			found = hookMayHide // an As hook may hide this activation's unknown-outcome command
		}
		return !found
	})
	return found || !complete
}

// ownJoinedPart looks for a part of err's tree that, attributed on its own, is
// this activation's own job-command error. It does not descend into an error
// the trace attributes to another activation of the job: the children of such
// an error (for example the parts *ResponseBodyError unwraps to) no longer
// match the trace's stored error, and the URL fallback would reattribute them
// to this activation.
//
// budget is a node budget shared by every ownJoinedPart and
// ownAmbiguousAdapter call of one attribution, so a self-unwrapping or cyclic
// adapter cannot recurse without bound. Exhaustion is incomplete attribution:
// the caller fails closed when err carries a command error of this job.
func (c *CamundaClient) ownJoinedPart(err error, job *Job, trace *retry.CommandTrace, budget *int) (*jobCommandError, bool) {
	if *budget <= 0 {
		return nil, false
	}
	*budget--
	if _, ok := err.(interface{ SDKRequest() (string, string) }); ok {
		return nil, false // one request's error: attributed whole, never split
	}
	var parts []error
	switch u := err.(type) {
	case interface{ Unwrap() []error }:
		parts = u.Unwrap()
	case interface{ Unwrap() error }:
		parts = []error{u.Unwrap()}
	default:
		// An adapter that exposes the errors it wraps only through an
		// As(any) bool hook: traverse the subtree it wraps when the hook
		// yields it (keeping every sibling and activation boundary), else
		// attribute what the hook projects.
		cands, ambiguous, _ := asHookAnalysis(err)
		if ambiguous {
			// Disjoint or incompletely walked yields: attribute every
			// yield and projection on its own, so a stale command cannot
			// hide this activation's own outcome.
			if jce, ok := c.ownAmbiguousAdapter(err, cands, job, trace, budget); ok {
				return jce, true
			}
			return nil, false
		}
		if sub := asHookSubtree(err); sub != nil {
			parts = []error{sub}
		} else {
			parts = withoutNestedParts(asHookParts(err))
		}
		if len(parts) == 0 {
			return nil, false
		}
	}
	for _, part := range parts {
		if part == nil {
			continue
		}
		if !isJoinedErr(part) {
			if jce, ok := ownJobCommandErr(c.markTracedJobCommandErrOne(part, job, trace), job); ok {
				return jce, true
			}
		} else if jce, ok := ownJobCommandErr(part, job); ok {
			return jce, true
		}
		if c.foreignTracedErr(part, job, trace) || foreignJobCommandErr(part, job) {
			continue
		}
		if jce, ok := c.ownJoinedPart(part, job, trace, budget); ok {
			return jce, true
		}
	}
	return nil, false
}

// ownAmbiguousAdapter attributes each descendable hook yield and projection
// of an ambiguous As-only adapter on its own. When none is this activation's
// own but the adapter's tree was not fully walked (a yield exceeded the node
// budget) and it carries a command error of this job, attribution is
// incomplete: fail closed to an unknown outcome of this activation, so the
// worker sends no automatic terminal command it cannot justify.
func (c *CamundaClient) ownAmbiguousAdapter(err error, cands []error, job *Job, trace *retry.CommandTrace, budget *int) (*jobCommandError, bool) {
	parts := withoutNestedParts(append(append([]error(nil), cands...), asHookParts(err)...))
	for _, part := range parts {
		if part == nil || sameError(part, err) {
			continue
		}
		if !isJoinedErr(part) {
			if jce, ok := ownJobCommandErr(c.markTracedJobCommandErrOne(part, job, trace), job); ok {
				return jce, true
			}
		} else if jce, ok := ownJobCommandErr(part, job); ok {
			return jce, true
		}
		if c.foreignTracedErr(part, job, trace) || foreignJobCommandErr(part, job) {
			continue
		}
		if jce, ok := c.ownJoinedPart(part, job, trace, budget); ok {
			return jce, true
		}
	}
	if !asHookIncomplete(err) {
		return nil, false
	}
	return c.incompleteOwn(err, job, trace)
}

// incompleteOwn handles a walk that could not finish (budget exhausted or a
// truncated As-only adapter yield): ownership is ambiguous, so it reports an
// unknown, possibly applied outcome; the worker warns and sends no failJob.
func (c *CamundaClient) incompleteOwn(err error, job *Job, trace *retry.CommandTrace) (*jobCommandError, bool) {
	return ambiguousOwn(job), true
}

// ambiguousOwn is the unknown, possibly applied outcome reported for job when
// attribution could not finish. It is not logged, so the worker warns.
func ambiguousOwn(job *Job) *jobCommandError {
	return &jobCommandError{command: "job command", jobKey: job.key, leaseToken: job.leaseToken,
		unknown: true, possiblyApplied: true}
}

// withoutNestedParts drops every hook yield or projection that lies inside
// another one's subtree: a projection nested in a saved foreign error (for
// example the *APIError inside another activation's *jobCommandError) is
// attributed with its enclosing error, never detached from that boundary and
// reattributed to the current activation. Independent parts are kept; of two
// parts that contain each other (a cycle) both are kept.
func withoutNestedParts(parts []error) []error {
	out := make([]error, 0, len(parts))
	for i, p := range parts {
		if p == nil {
			continue
		}
		nested := false
		for j, q := range parts {
			if i == j || q == nil || sameError(p, q) {
				continue
			}
			if treeContains(q, p) && !treeContains(p, q) {
				nested = true
				break
			}
		}
		if !nested {
			out = append(out, p)
		}
	}
	return out
}

// asHookIncomplete reports whether a yield of err's hook has a tree wider
// than the node budget. Any such yield, including a repeated or same-type
// yield whose walk does not finish, makes the outcome unknown.
func asHookIncomplete(err error) bool {
	a, ok := err.(interface{ As(any) bool })
	if !ok {
		return false
	}
	for _, e := range hookYields(a) {
		if _, exhausted := descendableBudget(e, err); exhausted {
			return true
		}
	}
	return false
}

// isJoinedErr reports whether err is, or wraps through single-error wrappers,
// an error with several parts (errors.Join, fmt.Errorf with several %w).
// It stops at an error the SDK attributed to its own request (SDKRequest): that
// error is one request's failure, whatever its cause looks like (a transport
// cause may itself be a join), and is attributed as a whole so its request URL
// is not lost.
func isJoinedErr(err error) bool {
	for e, steps := err, 0; e != nil; steps++ {
		if steps >= maxHookWalkNodes {
			return true // a cycle (e.g. a self-unwrapping wrapper): attribute part by part, where walks are bounded
		}
		if _, ok := e.(interface{ SDKRequest() (string, string) }); ok {
			return false
		}
		switch u := e.(type) {
		case interface{ Unwrap() []error }:
			return true
		case interface{ Unwrap() error }:
			e = u.Unwrap()
		default:
			if asHookAmbiguous(e) {
				return true // its yields are attributed one by one
			}
			if sub := asHookSubtree(e); sub != nil {
				e = sub
				continue
			}
			return false
		}
	}
	return false
}

// foreignTracedErr reports whether the trace attributes err to a command of
// another activation of job.
func (c *CamundaClient) foreignTracedErr(err error, job *Job, trace *retry.CommandTrace) bool {
	if _, own := trace.FailedWithActivation(job.key, job.leaseToken, err); own {
		return false
	}
	if _, other := trace.FailedWith(job.key, err); !other {
		return false
	}
	// FailedWith matches through a (bounded) errors.Is walk, so it also matches a join that
	// merely contains the foreign command's error. Only the foreign error's
	// own subtree is foreign: a join (possibly wrapped) whose match comes from
	// one of its parts is not, so its independent siblings are still
	// inspected.
	for e, steps := err, 0; e != nil; steps++ {
		if steps >= maxHookWalkNodes {
			return false // a cycle: not provably wholly foreign
		}
		switch u := e.(type) {
		case interface{ Unwrap() []error }:
			for _, part := range u.Unwrap() {
				if part == nil {
					continue
				}
				if _, other := trace.FailedWith(job.key, part); other {
					return false
				}
			}
			return true
		case interface{ Unwrap() error }:
			e = u.Unwrap()
		default:
			if asHookAmbiguous(e) {
				return false // not wholly foreign: yields attributed one by one
			}
			if sub := asHookSubtree(e); sub != nil {
				e = sub
				continue
			}
			return true
		}
	}
	return true
}

// foreignJobCommandErr reports whether err is (or wraps, through single-error
// wrappers only) a *jobCommandError that records another activation of job.
// A join is not foreign as a whole: its parts are attributed independently.
func foreignJobCommandErr(err error, job *Job) bool {
	for e, steps := err, 0; e != nil; steps++ {
		if steps >= maxHookWalkNodes {
			return false // a cycle: not provably foreign
		}
		if jce, ok := e.(*jobCommandError); ok {
			return jce.jobKey == job.key && !jce.sameActivation(job)
		}
		u, ok := e.(interface{ Unwrap() error })
		if !ok {
			// An As-only adapter around a single chain (not a join).
			if sub := asHookSubtree(e); sub != nil && !isJoinedErr(sub) {
				e = sub
				continue
			}
			return false
		}
		e = u.Unwrap()
	}
	return false
}

// markTracedJobCommandErrOne is markTracedJobCommandErr for err as a whole,
// without looking into the parts of a joined error.
func (c *CamundaClient) markTracedJobCommandErrOne(err error, job *Job, trace *retry.CommandTrace) error {
	if _, ok := ownJobCommandErr(err, job); ok {
		return err
	}
	if foreignJobCommandErr(err, job) {
		// An error a *ActivatedJob method returned for another activation
		// of the job (e.g. saved from an earlier one): its recorded identity
		// wins, so the URL fallback must not reattribute it.
		return err
	}
	tc, ok := trace.FailedWithActivation(job.key, job.leaseToken, err)
	if !ok {
		if _, other := trace.FailedWith(job.key, err); other {
			// A command the trace recorded for another activation of the
			// job: an ordinary handler error for this one. The URL fallback
			// must not reattribute it.
			return err
		}
		marked := c.markUntracedJobCommandErr(err, job)
		// An error the trace could not attribute exactly (a raw
		// generated-client error carries no response to attach) still belongs
		// to the traced command of its kind: share that command's log claim
		// and aggregated outcome, so it is warned about exactly once.
		if jce, own := ownJobCommandErr(marked, job); own && !jce.logged {
			// Only an unclaimed traced command can be this error's own: one
			// already logged belongs to an earlier invocation (e.g. a helper
			// completion that failed with 400 before a raw retry with
			// context.Background()), so adopting its claim would silence this
			// new outcome. Fail loud: keep this error's own claim then.
			// A command already warned about when its outcome became unknown
			// (OnUnknown) is this error's own too: its warning was the log.
			// That holds only for an error from a request this trace recorded:
			// a command sent without the trace (e.g. with context.Background())
			// is never the warned command, so it keeps its own warning. Nor is
			// an error with a definite outcome (e.g. a 400): only an
			// unknown-outcome error can be the command that was warned about.
			if requestOutsideTrace(err, trace) {
				return marked
			}
			// The error's own traced invocation, when the error names the
			// call it came from, is matched exactly: its aggregated outcome
			// (e.g. 504 then 400) is the one OnUnknown warned about.
			if tc, found, claimed := trace.ClaimFailedOrigin(job.key, jobCommandSegment(jce.command), requestSentWith(err)); found {
				jce.attempts = tc.Result.Attempts
				jce.unknown = jce.unknown || tc.Result.Unknown
				jce.logged = jce.logged || !claimed
				return marked
			}
			if tc, found, claimed := trace.ClaimFailedKind(job.key, jobCommandSegment(jce.command)); found && (claimed || (tc.UnknownWarned && jce.unknown)) {
				jce.attempts = tc.Result.Attempts
				jce.unknown = jce.unknown || tc.Result.Unknown
				jce.logged = jce.logged || !claimed
			}
		}
		return marked
	}
	// The worker logs this error itself (logOwnJobCommandErr); claim it so no
	// other path logs the same command's outcome again.
	return &jobCommandError{command: jobCommandName(tc.Kind), jobKey: job.key, leaseToken: job.leaseToken, err: err,
		attempts: tc.Result.Attempts, unknown: tc.Result.Unknown, logged: !trace.ClaimLog(job.key, err)}
}

// markUntracedJobCommandErr recognises a transport error from a terminal
// command (or an HTTP error response to one) the handler sent for its own job
// outside the handler's context (for example with context.Background()), so no
// trace recorded it. The request the generated client attributed the error to
// (see markUnsent), or the one recorded on the *APIError, identifies the command. Such an error is the handler's own
// command failing, not a handler failure: when its outcome is unknown the
// command may have been applied, so the worker must not send failJob after it.
// It is marked as an own job-command error (logged once, with a warning for an
// unknown outcome) and the worker sends nothing.
func (c *CamundaClient) markUntracedJobCommandErr(err error, job *Job) error {
	// Only a POST can be a terminal job command; a failed GET (or other
	// method) to a matching URL is an ordinary handler failure.
	// Only an error attributed to a request this SDK sent counts: the
	// generated client's single choke point (markUnsent) attributes every
	// post-send error to its request, and an *APIError records the request it
	// answered. A transport error from any other HTTP call the handler made is
	// an ordinary handler failure, whatever its URL.
	var rawURL, method, token string
	var tokenKnown bool
	var sdkReq interface{ SDKRequest() (string, string) }
	var apiErr *APIError
	switch {
	case errors.As(err, &sdkReq):
		method, rawURL = sdkReq.SDKRequest()
		// The identity of the request this error belongs to: look only
		// inside the attributed error, not at a sibling in a join.
		token, tokenKnown = requestTokenOf(sdkReq.(error))
	case errors.As(err, &apiErr) && apiErr.requestURL != "":
		rawURL, method = apiErr.requestURL, apiErr.requestMethod
		token, tokenKnown = apiErr.requestLeaseToken, apiErr.requestTokenKnown
	default:
		return err
	}
	// The URL names only the job key; a saved error from another activation
	// of the job (another lease token) has the same URL. Attribute by
	// identity: a request whose lease token is known and differs from this
	// activation's is another activation's command, an ordinary handler
	// error here. An empty token on either side is a wildcard (an unfenced
	// command may still have applied to this activation), as in the ledger.
	if tokenKnown && token != "" && job.leaseToken != "" && token != job.leaseToken {
		return err
	}
	if !strings.EqualFold(method, http.MethodPost) {
		return err
	}
	u, perr := url.Parse(rawURL)
	if perr != nil {
		return err
	}
	// A matching path is not enough: only a request to this client's own
	// cluster REST API is the handler's job command. A call to any other
	// service with a similar path is an ordinary handler failure.
	kind, ok := c.clusterJobCommandKind(u, job.key)
	if !ok {
		return err
	}
	switch kind {
	case "completion", "failure", "error":
	default:
		return err
	}
	if retry.RefusedAfterUnknown(err) {
		// A refused redirect hop of this command after an earlier hop's
		// unknown outcome: the command may have been applied, so the worker
		// must not send failJob after it.
		return &jobCommandError{command: jobCommandName(kind), jobKey: job.key, leaseToken: job.leaseToken, err: err,
			attempts: 1, unknown: true}
	}
	if errors.Is(err, retry.ErrTerminalCommandRefused) {
		// A refusal is keyed by activation: only one this job's own ledger
		// issued means a terminal command for this activation may have
		// landed. A refusal from another activation of the same job key (a
		// stale context or *Job from an earlier activation) never suppresses
		// this activation's acknowledgement; it is an ordinary handler error.
		if !retry.RefusedByActivation(err, job.ledger, job.key, job.leaseToken) {
			return err
		}
		// Nothing was sent: an earlier terminal command for this activation
		// may already have landed, so there is no outcome to warn about.
		return &jobCommandError{command: jobCommandName(kind), jobKey: job.key, activation: job.ledger,
			leaseToken: job.leaseToken, err: err, logged: true, possiblyApplied: true}
	}
	return &jobCommandError{command: jobCommandName(kind), jobKey: job.key, leaseToken: job.leaseToken, err: err,
		attempts: 1, unknown: classifyRESTJobCommandErr(err) == jobCommandUnknown}
}

// requestSentWith returns a predicate reporting whether a transport-side
// request context belongs to the generated-client call err came from, or nil
// when err does not name one.
func requestSentWith(err error) func(context.Context) bool {
	var sdk interface {
		SDKRequestSentWith(context.Context) bool
	}
	if errors.As(err, &sdk) {
		return sdk.SDKRequestSentWith
	}
	return nil
}

// requestOutsideTrace reports whether err is known to come from a request
// that was not sent with trace (so trace cannot have recorded it).
func requestOutsideTrace(err error, trace *retry.CommandTrace) bool {
	var sdk interface{ SDKRequestContext() context.Context }
	if errors.As(err, &sdk) {
		if ctx := sdk.SDKRequestContext(); ctx != nil {
			return retry.FromContext(ctx) != trace
		}
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.requestTraceKnown {
		return apiErr.requestTrace != trace
	}
	return false
}

// requestTokenOf returns the lease token recorded for the request err came
// from (by the SDK transport chain or on its *APIError), and whether one was.
func requestTokenOf(err error) (string, bool) {
	// The generated client records the identity of the request it sent in
	// the request context (its send probe), on every client path: the SDK
	// chain, a custom WithHTTPClient client, and a raw Execute() call.
	var sdk interface{ SDKRequestLeaseToken() (string, bool) }
	if errors.As(err, &sdk) {
		if token, known := sdk.SDKRequestLeaseToken(); known {
			return token, true
		}
	}
	var ide *retry.RequestIdentityError
	if errors.As(err, &ide) {
		return ide.LeaseToken, true
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.requestTokenKnown {
		return apiErr.requestLeaseToken, true
	}
	return "", false
}

// clusterJobCommandKind returns the command segment of u when u is
// <cluster base URL>/jobs/<jobKey>/<kind>, where the cluster base URL is this
// client's configured REST base (scheme, host, port and base path).
func (c *CamundaClient) clusterJobCommandKind(u *url.URL, jobKey string) (string, bool) {
	if c == nil || c.cfg == nil {
		return "", false
	}
	base, err := url.Parse(v2BaseURL(c.cfg.RestAddress, c.cfg.ExactRestAddress))
	if err != nil || !strings.EqualFold(u.Scheme, base.Scheme) ||
		!strings.EqualFold(hostPort(u), hostPort(base)) {
		return "", false
	}
	prefix := strings.TrimSuffix(base.Path, "/") + "/jobs/" + jobKey + "/"
	rest, ok := strings.CutPrefix(strings.TrimSuffix(u.Path, "/"), prefix)
	if !ok || rest == "" || strings.Contains(rest, "/") {
		return "", false
	}
	return rest, true
}

// hostPort returns u's host with its scheme's default port made explicit, so
// http://h and http://h:80 compare equal.
func hostPort(u *url.URL) string {
	port := u.Port()
	if port == "" {
		switch strings.ToLower(u.Scheme) {
		case "http":
			port = "80"
		case "https":
			port = "443"
		}
	}
	return net.JoinHostPort(u.Hostname(), port)
}

// ownJobCommandErr reports whether err came from a job command the handler sent
// for job itself; such an error must not trigger another command on that job.
func ownJobCommandErr(err error, job *Job) (*jobCommandError, bool) {
	budget := maxHookWalkNodes
	return ownJobCommandErrBudget(err, job, &budget)
}

// ownJobCommandErrBudget is ownJobCommandErr with a node budget shared
// across Unwrap and As-hook edges, so a self-yielding or cyclic adapter
// cannot recurse without bound. Exhaustion reports no ownership.
func ownJobCommandErrBudget(err error, job *Job, budget *int) (*jobCommandError, bool) {
	// Walk the whole error tree, not just the first *jobCommandError
	// errors.As would find: a joined error can carry another activation's
	// command error (a stale refusal) before this activation's own.
	if err == nil || *budget <= 0 {
		return nil, false
	}
	*budget--
	if jce, ok := err.(*jobCommandError); ok && jce.jobKey == job.key && jce.sameActivation(job) {
		return jce, true
	}
	switch u := err.(type) {
	case interface{ Unwrap() []error }:
		for _, part := range u.Unwrap() {
			if jce, ok := ownJobCommandErrBudget(part, job, budget); ok {
				return jce, true
			}
		}
	case interface{ Unwrap() error }:
		return ownJobCommandErrBudget(u.Unwrap(), job, budget)
	default:
		// An As-only adapter (no Unwrap): walk the subtree its hook yields,
		// else honor its hook, as errors.As would.
		if sub := asHookSubtree(err); sub != nil {
			return ownJobCommandErrBudget(sub, job, budget)
		}
		var jce *jobCommandError
		if a, ok := err.(interface{ As(any) bool }); ok && a.As(&jce) && jce != nil &&
			jce.jobKey == job.key && jce.sameActivation(job) {
			return jce, true
		}
	}
	return nil, false
}

// asHookSubtree recovers the wrapped error tree an adapter without Unwrap
// exposes through its As(any) bool hook: the root it adapts, else the first
// joined error, else the first single-wrapping error, in what it wraps. Walking that tree keeps every
// sibling request and each *jobCommandError's activation boundary, which
// projecting single types through the hook would lose. Nil when the hook
// yields none (or yields the adapter itself).
func asHookSubtree(err error) error {
	_, ambiguous, sub := asHookAnalysis(err)
	if ambiguous {
		return nil
	}
	return sub
}

// asHookAmbiguous reports whether the adapter's hook yields cannot be reduced
// to one enclosing subtree: a yield's tree exceeds the node budget (so it is
// not known what it holds), or the yields are disjoint (none encloses the
// others). Such an adapter is never attributed as a whole: it is not foreign
// and not a single chain, so each yield is attributed on its own.
func asHookAmbiguous(err error) bool {
	_, ambiguous, _ := asHookAnalysis(err)
	return ambiguous
}

// asHookAnalysis returns asHookSubtree's selection, every walkable yield,
// and whether the selection is ambiguous (see asHookAmbiguous).
func asHookAnalysis(err error) (cands []error, ambiguous bool, best error) {
	a, ok := err.(interface{ As(any) bool })
	if !ok {
		return nil, false, nil
	}
	for _, e := range hookYields(a) {
		ok, exhausted := descendableBudget(e, err)
		// An opaque adapter is attributed only when every walk finishes
		// within the budget: any exhausted yield (a self-copy cycle, a
		// nested adapter of the same type, or a merely wide tree) makes
		// the outcome unknown.
		if exhausted {
			ambiguous = true
		}
		if ok {
			dup := false
			for _, c := range cands {
				if sameError(c, e) {
					dup = true
					break
				}
			}
			if !dup {
				cands = append(cands, e)
			}
		}
	}
	bestN := -1
	for _, c := range cands {
		n := 0
		for _, o := range cands {
			if !sameError(o, c) && treeContains(c, o) {
				n++
			}
		}
		if n > bestN {
			best, bestN = c, n
		}
	}
	// Disjoint yields (a selective hook that forwards a stale command and
	// the current request, but no enclosing join): no single subtree holds
	// them all, so choosing one would drop the other's attribution.
	if len(cands) > 1 && bestN < len(cands)-1 {
		ambiguous = true
	}
	return cands, ambiguous, best
}

// walkTree visits every distinct node of root's tree (Unwrap, Unwrap []error
// and As hook yields) once, stopping when visit returns false. It reports
// false when the tree has more than maxHookWalkNodes distinct nodes. Nodes are
// deduplicated, so an acyclic tree reached through repeated projections (an
// adapter's hook yields the same subtree for several targets) is not counted
// more than once per node.
func walkTree(root error, visit func(error) bool) bool {
	return walkTreeN(root, maxHookWalkNodes, visit)
}

// walkTreeN is walkTree with a caller-chosen distinct-node cap.
func walkTreeN(root error, limit int, visit func(error) bool) bool {
	var seen []error
	stack := []error{root}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == nil {
			continue
		}
		dup := false
		for _, v := range seen {
			if sameError(v, cur) {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		if len(seen) >= limit {
			return false
		}
		seen = append(seen, cur)
		if !visit(cur) {
			return true
		}
		switch u := cur.(type) {
		case interface{ Unwrap() []error }:
			stack = append(stack, u.Unwrap()...)
		case interface{ Unwrap() error }:
			stack = append(stack, u.Unwrap())
		default:
			if a, ok := cur.(interface{ As(any) bool }); ok {
				stack = append(stack, hookYields(a)...)
			}
		}
	}
	return true
}

// treeContains reports whether x is a node of root's tree other than root.
func treeContains(root, x error) bool {
	found := false
	walkTree(root, func(e error) bool {
		if !sameError(e, root) && sameError(e, x) {
			found = true
			return false
		}
		return true
	})
	return found
}

// hookYields returns what the hook yields for an *error target, then for the
// targets that carry attribution boundaries (a *jobCommandError, an error the
// SDK attributed to its request, an *APIError carrying its request), then for an Unwrap() []error and an
// Unwrap() error target, in that order. A hook that declines *error but
// delegates other targets to errors.As on what it wraps must not expose a
// nested join before the request or activation wrapper enclosing it.
func hookYields(a interface{ As(any) bool }) []error {
	var out []error
	var root error
	if a.As(&root) && root != nil {
		out = append(out, root)
	}
	var jce *jobCommandError
	if a.As(&jce) && jce != nil {
		out = append(out, jce)
	}
	var sdkReq interface{ SDKRequest() (string, string) }
	if a.As(&sdkReq) && sdkReq != nil {
		if e, ok := sdkReq.(error); ok {
			out = append(out, e)
		}
	}
	var apiErr *APIError
	if a.As(&apiErr) && apiErr != nil {
		out = append(out, apiErr)
	}
	var multi interface{ Unwrap() []error }
	if a.As(&multi) && multi != nil {
		if e, ok := multi.(error); ok {
			out = append(out, e)
		}
	}
	var single interface{ Unwrap() error }
	if a.As(&single) && single != nil {
		if e, ok := single.(error); ok {
			out = append(out, e)
		}
	}
	return out
}

// maxHookWalkNodes bounds the distinct nodes walkTree visits in a hook
// yield's tree; a tree with more is treated as a cycle (copies that equality
// cannot identify, e.g. a non-nil func field defeats reflect.DeepEqual).
const maxHookWalkNodes = 256

// descendableBudget reports whether hook yield e of adapter err can be
// walked without looping (its tree ends within maxHookWalkNodes nodes and
// never leads back to err), and whether e's tree exhausted the node budget
// before its walk completed.
func descendableBudget(e, err error) (ok, exhausted bool) {
	back := false
	complete := walkTree(e, func(cur error) bool {
		if sameError(cur, err) {
			back = true
			return false
		}
		return true
	})
	return complete && !back, !complete
}

// sameError reports whether a and b are the same error value without
// panicking: comparing two error interfaces with == panics when their dynamic
// type is not comparable (a struct holding a slice or map). Such values are
// compared structurally, so a hook that yields a copy of its adapter still
// counts as yielding the adapter itself.
func sameError(a, b error) bool {
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb {
		return false
	}
	if ta == nil {
		return true
	}
	if ta.Comparable() {
		// A comparable struct can still hold a non-comparable dynamic value
		// in an interface field, which panics on ==.
		if eq, ok := comparableEqual(a, b); ok {
			return eq
		}
	}
	return reflect.DeepEqual(a, b)
}

func comparableEqual(a, b error) (eq, ok bool) {
	defer func() {
		if recover() != nil {
			eq, ok = false, false
		}
	}()
	return a == b, true
}

// asHookParts returns the errors an adapter without Unwrap exposes through its
// As(any) bool hook that matter for job-command attribution: a
// *jobCommandError, an error the generated client attributed to its request,
// and an *APIError. Each is attributed on its own, so an adapter around a
// joined error (whose Is hook may match a sibling, such as a stale refusal)
// does not hide this activation's own command error. Nil for any other error.
func asHookParts(err error) []error {
	a, ok := err.(interface{ As(any) bool })
	if !ok {
		return nil
	}
	var parts []error
	var jce *jobCommandError
	if a.As(&jce) && jce != nil {
		// The command error carries its own request error and APIError;
		// projecting them detached would drop its activation boundary.
		return []error{jce}
	}
	var sdkReq interface{ SDKRequest() (string, string) }
	if a.As(&sdkReq) && sdkReq != nil {
		if e, ok := sdkReq.(error); ok {
			parts = append(parts, e)
		}
	}
	var apiErr *APIError
	if a.As(&apiErr) && apiErr != nil {
		parts = append(parts, apiErr)
	}
	return parts
}

// FailActivatedJob fails an activated job with cause, decrementing its retries
// and sending its lease token when it has one, under the job-command retry rule.
// A *JobFailure cause (anywhere in its chain) sets the retries, retry back-off
// and variables of the failure instead.
func (c *CamundaClient) FailActivatedJob(ctx context.Context, job *Job, cause error) error {
	return c.runActivatedJobCommand(ctx, "failJob", job, func(ctx context.Context) error {
		return c.restFailJob(ctx, job, cause)
	})
}

// ThrowActivatedJobError throws a BPMN error for an activated job, sending its
// lease token when it has one, under the job-command retry rule.
func (c *CamundaClient) ThrowActivatedJobError(ctx context.Context, job *Job, bpmn *BpmnError) error {
	if bpmn == nil {
		return errors.New("camunda: ThrowActivatedJobError: nil BpmnError")
	}
	return c.runActivatedJobCommand(ctx, "throwError", job, func(ctx context.Context) error {
		return c.restThrowError(ctx, job, bpmn)
	})
}

// restCompleteJob completes a job over REST. result must already have been passed
// through completionResult, or be nil.
func (c *CamundaClient) restCompleteJob(ctx context.Context, job *Job, vars map[string]any, result *JobResult) error {
	var err error
	if c.useGeneratedAck() {
		req := camundaapi.NewJobCompletionRequest()
		if len(vars) > 0 {
			req.SetVariables(vars)
		}
		if result != nil {
			req.SetResult(*result)
		}
		if job.businessID != nil {
			req.SetBusinessId(*job.businessID)
		}
		if job.leaseToken != "" {
			req.SetJobLeaseToken(camundaapi.JobLeaseToken(job.leaseToken))
		}
		var resp *http.Response
		resp, err = c.raw.JobAPI.CompleteJob(ctx, camundaapi.JobKey(job.key)).
			JobCompletionRequest(*req).Execute()
		err = c.wrapError(resp, err)
	} else {
		body := emptyObject
		if len(vars) > 0 || result != nil || job.businessID != nil || job.leaseToken != "" {
			if len(vars) == 0 {
				vars = nil
			}
			body, err = json.Marshal(jobCompletionBody{Variables: vars, Result: result,
				BusinessID: job.businessID, JobLeaseToken: job.leaseToken})
		}
		if err == nil {
			err = c.postJobAck(ctx, "JobAPIService.CompleteJob", job.key, "completion", body)
		}
	}
	return err
}

func (c *CamundaClient) restFailJob(ctx context.Context, job *Job, cause error) error {
	f := asJobFailure(cause)
	retries := f.failRetries(job)
	backOff := f.retryBackOffMillis()
	var msg *string
	if cause != nil {
		m := f.errorMessage()
		msg = &m
	}
	var err error
	if c.useGeneratedAck() {
		req := camundaapi.NewJobFailRequest()
		req.SetRetries(retries)
		req.SetRetryBackOff(backOff)
		if msg != nil {
			req.SetErrorMessage(*msg)
		}
		if len(f.Variables) > 0 {
			req.SetVariables(f.Variables)
		}
		if job.leaseToken != "" {
			req.SetJobLeaseToken(camundaapi.JobLeaseToken(job.leaseToken))
		}
		var resp *http.Response
		resp, err = c.raw.JobAPI.FailJob(ctx, camundaapi.JobKey(job.key)).
			JobFailRequest(*req).Execute()
		err = c.wrapError(resp, err)
	} else {
		b := jobFailBody{Retries: retries, ErrorMessage: msg, RetryBackOff: backOff, JobLeaseToken: job.leaseToken}
		if len(f.Variables) > 0 {
			b.Variables = f.Variables
		}
		var body []byte
		body, err = json.Marshal(b)
		if err == nil {
			err = c.postJobAck(ctx, "JobAPIService.FailJob", job.key, "failure", body)
		}
	}
	return err
}

func (c *CamundaClient) restThrowError(ctx context.Context, job *Job, bpmn *BpmnError) error {
	var err error
	if c.useGeneratedAck() {
		req := camundaapi.NewJobErrorRequest(bpmn.Code)
		if bpmn.Message != "" {
			req.SetErrorMessage(bpmn.Message)
		}
		if len(bpmn.Variables) > 0 {
			req.SetVariables(bpmn.Variables)
		}
		if job.leaseToken != "" {
			req.SetJobLeaseToken(camundaapi.JobLeaseToken(job.leaseToken))
		}
		var resp *http.Response
		resp, err = c.raw.JobAPI.ThrowJobError(ctx, camundaapi.JobKey(job.key)).
			JobErrorRequest(*req).Execute()
		err = c.wrapError(resp, err)
	} else {
		b := jobErrorBody{ErrorCode: bpmn.Code, JobLeaseToken: job.leaseToken}
		if bpmn.Message != "" {
			b.ErrorMessage = &bpmn.Message
		}
		if len(bpmn.Variables) > 0 {
			b.Variables = bpmn.Variables
		}
		var body []byte
		body, err = json.Marshal(b)
		if err == nil {
			err = c.postJobAck(ctx, "JobAPIService.ThrowJobError", job.key, "error", body)
		}
	}
	return err
}

// pollIntervalMs converts a poll interval to kernel milliseconds. A
// non-positive interval becomes one second and a positive one rounds up, so an
// empty poll is always paced and never turns into a tight activation loop.
func pollIntervalMs(d time.Duration) int {
	if d <= 0 {
		return int(time.Second / time.Millisecond)
	}
	return int((d + time.Millisecond - 1) / time.Millisecond)
}

// sleepCtx waits for d on clock, or until ctx is canceled.
//
// A non-positive d becomes one second. Clock.Sleep returns immediately in that case,
// so without this an unset poll interval would spin the poll loop rather than pace it.
func sleepCtx(ctx context.Context, clock Clock, d time.Duration) error {
	if d <= 0 {
		d = time.Second
	}
	return clock.Sleep(ctx, d)
}

// workerJobCommandRetryKey carries a worker's job-command retry override into
// its handler's context, so *ActivatedJob helpers use the worker's policy.
type workerJobCommandRetryKey struct{}

// errUnknownJobCommandOutcome is the cause logged for a job command sent
// outside an activated-job helper when its outcome becomes unknown.
var errUnknownJobCommandOutcome = errors.New("the command's outcome is unknown; it may have been applied")

// warnUnloggedUnknown emits the aggregated unknown-outcome warning for a
// failed handler command that nobody has logged yet, one per such command. The claim is atomic, so a
// helper logging the same command concurrently never duplicates it.
func (c *CamundaClient) warnUnloggedUnknown(trace *retry.CommandTrace, job *Job) {
	// Drain every claim: independent commands (e.g. one per lease token) each
	// get their own warning, once.
	for {
		// Every command in the handler's trace, whichever client sent it:
		// a command another SDK client sent with the handler's context is
		// reported here, once, instead of never.
		tc, ok := trace.ClaimAnyUnloggedUnknown()
		if !ok {
			return
		}
		c.logJobCommandFailure(jobCommandName(tc.Kind), tc.JobKey, jobCommandUnknown, tc.Result.Attempts,
			errors.New("the handler discarded the command error"))
	}
}

// commandAckTimeout bounds the worker's acknowledgement of one job.
var commandAckTimeout = contractDefaultMs("worker.commandAckTimeoutMs")

// Activation-error backoff bounds (poll contract activate.error-backoff):
// base 2s, cap 60s, equal jitter.
var (
	activationRetryBase = contractDefaultMs("worker.pollErrorBaseMs")
	activationRetryMax  = contractDefaultMs("worker.pollErrorCapMs")
)

// transientActivationError reports whether a failed activation is transient
// for the error backoff: no HTTP status (transport failure), 5xx or 429.
func transientActivationError(err error) bool {
	return classifyActivationError(err) == contract.ErrTransient
}

// classifyActivationError maps an activation error to the kernel class
// (contract.ClassifyActivateError): 401/403 auth, everything else (no status,
// 429, any 5xx including a RESOURCE_EXHAUSTED 503, other statuses) transient,
// so backpressure advances the error backoff like any other transient error.
func classifyActivationError(err error) contract.ActivateErrorClass {
	status, ok := StatusCode(err)
	if !ok {
		return contract.ErrTransient
	}
	return contract.ClassifyActivateError(status, false)
}

// pollWait draws the next activation wait uniformly from the kernel poll
// machine's [MinMs, MaxMs].
func pollWait(r Random, out contract.PollOutput) time.Duration {
	lo := time.Duration(out.MinMs) * time.Millisecond
	hi := time.Duration(out.MaxMs) * time.Millisecond
	if hi <= lo {
		return lo
	}
	return lo + time.Duration(float64(hi-lo)*r.Float64())
}

// Stream-worker sidecar poll error backoff bounds (the kernel retry delay,
// Ada: Retry_Delay_Ms(attempt, 100, 2000)). The sidecar is a safety net, not
// the poll loop the activate.error-backoff contract governs.
const (
	sidecarRetryBase = 100 * time.Millisecond
	sidecarRetryMax  = 2 * time.Second
)

// sidecarErrorDelay is the stream-worker sidecar's wait after its attempt-th
// consecutive failed poll, floored at floor.
func sidecarErrorDelay(r Random, attempt int, floor time.Duration) time.Duration {
	return jitteredRetryDelay(r, attempt, floor, sidecarRetryBase, sidecarRetryMax)
}

// jitteredRetryDelay draws an equal-jitter delay from [D-D/2, D] with
// D = min(maxDelay, base*2^(attempt-1)), floored at floor.
func jitteredRetryDelay(r Random, attempt int, floor, base, maxDelay time.Duration) time.Duration {
	ceiling := time.Duration(contract.RetryDelay(max(attempt, 1), int64(base), int64(maxDelay)))
	half := ceiling / 2
	d := (ceiling - half) + time.Duration(float64(half)*r.Float64())
	return max(d, floor)
}
