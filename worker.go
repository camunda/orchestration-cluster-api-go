package camunda

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"path"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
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
	withLease      bool
	// jobCommandRetry overrides the client's job-command retry configuration.
	jobCommandRetry *JobCommandRetryConfig
	// jobCmd is the effective job-command retry configuration, resolved once
	// when the worker is built.
	jobCmd JobCommandRetryConfig
	// configErr is an invalid option found at construction; Run returns it.
	configErr error
	// startupDelay is drawn once, when the worker is built; see startupJitter.
	startupDelay time.Duration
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

// WithPollInterval sets the pause after an empty poll or an activation error. A
// worker at capacity does not wait this interval: it polls again as soon as
// enough slots free up.
func WithPollInterval(d time.Duration) WorkerOption {
	return func(w *JobWorker) { w.pollInterval = d }
}

// WithFetchVariables restricts the variables fetched with each job. Empty fetches all.
func WithFetchVariables(vars ...string) WorkerOption {
	return func(w *JobWorker) { w.fetchVariables = vars }
}

// WithWorkerTenantIDs restricts job activation to the given tenant ids,
// overriding the client's default tenant. An empty list keeps the default.
func WithWorkerTenantIDs(ids ...string) WorkerOption {
	return func(w *JobWorker) { w.tenantIDs = ids }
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
// mode or a non-positive margin keeps the client's value for that field. A mode
// other than off or within-lease makes Run return an ErrConfig error.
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
		pollInterval:   time.Second,
		tenantIDs:      defaultTenantIDs(c.cfg.DefaultTenantID),
	}
	if w.maxConcurrent <= 0 {
		w.maxConcurrent = 1
	}
	for _, o := range opts {
		o(w)
	}
	c.registerWorkerCapacity(w.maxConcurrent)
	if len(w.tenantIDs) == 0 {
		// An empty tenant option must not erase the default-tenant rule.
		w.tenantIDs = defaultTenantIDs(c.cfg.DefaultTenantID)
	}
	// Resolve once, into a value the worker owns: later client or option
	// changes cannot reach this worker, and its acks read no shared state.
	// An invalid override is reported by Run, before anything is polled.
	w.configErr = validateWorkerJobCommandRetry(w.jobCommandRetry)
	w.jobCmd = c.resolveJobCommandRetry(w.jobCommandRetry)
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
// blocks WebSockets) the worker transparently falls back to REST polling.
func (w *JobWorker) Run(ctx context.Context) error {
	if w.configErr != nil {
		return w.configErr
	}
	if err := waitStartup(ctx, w.client.clock, w.startupDelay); err != nil {
		return err
	}
	if caps := w.client.falconCaps(ctx); caps != nil {
		if err := w.runFalcon(ctx, caps); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			w.client.logger.Warn("falcon subscribe failed; falling back to REST job polling",
				"type", w.jobType, "error", err)
		} else {
			return ctx.Err()
		}
	}
	if w.client.cfg.FalconEnabled() && ctx.Err() == nil {
		w.client.logger.Info("falcon enabled but command stream not in use; worker using REST job polling",
			"type", w.jobType)
	}
	return w.runRESTPoll(ctx)
}

// runFalcon subscribes to the command stream and dispatches pushed jobs. It
// returns nil once ctx is canceled (graceful stop) or a non-nil error if the
// initial subscribe fails, so Run can fall back to REST polling.
func (w *JobWorker) runFalcon(ctx context.Context, caps *falcon.Caps) error {
	sw, err := falcon.Subscribe(caps.Endpoints, w.client.falconDialer, falcon.SubscribeArgs{
		JobType:        w.jobType,
		JobCredits:     int64(w.maxConcurrent),
		FetchVariables: w.fetchVariables,
		TimeoutMs:      w.timeout.Milliseconds(),
		Worker:         w.name,
		TenantIDs:      w.tenantIDs,
	})
	if err != nil {
		return err
	}
	defer sw.Close()

	var wg sync.WaitGroup
	for ctx.Err() == nil {
		raw, ok := sw.NextJob(ctx, 500*time.Millisecond)
		if !ok {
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
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.handleFalcon(ctx, sw, job)
		}()
	}
	wg.Wait()
	return nil
}

// falconJobResultUnsupported is the failure message for a job completed with a
// job result over the FALCON command stream.
const falconJobResultUnsupported = "Job results (user task corrections/denial, ad-hoc sub-process results) " +
	"cannot be sent over the FALCON command stream; set CAMUNDA_FORCE_REST=true to use the REST transport"

// handleFalcon runs the handler and acknowledges the job over the command stream.
// Each ack (complete/fail/throw) replenishes one delivery credit.
//
// The command stream's completeJob frame has no result field, so a completion
// carrying a job result fails the job instead. Completing it without the result
// would be wrong, not just lossy: it would approve a task the handler denied.
func (w *JobWorker) handleFalcon(ctx context.Context, sw *falcon.StreamWorker, job *Job) {
	vars, err := w.client.invokeHandler(ctx, w.handler, job, w.jobCmd)
	if jce, ok := ownJobCommandErr(err, job); ok {
		// No ack frame follows, so return the job's delivery credit here.
		w.client.logOwnJobCommandErr(job, jce)
		sw.Replenish(1)
		return
	}
	if err == nil && job.result != nil {
		w.client.logger.Error("job result not sent: "+falconJobResultUnsupported, "job", job.Key())
		sw.Fail(job.Key(), max(job.Retries()-1, 0), falconJobResultUnsupported)
		return
	}
	if err != nil {
		var bpmn *BpmnError
		if errors.As(err, &bpmn) {
			sw.ThrowError(job.Key(), bpmn.Code, bpmn.Message, bpmn.Variables)
			return
		}
		retries := job.Retries() - 1
		if retries < 0 {
			retries = 0
		}
		sw.Fail(job.Key(), retries, err.Error())
		return
	}
	sw.Complete(job.Key(), vars)
}

// slotGate tracks a worker's in-flight jobs and wakes the poll loop when enough
// capacity has opened up to make another activation worthwhile.
//
// The poll loop never sleeps a fixed interval while at capacity: it blocks on
// wake, which release signals as soon as free capacity reaches threshold or the
// worker becomes idle. The threshold (a quarter of maxConcurrent, at least one)
// stops a large worker from micro-polling one job at a time; the idle rule
// ensures a tail of fewer than threshold jobs never stalls the worker.
type slotGate struct {
	max       int32
	threshold int32
	inFlight  atomic.Int32
	// wake has capacity one, so a release while the poller is not waiting is
	// remembered instead of lost, and releases never block.
	wake chan struct{}
}

func newSlotGate(maxConcurrent int) *slotGate {
	if maxConcurrent < 1 {
		maxConcurrent = 1
	}
	m := int32(math.MaxInt32)
	if maxConcurrent < math.MaxInt32 {
		m = int32(maxConcurrent)
	}
	return &slotGate{
		max:       m,
		threshold: max(1, m/4),
		wake:      make(chan struct{}, 1),
	}
}

// free returns the number of jobs the worker should request now, or 0 when it
// should wait: below threshold while jobs are still in flight.
func (g *slotGate) free() int {
	n := g.inFlight.Load()
	f := g.max - n
	if f <= 0 || (f < g.threshold && n > 0) {
		return 0
	}
	return int(f)
}

func (g *slotGate) acquire(n int) { g.inFlight.Add(int32(n)) }

// release frees one slot and wakes the poller if capacity crossed the threshold.
func (g *slotGate) release() {
	n := g.inFlight.Add(-1)
	if n == 0 || g.max-n >= g.threshold {
		select {
		case g.wake <- struct{}{}:
		default:
		}
	}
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

// runRESTPoll is the REST long-polling worker loop (also the FALCON fallback).
//
// At capacity it waits for a slot to open rather than for pollInterval; the
// interval paces only empty polls and activation-error backoff.
func (w *JobWorker) runRESTPoll(ctx context.Context) error {
	gate := newSlotGate(w.maxConcurrent)
	var wg sync.WaitGroup

	for ctx.Err() == nil {
		free := gate.free()
		if free <= 0 {
			if err := gate.wait(ctx); err != nil {
				break
			}
			continue
		}

		jobs, err := w.activate(ctx, free)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			w.client.logger.Warn("activate jobs failed", "type", w.jobType, "error", err)
			if err := sleepCtx(ctx, w.client.clock, w.pollInterval); err != nil {
				break
			}
			continue
		}

		gate.acquire(len(jobs))
		for i := range jobs {
			job := newRESTJob(jobs[i], w.client.clock)
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer gate.release()
				w.handle(ctx, job)
			}()
		}

		if len(jobs) == 0 {
			if err := sleepCtx(ctx, w.client.clock, w.pollInterval); err != nil {
				break
			}
		}
	}

	wg.Wait()
	return ctx.Err()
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
	req := camundaapi.NewJobActivationRequest(w.jobType, w.timeout.Milliseconds(), int32(maxJobs))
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
	trace := &retry.CommandTrace{}
	// A generated job command (CompleteJob, FailJob, ThrowJobError) the
	// handler sends for its own job with this ctx follows the worker's retry
	// configuration and the job's lease deadline, like the *ActivatedJob
	// helpers.
	trace.SetJobPolicy(job.key, func() retry.JobCommandPolicy { return c.jobCommandPolicy(job, jc) })
	// A command still in flight when the handler returns decides the job; if it
	// later ends with an unknown outcome nobody logged, warn about it then.
	trace.OnLateUnknown(func(tc retry.TracedCommand) {
		c.logJobCommandFailure(jobCommandName(tc.Kind), job.key, jobCommandUnknown, tc.Result.Attempts,
			errors.New("the command finished after the handler returned"))
	})
	// A command sent for this job outside the handler's context (for example
	// through the raw client) whose outcome becomes unknown is warned about
	// right then, once across every activation observing it, however long
	// this or any other handler keeps running.
	trace.OnRawUnknown(func(tc retry.TracedCommand) {
		c.logJobCommandFailure(jobCommandName(tc.Kind), job.key, jobCommandUnknown, tc.Result.Attempts,
			errors.New("a job command sent outside the handler's context"))
	})
	// The worker's resolved configuration travels by value: a handler's
	// commands never read state the worker (or anyone else) can change.
	ctx = context.WithValue(ctx, workerJobCommandRetryKey{}, jc)
	// A command the handler sends for its job with another context (for
	// example context.Background() through the raw client, whose errors carry
	// no request URL) is still recorded in this trace while the handler runs.
	// While another activation of the same job key also has a handler
	// running, the command cannot be attributed to one of them, so it is
	// recorded in both: neither worker then sends a terminal command after
	// one that may have been applied, nor fails the job after an unknown
	// outcome.
	c.handlerTraces.add(job, trace)
	defer c.handlerTraces.remove(job)
	// The panic is recovered inside callHandler, so the one-terminal-command
	// guard below also runs when a handler completes its job and then panics:
	// the worker must then not send failJob as a second terminal command.
	vars, err = c.callHandler(retry.WithCommandTrace(ctx, trace), h, job)
	// Take the job over before deciding on the worker's own acknowledgement:
	// a command the handler still has in flight (for example from a goroutine
	// it left running) is refused from here on, and one already in flight
	// means the worker must not send its own.
	ackAllowed := trace.Seal(job.key)
	if err = markTracedJobCommandErr(err, job, trace); err != nil {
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
	if tc, ok := trace.PossiblyApplied(job.key); ok {
		// A failed command with an unknown outcome that no helper logged (for
		// example the generated CompleteJob, whose error the handler swallowed)
		// gets its aggregated warning here, once.
		c.warnUnloggedUnknown(trace, job)
		cause := err
		if cause == nil {
			cause = errHandlerAcknowledged
		}
		return nil, &jobCommandError{command: jobCommandName(tc.Kind), jobKey: job.key, err: cause,
			attempts: tc.Result.Attempts, unknown: tc.Result.Unknown, logged: true, possiblyApplied: true}
	}
	if !ackAllowed {
		// A handler command for this job was still in flight when the handler
		// returned; its outcome decides the job, so the worker sends nothing.
		cause := err
		if cause == nil {
			cause = errHandlerAcknowledged
		}
		return nil, &jobCommandError{command: "job command", jobKey: job.key, err: cause,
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
		c.logger.Error("job handler panicked; failing the job",
			"job", fmt.Sprintf("%q", job.Key()),
			"type", fmt.Sprintf("%q", job.Type()),
			"panic", fmt.Sprintf("%q", fmt.Sprintf("%v", r)),
			"stack", fmt.Sprintf("%q", debug.Stack()))
		// Discard anything the handler returned before panicking.
		vars, err = nil, ErrHandlerPanic
	}()
	return h(ctx, job)
}

// handlerTracesFor returns the CommandTraces of the handlers running for jobKey:
// one per running activation of the job.
//
// It also registers the command as pending until finish is called: an
// activation of jobKey that registers in the meantime observes the command
// (see handlerTraceRegistry.add) and finish returns its trace, so the command's
// outcome reaches every activation that ran while it was in flight.
func (c *CamundaClient) handlerTracesFor(jobKey string) (traces []*retry.CommandTrace, finish func() []*retry.CommandTrace) {
	return c.handlerTraces.lookup(jobKey)
}

// handlerTracesSettled registers a raw command whose outcome is already known
// (see handlerTraceRegistry.lookupSettled).
func (c *CamundaClient) handlerTracesSettled(jobKey string, deliver func(*retry.CommandTrace)) func() []*retry.CommandTrace {
	return c.handlerTraces.lookupSettled(jobKey, deliver)
}

// activationTrace returns the CommandTrace of the handler running for this
// activation of a job, or nil when no handler runs for it.
func (c *CamundaClient) activationTrace(job *Job) *retry.CommandTrace {
	return c.handlerTraces.forJob(job)
}

// handlerTraceRegistry tracks the handlers running per job key.
type handlerTraceRegistry struct {
	mu sync.Mutex
	m  map[string][]handlerTraceEntry
	// pending holds the raw job commands in flight per job key that were
	// sent outside any handler's context.
	pending map[string][]*pendingRawCommand
}

// pendingRawCommand is a raw job command in flight; late lists the traces of
// activations that registered while it was in flight.
type pendingRawCommand struct {
	late []*retry.CommandTrace
	// deliver, when set, hands an activation registering meanwhile the
	// command's already-known outcome at once (see lookupSettled).
	deliver func(*retry.CommandTrace)
}

type handlerTraceEntry struct {
	job   *Job
	trace *retry.CommandTrace
}

func (r *handlerTraceRegistry) add(job *Job, tr *retry.CommandTrace) {
	var deliveries []func(*retry.CommandTrace)
	defer func() {
		// Delivered outside the lock: recording may run warning hooks.
		for _, d := range deliveries {
			d(tr)
		}
	}()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m == nil {
		r.m = map[string][]handlerTraceEntry{}
	}
	r.m[job.key] = append(r.m[job.key], handlerTraceEntry{job: job, trace: tr})
	// A raw command already in flight for this job key may belong to this
	// activation as much as to any other: until it ends, this activation's
	// worker must not send its own terminal command.
	for _, p := range r.pending[job.key] {
		if !tr.Observe(job.key) {
			continue
		}
		if p.deliver != nil {
			deliveries = append(deliveries, p.deliver)
		} else {
			p.late = append(p.late, tr)
		}
	}
}

func (r *handlerTraceRegistry) remove(job *Job) {
	r.mu.Lock()
	defer r.mu.Unlock()
	es := r.m[job.key]
	for i, e := range es {
		if e.job == job {
			es = append(es[:i:i], es[i+1:]...)
			break
		}
	}
	if len(es) == 0 {
		delete(r.m, job.key)
	} else {
		r.m[job.key] = es
	}
}

// forJob returns the trace of the handler running for this activation.
func (r *handlerTraceRegistry) forJob(job *Job) *retry.CommandTrace {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range r.m[job.key] {
		if e.job == job {
			return e.trace
		}
	}
	return nil
}

// lookup returns the traces of every running activation for jobKey, and
// registers a pending raw command for it until finish is called (see
// handlerTracesFor).
func (r *handlerTraceRegistry) lookup(jobKey string) ([]*retry.CommandTrace, func() []*retry.CommandTrace) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var trs []*retry.CommandTrace
	for _, e := range r.m[jobKey] {
		trs = append(trs, e.trace)
	}
	return trs, r.registerLocked(jobKey, &pendingRawCommand{})
}

// lookupSettled registers a raw command whose final outcome is already known
// until finish is called: an activation of jobKey registering meanwhile is
// reserved and handed to deliver at once (see retry.Transport.TraceLookupSettled).
func (r *handlerTraceRegistry) lookupSettled(jobKey string, deliver func(*retry.CommandTrace)) func() []*retry.CommandTrace {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.registerLocked(jobKey, &pendingRawCommand{deliver: deliver})
}

// registerLocked adds p to the pending raw commands for jobKey and returns
// the func that removes it and returns its late observers. r.mu must be held.
func (r *handlerTraceRegistry) registerLocked(jobKey string, p *pendingRawCommand) func() []*retry.CommandTrace {
	if r.pending == nil {
		r.pending = map[string][]*pendingRawCommand{}
	}
	r.pending[jobKey] = append(r.pending[jobKey], p)
	var once sync.Once
	var late []*retry.CommandTrace
	finish := func() []*retry.CommandTrace {
		once.Do(func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			ps := r.pending[jobKey]
			for i, q := range ps {
				if q == p {
					ps = append(ps[:i:i], ps[i+1:]...)
					break
				}
			}
			if len(ps) == 0 {
				delete(r.pending, jobKey)
			} else {
				r.pending[jobKey] = ps
			}
			late = p.late
		})
		return late
	}
	return finish
}

// errHandlerAcknowledged stands in for a nil handler error when the handler
// already sent a terminal command for its job.
var errHandlerAcknowledged = errors.New("camunda: the handler already sent a terminal command for this job")

func (w *JobWorker) handle(ctx context.Context, job *Job) {
	vars, err := w.client.invokeHandler(ctx, w.handler, job, w.jobCmd)

	// Acknowledge the job even while the worker is shutting down: a handler that
	// already did its work must not have its result dropped because Run's ctx was
	// canceled. Bound the ack with its own timeout.
	ackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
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
	if jce, ok := ownJobCommandErr(handlerErr, job); ok {
		c.logOwnJobCommandErr(job, jce)
		return
	}
	var result *JobResult
	if handlerErr == nil {
		result, handlerErr = completionResult(job, vars)
	}
	policy := c.jobCommandPolicy(job, jc)
	// The worker's acknowledgement is its own command for this activation:
	// give it a fresh trace, so the transport never attributes it to a
	// handler still running for another activation of the same job key.
	ctx = retry.WithCommandTrace(ctx, &retry.CommandTrace{})
	ctx = retry.WithJobCommandPolicy(ctx, policy)
	var command string
	var err error
	if handlerErr != nil {
		var bpmn *BpmnError
		if errors.As(handlerErr, &bpmn) {
			command, err = "throwError", c.restThrowError(ctx, job, bpmn)
		} else {
			command, err = "failJob", c.restFailJob(ctx, job, handlerErr)
		}
	} else {
		command, err = "completeJob", c.restCompleteJob(ctx, job, vars, result)
	}
	if err != nil {
		c.logJobCommandFailure(command, job.Key(),
			aggregateOutcome(classifyRESTJobCommandErr(err), policy.Result.Unknown), policy.Result.Attempts, err)
	}
}

// logOwnJobCommandErr logs a handler error that came from the handler's own
// command on its job; no automatic acknowledgement follows it.
//
// A *ActivatedJob helper has already logged its aggregated outcome, so only a
// debug record follows; a command sent through any other call (for example
// the generated CompleteJob) is logged here, once, with its aggregated outcome.
func (c *CamundaClient) logOwnJobCommandErr(job *Job, jce *jobCommandError) {
	if jce.possiblyApplied {
		c.logger.Debug(jce.command+" sent by the handler may have been applied; not acknowledging the job again",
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
func (c *CamundaClient) CompleteActivatedJob(ctx context.Context, job *Job, vars map[string]any) error {
	result, err := completionResult(job, vars)
	if err != nil {
		return err
	}
	return c.runActivatedJobCommand(ctx, "completeJob", job, func(ctx context.Context) error {
		return c.restCompleteJob(ctx, job, vars, result)
	})
}

// jobCommandError marks an error returned by a *ActivatedJob method, so a
// worker whose handler returns it does not send a follow-up failJob/throwError
// for the same job (the command may already have landed). It unwraps to the
// underlying error, so errors.As(err, &*APIError) still works.
type jobCommandError struct {
	command  string
	jobKey   string
	err      error
	attempts int
	unknown  bool
	// logged is set when the failure was already logged where it happened.
	logged bool
	// possiblyApplied is set when the handler's command may have been applied
	// (it succeeded, or its outcome is unknown).
	possiblyApplied bool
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
	if retry.TraceFrom(ctx) == nil {
		// Use the handler's trace for an unrelated context too, so the
		// transport and this helper's log claim share one trace.
		if tr := c.activationTrace(job); tr != nil {
			ctx = retry.WithCommandTrace(ctx, tr)
		}
	}
	err := send(retry.WithJobCommandPolicy(ctx, policy))
	if err == nil {
		return nil
	}
	if errors.Is(err, retry.ErrTerminalCommandRefused) {
		// Nothing was sent: an earlier terminal command for this activation
		// may already have landed.
		c.logger.Debug(command+" not sent: a terminal command for this job was already sent", "job", job.key)
		return &jobCommandError{command: command, jobKey: job.key, err: err, logged: true, possiblyApplied: true}
	}
	// Claim the log for this exact command before logging, so the worker
	// never logs the same outcome concurrently.
	if retry.ClaimLog(ctx, job.key, err) {
		c.logJobCommandFailure(command, job.key,
			aggregateOutcome(classifyRESTJobCommandErr(err), policy.Result.Unknown), policy.Result.Attempts, err)
	}
	return &jobCommandError{command: command, jobKey: job.key, err: err,
		attempts: policy.Result.Attempts, unknown: policy.Result.Unknown, logged: true}
}

// markTracedJobCommandErr marks a handler error as the handler's own command
// error when it is (or wraps) the error of a failed job command the handler sent
// for job, even through a call that does not mark its errors (the generated
// CompleteJob, FailJob, …). An unrelated error is left as is, so the worker
// still fails the job.
func markTracedJobCommandErr(err error, job *Job, trace *retry.CommandTrace) error {
	if err == nil {
		return nil
	}
	if _, ok := ownJobCommandErr(err, job); ok {
		return err
	}
	tc, ok := trace.FailedWith(job.key, err)
	if !ok {
		// The generated client's error for an error response carries neither
		// the request URL nor the response: match it to the command by the
		// response body, as the client read it.
		var gerr *camundaapi.GenericOpenAPIError
		if errors.As(err, &gerr) {
			if trace.AttachRawError(job.key, gerr.Body(), err) {
				tc, ok = trace.FailedWith(job.key, err)
			} else if tc, ok = trace.FailedWithBody(job.key, gerr.Body()); ok {
				// The body matches several of the job's failed commands: the
				// error is one of them, so it is a command error, never a
				// handler failure. Which one is unknown, so nobody has
				// logged it for sure: the worker logs it.
				return &jobCommandError{command: jobCommandName(tc.Kind), jobKey: job.key, err: err,
					attempts: tc.Result.Attempts, unknown: tc.Result.Unknown}
			}
		}
	}
	if !ok {
		return markUntracedJobCommandErr(err, job)
	}
	// The worker logs this error itself (logOwnJobCommandErr); claim it so no
	// other path logs the same command's outcome again.
	return &jobCommandError{command: jobCommandName(tc.Kind), jobKey: job.key, err: err,
		attempts: tc.Result.Attempts, unknown: tc.Result.Unknown, logged: !trace.ClaimLog(job.key, err)}
}

// markUntracedJobCommandErr recognises a transport error from a terminal
// command (or an HTTP error response to one) the handler sent for its own job
// outside the handler's context (for example with context.Background()), so no
// trace recorded it. The request URL in the *url.Error, or the one recorded on
// the *APIError, identifies the command. Such an error is the handler's own
// command failing, not a handler failure: when its outcome is unknown the
// command may have been applied, so the worker must not send failJob after it.
// It is marked as an own job-command error (logged once, with a warning for an
// unknown outcome) and the worker sends nothing.
func markUntracedJobCommandErr(err error, job *Job) error {
	var rawURL string
	var uerr *url.Error
	var apiErr *APIError
	switch {
	case errors.As(err, &uerr):
		rawURL = uerr.URL
	case errors.As(err, &apiErr) && apiErr.requestURL != "":
		rawURL = apiErr.requestURL
	default:
		return err
	}
	u, perr := url.Parse(rawURL)
	if perr != nil {
		return err
	}
	p := strings.TrimSuffix(u.Path, "/")
	kind := path.Base(p)
	dir := path.Dir(p)
	if path.Base(dir) != job.key || path.Base(path.Dir(dir)) != "jobs" {
		return err
	}
	switch kind {
	case "completion", "failure", "error":
	default:
		return err
	}
	if errors.Is(err, retry.ErrTerminalCommandRefused) {
		// Nothing was sent: an earlier terminal command for this activation
		// may already have landed, so there is no outcome to warn about.
		return &jobCommandError{command: jobCommandName(kind), jobKey: job.key, err: err,
			logged: true, possiblyApplied: true}
	}
	return &jobCommandError{command: jobCommandName(kind), jobKey: job.key, err: err,
		attempts: 1, unknown: classifyRESTJobCommandErr(err) == jobCommandUnknown}
}

// ownJobCommandErr reports whether err came from a job command the handler sent
// for job itself; such an error must not trigger another command on that job.
func ownJobCommandErr(err error, job *Job) (*jobCommandError, bool) {
	var jce *jobCommandError
	if errors.As(err, &jce) && jce.jobKey == job.key {
		return jce, true
	}
	return nil, false
}

// FailActivatedJob fails an activated job with cause, decrementing its retries
// and sending its lease token when it has one, under the job-command retry rule.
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
		if job.leaseToken != "" {
			req.SetJobLeaseToken(camundaapi.JobLeaseToken(job.leaseToken))
		}
		var resp *http.Response
		resp, err = c.raw.JobAPI.CompleteJob(ctx, camundaapi.JobKey(job.key)).
			JobCompletionRequest(*req).Execute()
		err = c.wrapError(resp, err)
	} else {
		body := emptyObject
		if len(vars) > 0 || result != nil || job.leaseToken != "" {
			if len(vars) == 0 {
				vars = nil
			}
			body, err = json.Marshal(jobCompletionBody{Variables: vars, Result: result, JobLeaseToken: job.leaseToken})
		}
		if err == nil {
			err = c.postJobAck(ctx, "JobAPIService.CompleteJob", job.key, "completion", body)
		}
	}
	return err
}

func (c *CamundaClient) restFailJob(ctx context.Context, job *Job, cause error) error {
	retries := job.Retries() - 1
	if retries < 0 {
		retries = 0
	}
	var msg *string
	if cause != nil {
		m := cause.Error()
		msg = &m
	}
	var err error
	if c.useGeneratedAck() {
		req := camundaapi.NewJobFailRequest()
		req.SetRetries(retries)
		if msg != nil {
			req.SetErrorMessage(*msg)
		}
		if job.leaseToken != "" {
			req.SetJobLeaseToken(camundaapi.JobLeaseToken(job.leaseToken))
		}
		var resp *http.Response
		resp, err = c.raw.JobAPI.FailJob(ctx, camundaapi.JobKey(job.key)).
			JobFailRequest(*req).Execute()
		err = c.wrapError(resp, err)
	} else {
		var body []byte
		body, err = json.Marshal(jobFailBody{Retries: retries, ErrorMessage: msg, JobLeaseToken: job.leaseToken})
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

// defaultTenantIDs returns the single-element tenant slice a job worker
// activates for: the configured default tenant id, or DefaultTenantIdentifier
// when none is configured — matching the Camunda Java client, whose
// defaultJobWorkerTenantIds defaults to ["<default>"].
func defaultTenantIDs(id string) []string {
	if id == "" {
		return []string{DefaultTenantIdentifier}
	}
	return []string{id}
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

// warnUnloggedUnknown emits the aggregated unknown-outcome warning for a
// failed handler command that nobody has logged yet. The claim is atomic, so a
// helper logging the same command concurrently never duplicates it.
func (c *CamundaClient) warnUnloggedUnknown(trace *retry.CommandTrace, job *Job) {
	if tc, ok := trace.ClaimUnloggedUnknown(job.key); ok {
		c.logJobCommandFailure(jobCommandName(tc.Kind), job.key, jobCommandUnknown, tc.Result.Attempts,
			errors.New("the handler discarded the command error"))
	}
}
