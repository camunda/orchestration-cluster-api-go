package falcon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// maxJobCredits caps the delivery-credit window (and therefore the job buffer)
// requested from the gateway, bounding client-side memory for pushed jobs.
const maxJobCredits = 4096

// SubscribeArgs configures a command-stream job subscription.
type SubscribeArgs struct {
	JobType string
	// AckTimeout bounds the wait for a job command's commandResult; zero uses
	// a 30s default. Without an ack the command's outcome is unknown.
	AckTimeout     time.Duration
	JobCredits     int64
	FetchVariables []string
	TimeoutMs      int64
	Worker         string
	// TenantIDs scopes the subscription to these tenants (the worker's
	// effective tenant filter). Empty omits the field.
	TenantIDs []string
	// Held is how many jobs from another transport already occupy the
	// JobCredits window. The caller returns each through Replenish.
	Held int64
	// Link is the kernel's link machine, in its probing phase.
	Link contract.FalconLink
	// OnActivation receives the kernel's route for each pushed job, so a push
	// feeds the same backpressure gate as a REST activation. Optional.
	OnActivation func(contract.FrameRoute)
}

// StreamWorker is a push-based job worker over a single (failover-capable)
// command-stream socket. It subscribes to one job type with an initial credit
// batch; the gateway pushes matching jobs (each consuming a delivery credit).
// After acting on a job the caller replenishes one credit, keeping in-flight work
// bounded by the initial window.
type StreamWorker struct {
	link    *SupervisedLink
	jobs    chan json.RawMessage
	jobType string
	credits int64

	nextCorr   atomic.Uint64
	ackTimeout time.Duration
	mu         sync.Mutex
	pending    map[uint64]chan jobAck
	// outstanding counts pushed jobs whose delivery credit has not yet been
	// replenished (buffered, in flight, or awaiting their commandResult).
	// A reconnect subscribes with only the remaining window, so replenishing
	// those jobs later on the new socket never overgrants credits.
	outstanding atomic.Int64
	// creditMu orders credit grants against subscriptions: subConn is the
	// socket whose subscribe frame already counted every replenished credit,
	// so a credit is granted exactly once (by the subscribe snapshot or by a
	// jobCredits frame on subConn, never both).
	creditMu sync.Mutex
	subConn  *conn
}

// Subscribe connects over the failover directory endpoints (≥1), subscribes to
// args.JobType, and starts buffering pushed jobs. On failover the subscription is
// automatically re-sent to the survivor.
func Subscribe(endpoints []string, d *Dialer, args SubscribeArgs) (*StreamWorker, error) {
	// The gateway pushes at most JobCredits jobs before awaiting replenishment, so a
	// buffer of the same size guarantees a push never has to be dropped. Clamp the
	// window to a sane maximum and size the buffer to match.
	credits := args.JobCredits
	if credits < 1 {
		credits = 1
	}
	if credits > maxJobCredits {
		credits = maxJobCredits
	}
	ackTimeout := args.AckTimeout
	if ackTimeout <= 0 {
		ackTimeout = jobAckTimeout
	}
	w := &StreamWorker{
		jobs:       make(chan json.RawMessage, int(credits)),
		jobType:    args.JobType,
		credits:    credits,
		ackTimeout: ackTimeout,
		pending:    map[uint64]chan jobAck{},
	}

	w.outstanding.Store(max(args.Held, 0))

	onFrame := func(raw []byte) bool {
		var f struct {
			Type   string          `json:"type"`
			Job    json.RawMessage `json:"job"`
			Corr   uint64          `json:"corr"`
			Status int             `json:"status"`
			Body   json.RawMessage `json:"body"`
		}
		if json.Unmarshal(raw, &f) != nil {
			return false
		}
		switch f.Type {
		case "commandResult":
			w.onCommandResult(f.Corr, f.Status, f.Body)
		case "welcome", "submissionCredits":
		case "job":
			if len(f.Job) == 0 {
				return true
			}
			if args.OnActivation != nil {
				args.OnActivation(contract.MapFrame(contract.FrameActivationResponse, 0))
			}
			w.outstanding.Add(1)
			select {
			case w.jobs <- f.Job:
			default:
				// Unreachable in practice: the buffer is sized to the credit window, so
				// the gateway cannot have more jobs outstanding than the buffer holds.
			}
		default:
			return false
		}
		return true
	}

	sub := map[string]any{
		"type":       "subscribe",
		"jobType":    args.JobType,
		"jobCredits": credits,
	}
	if len(args.FetchVariables) > 0 {
		sub["fetchVariable"] = args.FetchVariables
	}
	if args.TimeoutMs > 0 {
		sub["timeout"] = args.TimeoutMs
	}
	if args.Worker != "" {
		sub["worker"] = args.Worker
	}
	if len(args.TenantIDs) > 0 {
		sub["tenantIds"] = args.TenantIDs
	}
	hooks := linkHooks{
		onFrame: onFrame,
		onConnect: func(c *conn) {
			// A fresh socket starts with no credits granted: grant only the
			// window not held by jobs from an earlier socket. Their credits are
			// returned through Replenish as they settle.
			w.creditMu.Lock()
			defer w.creditMu.Unlock()
			sub["jobCredits"] = w.unheld()
			subFrame, _ := json.Marshal(sub)
			c.trySend(subFrame)
			w.subConn = c
		},
		onDisconnect: func() {
			w.creditMu.Lock()
			w.subConn = nil
			w.creditMu.Unlock()
			w.onDisconnect()
		},
	}
	link, err := startLink(endpoints, d, hooks, args.Link)
	if err != nil {
		return nil, err
	}
	w.link = link
	return w, nil
}

// unheld is the part of the credit window no job occupies.
func (w *StreamWorker) unheld() int64 { return w.unheldBy(w.outstanding.Load()) }

// unheldBy is the part of the credit window left when held jobs occupy it.
func (w *StreamWorker) unheldBy(held int64) int64 { return max(w.credits-held, 0) }

// GaveUp reports whether the link ended for good, and its final link state: the
// caller works over REST until the kernel says to probe again.
func (w *StreamWorker) GaveUp() (contract.FalconLink, bool) {
	if !w.link.isDown() {
		return contract.FalconLink{}, false
	}
	return w.link.state, true
}

// NextJob waits up to wait for the next pushed job, returning (job, false) if none
// arrives in time.
func (w *StreamWorker) NextJob(ctx context.Context, wait time.Duration) (json.RawMessage, bool) {
	timer := time.NewTimer(wait) //nolint:forbidigo // an I/O bound, not cadence: engine time would misfire it
	defer timer.Stop()
	select {
	case job := <-w.jobs:
		return job, true
	case <-w.link.down:
		select {
		case job := <-w.jobs:
			return job, true
		default:
			return nil, false
		}
	case <-ctx.Done():
		return nil, false
	case <-timer.C:
		return nil, false
	}
}

// Replenish grants the gateway n more delivery credits for this worker's job type.
// A credit returned while no subscribed socket is live is granted by the next
// subscription's snapshot instead, so it is never granted twice.
func (w *StreamWorker) Replenish(n int64) {
	w.creditMu.Lock()
	defer w.creditMu.Unlock()
	// Grant only what the window gained: jobs held beyond it free no credit.
	// Both counts come from the one subtraction: a job arriving meanwhile adds
	// to outstanding without creditMu, and must not hide the credit returned.
	held := w.outstanding.Add(-n)
	n = w.unheldBy(held) - w.unheldBy(held+n)
	if w.subConn == nil || n <= 0 {
		return
	}
	frame, _ := json.Marshal(map[string]any{"type": "jobCredits", "jobType": w.jobType, "n": n})
	_ = sendOn(context.Background(), w.subConn, frame)
}

// jobAckTimeout bounds the wait for a job command's commandResult when the
// caller's context carries no earlier deadline.
const jobAckTimeout = 30 * time.Second

// CommandError is a non-2xx commandResult for a job command.
type CommandError struct {
	Command string
	Status  int
	Body    string
}

func (e *CommandError) Error() string {
	return fmt.Sprintf("camunda: falcon %s failed with status %d: %s", e.Command, e.Status, e.Body)
}

// SDKResponseStatus reports the status the gateway answered with.
func (e *CommandError) SDKResponseStatus() int { return e.Status }

// ErrNotSent marks a command that never left the client (the link had no
// live socket), so it was certainly not applied.
var ErrNotSent = errors.New("camunda: falcon command not sent")

// ErrOutcomeUnknown marks a job command that was sent but whose commandResult
// never arrived (the link dropped, or the ack timed out): it may have been
// applied.
var ErrOutcomeUnknown = errors.New("camunda: falcon job command outcome unknown")

type jobAck struct {
	status int
	body   json.RawMessage
}

// Complete completes a job and waits for the gateway's commandResult. An empty
// businessID is omitted; a present one (even empty) is sent, so the gateway
// can reject an invalid id rather than complete without it.
func (w *StreamWorker) Complete(ctx context.Context, jobKey string, variables map[string]any, businessID *string) (contract.CommandSettle, error) {
	frame := map[string]any{"type": "completeJob", "jobKey": jobKey}
	if len(variables) > 0 {
		frame["variables"] = variables
	}
	if businessID != nil {
		frame["businessId"] = *businessID
	}
	return w.command(ctx, "completeJob", frame)
}

// FailOptions carries the optional fields of a failJob frame; zero values are
// omitted. It has no Variables: the FALCON FailJob frame does not carry them
// (the gateway ignores unknown fields), see
// https://github.com/nanobpm/nano-bpm/issues/2614.
type FailOptions struct {
	RetryBackOffMs int64
}

// Fail fails a job and waits for the gateway's commandResult.
func (w *StreamWorker) Fail(ctx context.Context, jobKey string, retries int32, errorMessage string, opts FailOptions) (contract.CommandSettle, error) {
	frame := map[string]any{"type": "failJob", "jobKey": jobKey, "retries": retries}
	if errorMessage != "" {
		frame["errorMessage"] = errorMessage
	}
	if opts.RetryBackOffMs > 0 {
		frame["retryBackOff"] = opts.RetryBackOffMs
	}
	return w.command(ctx, "failJob", frame)
}

// ThrowError throws a BPMN error from a job and waits for the gateway's
// commandResult.
func (w *StreamWorker) ThrowError(ctx context.Context, jobKey, errorCode, errorMessage string, variables map[string]any) (contract.CommandSettle, error) {
	frame := map[string]any{"type": "throwError", "jobKey": jobKey, "errorCode": errorCode}
	if errorMessage != "" {
		frame["errorMessage"] = errorMessage
	}
	if len(variables) > 0 {
		frame["variables"] = variables
	}
	return w.command(ctx, "throwError", frame)
}

// command sends one job command with a fresh non-zero corr and settles only on
// its matching commandResult. The returned settle state is the kernel's
// (contract.CommandSettle): Confirmed on a 2xx, Rejected on a definite 4xx,
// Pending when the command may go again over REST (it was never sent, or the
// gateway answered 429/503), and Unknown otherwise.
//
// The error is nil on 2xx, a *CommandError on any other status, an
// ErrNotSent-wrapped error when nothing was sent, and an
// ErrOutcomeUnknown-wrapped error on link loss, timeout or cancellation after
// send. It never replenishes a delivery credit: the caller does, once settled.
func (w *StreamWorker) command(ctx context.Context, name string, frame map[string]any) (contract.CommandSettle, error) {
	cs := contract.NewCommandSettle(contract.Falcon, int(w.ackTimeout/time.Millisecond))
	notSent := func(err error) (contract.CommandSettle, error) {
		_, cs = cs.Step(contract.EvErrorBeforeSend, 0)
		_, cs = cs.Step(contract.EvFallbackToRest, 0)
		return cs, fmt.Errorf("%w: %w", ErrNotSent, err)
	}
	corr := w.nextCorr.Add(1)
	frame["corr"] = corr
	payload, err := json.Marshal(frame)
	if err != nil {
		return notSent(err)
	}
	// Bind the command to one socket: register, then enqueue on that socket
	// only. If it drops in between, onDisconnect has closed ch and the frame
	// is never moved to a successor socket whose commandResult we would ignore.
	c := w.link.writerConn()
	if c == nil {
		return notSent(errLinkReconnecting)
	}
	ch := make(chan jobAck, 1)
	w.mu.Lock()
	w.pending[corr] = ch
	w.mu.Unlock()
	if w.link.writerConn() != c {
		w.discard(corr)
		return notSent(errLinkReconnecting)
	}
	// The enqueue is bounded by the caller's context: a backpressured writer
	// cannot hold the command past its deadline, and a cancel before enqueue
	// sends nothing.
	if err := sendOn(ctx, c, payload); err != nil {
		w.discard(corr)
		return notSent(err)
	}
	_, cs = cs.Step(contract.EvSend, 0)
	timer := time.NewTimer(w.ackTimeout) //nolint:forbidigo // an I/O bound, not cadence: engine time would misfire it
	defer timer.Stop()
	select {
	case ack, ok := <-ch:
		if !ok {
			_, cs = cs.SettleOnLinkLoss()
			return cs, fmt.Errorf("%w: %s: link lost before commandResult: %w", ErrOutcomeUnknown, name, errLinkClosed)
		}
		route := contract.MapFrame(contract.FrameCommandResult, ack.status)
		_, cs = cs.Step(route.Settle, 0)
		if cs.CountsAsCompleted() {
			return cs, nil
		}
		if route.Fallback {
			_, cs = cs.Step(contract.EvFallbackToRest, 0)
		}
		return cs, &CommandError{Command: name, Status: ack.status, Body: bodyString(ack.body)}
	case <-ctx.Done():
		w.discard(corr)
		_, cs = cs.Step(contract.EvErrorAfterSend, 0)
		return cs, fmt.Errorf("%w: %s: %w", ErrOutcomeUnknown, name, ctx.Err())
	case <-timer.C:
		w.discard(corr)
		_, cs = cs.Step(contract.EvTick, cs.AckTimeoutMs)
		return cs, fmt.Errorf("%w: %s: no commandResult within %s", ErrOutcomeUnknown, name, w.ackTimeout)
	}
}

func (w *StreamWorker) discard(corr uint64) {
	w.mu.Lock()
	delete(w.pending, corr)
	w.mu.Unlock()
}

func (w *StreamWorker) onCommandResult(corr uint64, status int, body json.RawMessage) {
	w.mu.Lock()
	ch := w.pending[corr]
	delete(w.pending, corr)
	w.mu.Unlock()
	if ch == nil {
		return
	}
	if status == 0 {
		status = 500
	}
	ch <- jobAck{status: status, body: body}
}

// onDisconnect fails every unacknowledged command with an unknown outcome:
// a commandResult can never arrive for it on the new socket.
func (w *StreamWorker) onDisconnect() {
	w.mu.Lock()
	pending := w.pending
	w.pending = map[uint64]chan jobAck{}
	w.mu.Unlock()
	for _, ch := range pending {
		close(ch)
	}
}

// Pending reports the number of job commands awaiting their commandResult.
func (w *StreamWorker) Pending() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.pending)
}

// Close tears down the worker's link.
func (w *StreamWorker) Close() {
	if w.link != nil {
		w.link.close()
	}
}
