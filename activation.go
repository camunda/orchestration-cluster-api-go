package camunda

import "sync"

// activationEntry tracks the in-flight activations of one job key on this
// client: the newest one and how many are still being handled.
type activationEntry struct {
	mu     sync.Mutex
	latest *Job
	count  int
}

// trackActivation records job as the newest known activation of its key and
// returns a func that releases it once the job has been handled. While a newer
// activation of the same key is known, an unfenced failJob/throwError for the
// older one is not retried after an unknown outcome (see jobSuperseded): the
// retry could otherwise land on the new activation.
//
// This only sees activations made by workers of this client. Another client or
// process may hold a newer activation that this one cannot know about, so
// unfenced mode cannot guarantee exclusive ownership; use lease tokens for that.
func (c *CamundaClient) trackActivation(job *Job) (untrack func()) {
	for {
		v, _ := c.activations.LoadOrStore(job.key, &activationEntry{})
		e := v.(*activationEntry)
		e.mu.Lock()
		if e.count < 0 {
			// Removed concurrently; start over with a fresh entry.
			e.mu.Unlock()
			continue
		}
		e.latest = job
		e.count++
		e.mu.Unlock()
		var once sync.Once
		return func() {
			once.Do(func() {
				e.mu.Lock()
				defer e.mu.Unlock()
				e.count--
				if e.count == 0 {
					e.count = -1
					c.activations.CompareAndDelete(job.key, e)
				}
			})
		}
	}
}

// jobSuperseded reports whether a newer activation of job's key than job is
// known to this client.
func (c *CamundaClient) jobSuperseded(job *Job) bool {
	v, ok := c.activations.Load(job.key)
	if !ok {
		return false
	}
	e := v.(*activationEntry)
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.latest != nil && e.latest != job && e.count > 0
}
