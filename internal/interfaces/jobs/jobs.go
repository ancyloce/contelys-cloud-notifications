// Package jobs is Notifications' interface layer over River (the layout standard, "Structure of a
// domain service"): the job handlers that turn each of Notifications' jobs into the call of its use
// case. River repeats a job that returns an error, and a run of the send job repeats the job, never
// a send attempt.
package jobs

import (
	"context"
	"time"

	"github.com/riverqueue/river"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/sending"
)

// Register adds the worker of the send job to workers. timeout bounds one run, the check, the send
// attempt and the record together.
func Register(workers *river.Workers, service *sending.Service, timeout time.Duration) {
	river.AddWorker(workers, &send{service: service, timeout: timeout})
}

type send struct {
	river.WorkerDefaults[sending.Job]
	service *sending.Service
	timeout time.Duration
}

func (w *send) Timeout(*river.Job[sending.Job]) time.Duration { return w.timeout }

// Work runs the send job of one notification delivery. A notification delivery that waits, for its
// next attempt or while sending is paused, snoozes the job until then.
func (w *send) Work(ctx context.Context, job *river.Job[sending.Job]) error {
	wait, err := w.service.Send(ctx, job.Args.NotificationDelivery)
	if err != nil {
		return err
	}
	if wait > 0 {
		return river.JobSnooze(wait)
	}
	return nil
}
