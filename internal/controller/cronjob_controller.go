/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

/*

The basic logic of the CronJob controller is this:


1. Load the named CronJob

2. List all active jobs, and update the status

3. Clean up old jobs according to the history limits

4. Check if suspended (and do not do anything else if it is)

5. Get the next scheduled run

6. Run a new job if it is on schedule, not past the deadline, and not blocked by the concurrency policy

7. Requeue when either seeing a running job (done automatically) or it is time for the next scheduled run.



*/

/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context" // context.Context is a small object you pass down through function calls to carry two things: Cancellation and deadlines. It says "stop working on this, the caller gave up or time ran out.  Request-scoped values. Things like a logger or trace ID that travel with the request.
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/robfig/cron"     // Parses cron expressions like */5 * * * * and computes the next fire time
	kbatch "k8s.io/api/batch/v1" // The built-in Job type
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors" // Checks error kinds, like "not found"
	"k8s.io/apimachinery/pkg/api/meta"             // Provides helpers for working with API metadata, like conditions and owner references. helper functions that work on those types (SetStatusCondition, FindStatusCondition, RemoveStatusCondition)
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"  // Common metadata types: Condition, Time, ObjectMeta, delete options
	"k8s.io/apimachinery/pkg/runtime"
	ref "k8s.io/client-go/tools/reference"        // Provides Scheme, the registry that maps Go types to group/version/kind
	ctrl "sigs.k8s.io/controller-runtime"         // controller-runtime's main package: Request, Result, the builder
	"sigs.k8s.io/controller-runtime/pkg/client"   // The client for reading and writing objects
	logf "sigs.k8s.io/controller-runtime/pkg/log" // Gets the logger from the context

	batchv1 "tutorial.kubebuilder.io/project/api/v1"
)

// Clock knows how to get the current time.
// It can be used to fake out timing for testing.
type Clock interface {
	Now() time.Time
}

// CronJobReconciler reconciles a CronJob object
type CronJobReconciler struct {
	client.Client                 // client.Client is embedded, so you can write r.Get(...), r.List(...), r.Create(...) directly. This is the shared client from the manager. Reads come from the cache and writes go to the API server.
	Scheme        *runtime.Scheme // Scheme is needed when setting owner references and building object references, because the code must translate Go types to kinds.
	Clock                         // Clock is embedded so you can call r.Now(). The Clock interface has one method, Now(). In production realClock returns time.Now(). In tests you can plug in a fake clock that returns whatever time you want, so you can test "what happens at 3 AM" without waiting.
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() } //nolint:staticcheck

// Definitions to manage status conditions
const (
	// typeAvailableCronJob represents the status of the CronJob reconciliation
	typeAvailableCronJob = "Available"
	// typeProgressingCronJob represents the status used when the CronJob is being reconciled
	typeProgressingCronJob = "Progressing"
	// typeDegradedCronJob represents the status used when the CronJob has encountered an error
	typeDegradedCronJob = "Degraded"
)

// scheduledTimeAnnotation is stored on every Job we create, so we can later
// find out which scheduled run that Job belongs to.
var scheduledTimeAnnotation = "batch.tutorial.kubebuilder.io/scheduled-at"

// +kubebuilder:rbac:groups=batch.tutorial.kubebuilder.io,resources=cronjobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch.tutorial.kubebuilder.io,resources=cronjobs/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=batch.tutorial.kubebuilder.io,resources=cronjobs/finalizers,verbs=update
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch,resources=jobs/status,verbs=get

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
//
// The basic logic of the CronJob controller is this:
//
//  1. Load the named CronJob
//  2. List all active jobs, and update the status
//  3. Clean up old jobs according to the history limits
//  4. Check if suspended (and do not do anything else if it is)
//  5. Get the next scheduled run
//  6. Run a new job if it is on schedule, not past the deadline, and not
//     blocked by the concurrency policy
//  7. Requeue when either seeing a running job (done automatically) or it is
//     time for the next scheduled run.
//
// ctx carries cancellation, deadlines and request-scoped values (such as the
// logger). Almost every call that does I/O takes it as the first argument so
// the work can be stopped if the caller gives up or time runs out.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/reconcile

// (r *CronJobReconciler) makes this a method of CronJobReconciler. The receiver r is a pointer to the reconciler, and the body uses it to reach the client (r.Get).
// ctx context.Context carries cancellation and deadlines. It's passed to every call that talks to the cluster, so the work can stop if time runs out or the operator shuts down.
// req ctrl.Request says which object to look at. It holds only a namespace and a name, nothing else.
// (ctrl.Result, error) is what the function returns, and it tells the controller what to do next. Two forms appear in this snippet:
// ctrl.Result{}, nil means "finished, don't run again unless something changes".
// ctrl.Result{}, err means "something failed, try again later with back-off".

func (r *CronJobReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx) // Getting a logger. This pulls a logger out of ctx

	// 1. Load the named CronJob.
	var cronJob batchv1.CronJob
	if err := r.Get(ctx, req.NamespacedName, &cronJob); err != nil {
		if apierrors.IsNotFound(err) {
			// If the custom resource is not found then it usually means that it was deleted or not created.
			// In this way, we will stop the reconciliation.
			log.Info("CronJob resource not found. Ignoring since object must be deleted")
			return ctrl.Result{}, nil
		}
		// Error reading the object - requeue the request.
		log.Error(err, "Failed to get CronJob")
		return ctrl.Result{}, err
	}

	// Initialize status conditions if not yet present.
	if len(cronJob.Status.Conditions) == 0 {
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    typeProgressingCronJob,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Starting reconciliation",
		})
		// it's updating the object.status we just modified above
		if err := r.Status().Update(ctx, &cronJob); err != nil {
			log.Error(err, "Failed to update CronJob status")
			return ctrl.Result{}, err
		}

		// Re-fetch so we continue with the latest copy of the object.
		if err := r.Get(ctx, req.NamespacedName, &cronJob); err != nil {
			log.Error(err, "Failed to re-fetch CronJob")
			return ctrl.Result{}, err
		}
	}

	// 2. List all active jobs, and update the status.
	// To fully update our status, we’ll need to list all child jobs in this namespace that belong to this CronJob. Similarly to Get, we can use the List method to list the child jobs. Notice that we use variadic options to set the namespace and field match (which is actually an index lookup that we set up below).
	var childJobs kbatch.JobList // This declares an empty variable that will hold a list of Jobs. JobList is Kubernetes' list type, and the Jobs end up in its Items field. "Child" means the Jobs this CronJob created.
	if err := r.List(ctx, &childJobs, client.InNamespace(req.Namespace), client.MatchingFields{jobOwnerKey: req.Name}); err != nil {
		log.Error(err, "unable to list child Jobs")

		if fetchErr := r.Get(ctx, req.NamespacedName, &cronJob); fetchErr != nil {
			log.Error(fetchErr, "Failed to re-fetch CronJob")
			return ctrl.Result{}, fetchErr
		}
		// Update status condition to reflect the error.
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    typeDegradedCronJob,
			Status:  metav1.ConditionTrue,
			Reason:  "ReconciliationError",
			Message: fmt.Sprintf("Failed to list child jobs: %v", err),
		})
		if statusErr := r.Status().Update(ctx, &cronJob); statusErr != nil {
			log.Error(statusErr, "Failed to update CronJob status")
		}
		return ctrl.Result{}, err
	}

	// find the active list of jobs
	var activeJobs []*kbatch.Job
	var successfulJobs []*kbatch.Job
	var failedJobs []*kbatch.Job
	var mostRecentTime *time.Time // find the last run so we can update the status

	isJobFinished := func(job *kbatch.Job) (bool, kbatch.JobConditionType) {
		for _, c := range job.Status.Conditions {
			if (c.Type == kbatch.JobComplete || c.Type == kbatch.JobFailed) && c.Status == corev1.ConditionTrue {
				return true, c.Type
			}
		}

		return false, ""
	}

	getScheduledTimeForJob := func(job *kbatch.Job) (*time.Time, error) {
		timeRaw := job.Annotations[scheduledTimeAnnotation]
		if len(timeRaw) == 0 {
			return nil, nil
		}
		//Convert the text in timeRaw into a Go time value using the RFC 3339 format.
		// timeParsed, err := time.Parse(time.RFC3339, "2026-12-05T10:05:00Z")
		timeParsed, err := time.Parse(time.RFC3339, timeRaw)
		if err != nil {
			return nil, err
		}
		return &timeParsed, nil
	}

	for i, job := range childJobs.Items {
		_, finishedType := isJobFinished(&job)
		switch finishedType {
		case "": // ongoing
			activeJobs = append(activeJobs, &childJobs.Items[i])
		case kbatch.JobFailed:
			failedJobs = append(failedJobs, &childJobs.Items[i])
		case kbatch.JobComplete:
			successfulJobs = append(successfulJobs, &childJobs.Items[i])
		}

		// We'll store the launch time in an annotation, so we'll reconstitute that from
		// the active jobs themselves.
		scheduledTimeForJob, err := getScheduledTimeForJob(&job)
		if err != nil { // Did reading this Job's time break?
			log.Error(err, "unable to parse schedule time for child job", "job", &job)
			continue // move to the next job
		}
		if scheduledTimeForJob != nil { //
			if mostRecentTime == nil || mostRecentTime.Before(*scheduledTimeForJob) {
				mostRecentTime = scheduledTimeForJob
			}
		}
	}

	if mostRecentTime != nil {
		cronJob.Status.LastScheduleTime = &metav1.Time{Time: *mostRecentTime}
	} else {
		cronJob.Status.LastScheduleTime = nil
	}
	cronJob.Status.Active = nil
	for _, activeJob := range activeJobs {
		jobRef, err := ref.GetReference(r.Scheme, activeJob)
		if err != nil {
			log.Error(err, "unable to make reference to active job", "job", activeJob)
			continue
		}
		cronJob.Status.Active = append(cronJob.Status.Active, *jobRef)
	}
	log.V(1).Info("job count", "active jobs", len(activeJobs), "successful jobs", len(successfulJobs), "failed jobs", len(failedJobs))

	// Check if CronJob is suspended.
	isSuspended := cronJob.Spec.Suspend != nil && *cronJob.Spec.Suspend

	// Update status conditions based on current state.
	// This block answers one question: "What is the health of my CronJob right now?"
	if isSuspended {
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    typeAvailableCronJob,
			Status:  metav1.ConditionFalse,
			Reason:  "Suspended",
			Message: "CronJob is suspended",
		})
	} else if len(failedJobs) > 0 {
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    typeDegradedCronJob,
			Status:  metav1.ConditionTrue,
			Reason:  "JobsFailed",
			Message: fmt.Sprintf("%d job(s) have failed", len(failedJobs)),
		})
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    typeAvailableCronJob,
			Status:  metav1.ConditionFalse,
			Reason:  "JobsFailed",
			Message: fmt.Sprintf("%d job(s) have failed", len(failedJobs)),
		})
	} else if len(activeJobs) > 0 {
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    typeProgressingCronJob,
			Status:  metav1.ConditionTrue,
			Reason:  "JobsActive",
			Message: fmt.Sprintf("%d job(s) are currently active", len(activeJobs)),
		})
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    typeAvailableCronJob,
			Status:  metav1.ConditionTrue,
			Reason:  "JobsActive",
			Message: fmt.Sprintf("CronJob is progressing with %d active job(s)", len(activeJobs)),
		})
	} else {
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    typeAvailableCronJob,
			Status:  metav1.ConditionTrue,
			Reason:  "AllJobsCompleted",
			Message: "All jobs have completed successfully",
		})
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    typeProgressingCronJob,
			Status:  metav1.ConditionFalse,
			Reason:  "NoJobsActive",
			Message: "No jobs are currently active",
		})
	}

	if err := r.Status().Update(ctx, &cronJob); err != nil {
		log.Error(err, "unable to update CronJob status")
		return ctrl.Result{}, err
	}

	// 3. Clean up old jobs according to the history limits.
	//
	// NB: deleting these are "best effort" -- if we fail on a particular one,
	// we won't requeue just to finish the deleting.
	if cronJob.Spec.FailedJobsHistoryLimit != nil {
		slices.SortStableFunc(failedJobs, func(a, b *kbatch.Job) int {
			aStartTime := a.Status.StartTime
			bStartTime := b.Status.StartTime
			switch {
			case aStartTime == nil && bStartTime == nil:
				return 0
			case aStartTime == nil:
				return -1
			case bStartTime == nil:
				return 1
			case aStartTime.Before(bStartTime):
				return -1
			case bStartTime.Before(aStartTime):
				return 1
			default:
				return 0
			}
		})
		for i, job := range failedJobs {
			if int32(i) >= int32(len(failedJobs))-*cronJob.Spec.FailedJobsHistoryLimit {
				break
			}
			if err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
				log.Error(err, "unable to delete old failed job", "job", job)
			} else {
				log.V(1).Info("deleted old failed job", "job", job)
			}
		}
	}

	if cronJob.Spec.SuccessfulJobsHistoryLimit != nil {
		slices.SortStableFunc(successfulJobs, func(a, b *kbatch.Job) int {
			aStartTime := a.Status.StartTime
			bStartTime := b.Status.StartTime
			switch {
			case aStartTime == nil && bStartTime == nil:
				return 0
			case aStartTime == nil:
				return -1
			case bStartTime == nil:
				return 1
			case aStartTime.Before(bStartTime):
				return -1
			case bStartTime.Before(aStartTime):
				return 1
			default:
				return 0
			}
		})
		for i, job := range successfulJobs {
			if int32(i) >= int32(len(successfulJobs))-*cronJob.Spec.SuccessfulJobsHistoryLimit {
				break
			}
			if err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
				log.Error(err, "unable to delete old successful job", "job", job)
			} else {
				log.V(1).Info("deleted old successful job", "job", job)
			}
		}
	}

	// 4. Check if suspended.
	if isSuspended {
		log.V(1).Info("cronjob suspended, skipping")
		return ctrl.Result{}, nil
	}

	// 5. Get the next scheduled run.
	getNextSchedule := func(cronJob *batchv1.CronJob, now time.Time) (lastMissed time.Time, next time.Time, err error) {
		sched, err := cron.ParseStandard(cronJob.Spec.Schedule)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("unparseable schedule %q: %w", cronJob.Spec.Schedule, err)
		}

		// for optimization purposes, cheat a bit and start from our last observed run time
		// we could reconstitute this here, but there's not much point, since we've
		// just updated it.
		var earliestTime time.Time
		if cronJob.Status.LastScheduleTime != nil {
			earliestTime = cronJob.Status.LastScheduleTime.Time
		} else {
			earliestTime = cronJob.CreationTimestamp.Time
		}
		if cronJob.Spec.StartingDeadlineSeconds != nil {
			// controller is not going to schedule anything below this point
			schedulingDeadline := now.Add(-time.Second * time.Duration(*cronJob.Spec.StartingDeadlineSeconds))

			if schedulingDeadline.After(earliestTime) {
				earliestTime = schedulingDeadline
			}
		}
		if earliestTime.After(now) {
			return time.Time{}, sched.Next(now), nil
		}

		starts := 0
		for t := sched.Next(earliestTime); !t.After(now); t = sched.Next(t) {
			lastMissed = t
			// An object might miss several starts. For example, if
			// controller gets wedged on Friday at 5:01pm when everyone has
			// gone home, and someone comes in on Tuesday AM and discovers
			// the problem and restarts the controller, then all the hourly
			// jobs, more than 80 of them for one hourly scheduledJob, should
			// all start running with no further intervention (if the scheduledJob
			// allows concurrency and late starts).
			//
			// However, if there is a bug somewhere, or incorrect clock
			// on controller's server or apiservers (for setting creationTimestamp)
			// then there could be so many missed start times (it could be off
			// by decades or more), that it would eat up all the CPU and memory
			// of this controller. In that case, we want to not try to list
			// all the missed start times.
			starts++
			if starts > 100 {
				// We can't get the most recent times so just return an empty slice
				return time.Time{}, time.Time{}, fmt.Errorf("Too many missed start times (> 100). Set or decrease .spec.startingDeadlineSeconds or check clock skew.") //nolint:staticcheck
			}
		}
		return lastMissed, sched.Next(now), nil
	}

	// figure out the next times that we need to create
	// jobs at (or anything we missed).
	missedRun, nextRun, err := getNextSchedule(&cronJob, r.Now())
	if err != nil {
		log.Error(err, "unable to figure out CronJob schedule")
		if fetchErr := r.Get(ctx, req.NamespacedName, &cronJob); fetchErr != nil {
			log.Error(fetchErr, "Failed to re-fetch CronJob")
			return ctrl.Result{}, fetchErr
		}
		// Update status condition to reflect the schedule error.
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    typeDegradedCronJob,
			Status:  metav1.ConditionTrue,
			Reason:  "InvalidSchedule",
			Message: fmt.Sprintf("Failed to parse schedule: %v", err),
		})
		if statusErr := r.Status().Update(ctx, &cronJob); statusErr != nil {
			log.Error(statusErr, "Failed to update CronJob status")
		}
		// we don't really care about requeuing until we get an update that
		// fixes the schedule, so don't return an error
		return ctrl.Result{}, nil
	}

	scheduledResult := ctrl.Result{RequeueAfter: nextRun.Sub(r.Now())}
	log = log.WithValues("now", r.Now(), "next run", nextRun)

	// 6. Run a new job if it is on schedule, not past the deadline, and not
	// blocked by the concurrency policy.
	if missedRun.IsZero() {
		log.V(1).Info("no upcoming scheduled times, sleeping until next")
		return scheduledResult, nil
	}

	// make sure we're not too late to start the run
	log = log.WithValues("current run", missedRun)
	tooLate := false
	if cronJob.Spec.StartingDeadlineSeconds != nil {
		tooLate = missedRun.Add(time.Duration(*cronJob.Spec.StartingDeadlineSeconds) * time.Second).Before(r.Now())
	}
	if tooLate {
		log.V(1).Info("missed starting deadline for last run, sleeping till next")
		if fetchErr := r.Get(ctx, req.NamespacedName, &cronJob); fetchErr != nil {
			log.Error(fetchErr, "Failed to re-fetch CronJob")
			return ctrl.Result{}, fetchErr
		}
		// Update status condition to reflect missed deadline.
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    typeDegradedCronJob,
			Status:  metav1.ConditionTrue,
			Reason:  "MissedSchedule",
			Message: fmt.Sprintf("Missed starting deadline for run at %v", missedRun),
		})
		if statusErr := r.Status().Update(ctx, &cronJob); statusErr != nil {
			log.Error(statusErr, "Failed to update CronJob status")
		}
		return scheduledResult, nil
	}

	// figure out how to run this job -- concurrency policy might forbid us from running
	// multiple at the same time...
	if cronJob.Spec.ConcurrencyPolicy == batchv1.ForbidConcurrent && len(activeJobs) > 0 {
		log.V(1).Info("concurrency policy blocks concurrent runs, skipping", "num active", len(activeJobs))
		return scheduledResult, nil
	}

	// ...or instruct us to replace existing ones...
	if cronJob.Spec.ConcurrencyPolicy == batchv1.ReplaceConcurrent {
		for _, activeJob := range activeJobs {
			// we don't care if the job was already deleted
			if err := r.Delete(ctx, activeJob, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
				log.Error(err, "unable to delete active job", "job", activeJob)
				return ctrl.Result{}, err
			}
		}
	}

	constructJobForCronJob := func(cronJob *batchv1.CronJob, scheduledTime time.Time) (*kbatch.Job, error) {
		// We want job names for a given nominal start time to have a deterministic name to avoid the same job being created twice
		name := fmt.Sprintf("%s-%d", cronJob.Name, scheduledTime.Unix())

		job := &kbatch.Job{
			ObjectMeta: metav1.ObjectMeta{
				Labels:      make(map[string]string),
				Annotations: make(map[string]string),
				Name:        name,
				Namespace:   cronJob.Namespace,
			},
			Spec: *cronJob.Spec.JobTemplate.Spec.DeepCopy(),
		}
		maps.Copy(job.Annotations, cronJob.Spec.JobTemplate.Annotations)
		job.Annotations[scheduledTimeAnnotation] = scheduledTime.Format(time.RFC3339)
		maps.Copy(job.Labels, cronJob.Spec.JobTemplate.Labels)
		if err := ctrl.SetControllerReference(cronJob, job, r.Scheme); err != nil {
			return nil, err
		}

		return job, nil
	}

	// actually make the job...
	job, err := constructJobForCronJob(&cronJob, missedRun)
	if err != nil {
		log.Error(err, "unable to construct job from template")
		// don't retry immediately; this failure occurred while constructing the Job.
		// we'll reconcile again at the next scheduled run, and updates to the CronJob
		// can also trigger reconciliation sooner
		return scheduledResult, nil
	}

	// ...and create it on the cluster
	if err := r.Create(ctx, job); err != nil {
		log.Error(err, "unable to create Job for CronJob", "job", job)
		if fetchErr := r.Get(ctx, req.NamespacedName, &cronJob); fetchErr != nil {
			log.Error(fetchErr, "Failed to re-fetch CronJob")
			return ctrl.Result{}, fetchErr
		}
		// Update status condition to reflect the error.
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    typeDegradedCronJob,
			Status:  metav1.ConditionTrue,
			Reason:  "JobCreationFailed",
			Message: fmt.Sprintf("Failed to create job: %v", err),
		})
		if statusErr := r.Status().Update(ctx, &cronJob); statusErr != nil {
			log.Error(statusErr, "Failed to update CronJob status")
		}
		return ctrl.Result{}, err
	}

	log.V(1).Info("created Job for CronJob run", "job", job)

	if fetchErr := r.Get(ctx, req.NamespacedName, &cronJob); fetchErr != nil {
		log.Error(fetchErr, "Failed to re-fetch CronJob")
		return ctrl.Result{}, fetchErr
	}
	// Update status condition to reflect successful job creation.
	meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
		Type:    typeProgressingCronJob,
		Status:  metav1.ConditionTrue,
		Reason:  "JobCreated",
		Message: fmt.Sprintf("Created job %s", job.Name),
	})
	if statusErr := r.Status().Update(ctx, &cronJob); statusErr != nil {
		log.Error(statusErr, "Failed to update CronJob status")
	}

	// 7. We'll requeue once we see the running job, and update our status.
	return scheduledResult, nil
}

var (
	jobOwnerKey = ".metadata.controller"
	apiGVStr    = batchv1.GroupVersion.String()
)

// SetupWithManager sets up the controller with the Manager.
// Finally, we add this reconciler to the manager, so that it gets started when the manager is started.
func (r *CronJobReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// set up a real clock, since we're not in a test
	if r.Clock == nil {
		r.Clock = realClock{}
	}

	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &kbatch.Job{}, jobOwnerKey, func(rawObj client.Object) []string {
		// grab the job object, extract the owner...
		job := rawObj.(*kbatch.Job)
		owner := metav1.GetControllerOf(job)
		if owner == nil {
			return nil
		}
		// ...make sure it's a CronJob...
		if owner.APIVersion != apiGVStr || owner.Kind != "CronJob" {
			return nil
		}

		// ...and if so, return it
		return []string{owner.Name}
	}); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&batchv1.CronJob{}).
		Owns(&kbatch.Job{}).
		Named("cronjob").
		Complete(r)
}

// In Kubebuilder, r.Get() is a method inherited from the controller-runtime
// client interface that retrieves a single Kubernetes resource by its name and
// namespace. It is typically the very first call inside a controller's
// Reconcile loop to fetch the current state of the object being reconciled

// When the WATCH stream receives your CronJob update from the API server, the Informer splits the flow into two tracks:
// • Track 1 (Data Storage): The Informer writes the full CronJob object into the Local Cache (an in-memory key-value map). It stays sitting right there.
// • Track 2 (Notification Signal): Simultaneously, the Informer fires an event to the Predicate.
// 	1. The Predicate checks the event and says "Yes, reconcile this."
// 	2. The Event Handler throws away the full CronJob object and drops only the string "default/my-cronjob" into the Workqueue.

// Where r.Get() Connects

// When the worker pops "default/my-cronjob" off the Workqueue (end of Track 2),
// it hands that name to your Reconcile function. Your Reconcile function then calls
// r.Get(), which walks straight over to the Local Cache (Track 1) and grabs the full
// CronJob object using that name.

// imp:-

// 1. Watch & Cache: kubectl apply updates the API Server, which streams
// the change to the Informer to update the Local Cache and push only the
// Namespace/Name key (after passing Predicates) into the Workqueue.

// 2. Worker & Read: A hidden controller-runtime worker pops the key from
// the Workqueue and triggers Reconcile(), which calls r.Get() to read the
// entire latest state (not a diff) from the Local Cache.

// 3. Write Loop: Write methods (r.Create, r.Update, r.Patch, r.Delete)
// bypass the cache and send requests directly to the API Server, which
// then updates the cache asynchronously via the Watch stream.

// 4. Level-Triggered Retries: If Reconcile() fails and requeues, the key
// returns to the Workqueue and r.Get() simply fetches the freshest state
// from the Local Cache again to compare desired vs. actual cluster state.

// line 169-175:-

// The user doesn't write those fields. Type, status, reason and message belong to the status section, and status is written
// by the controller, not by the user. So the controller isn't filling anything in on their behalf.
// It's writing its own report.

// What the user actually submits

// A user writes only the spec, which says what they want:

// yaml
// apiVersion: batch.tutorial.kubebuilder.io/v1
// kind: CronJob
// metadata:
//   name: hello
// spec:                        # the user's part: what they want
//   schedule: "*/1 * * * *"
//   jobTemplate:
//     ...

// There is no status: section, so there is no type, status, reason or message anywhere in their file.

// What the controller adds

// After the controller runs, the same object in the cluster looks like this:

// yaml
// spec:                        # written by the user
//   schedule: "*/1 * * * *"
//   ...
// status:                      # written by the controller
//   conditions:
//   - type: Progressing
//     status: Unknown
//     reason: Reconciling
//     message: Starting reconciliation

// That is the split we covered earlier: spec is what you want, and status is what the controller reports back.

// Why a user couldn't fill it in anyway

// Even if a user did put a status: section in their YAML, it would be ignored. Because your
// type has the status subresource enabled (the +kubebuilder:subresource:status marker),
// the API server drops any status content sent through a normal create or apply.
// Status can be changed only through the separate status endpoint, which is exactly
// what r.Status().Update(...) uses. Users normally don't have permission for that endpoint at all.

// That separation is deliberate, for two reasons:

// Honesty. Status must reflect what the controller actually observed. If users could edit it, they could write "Available: True" while everything is broken.
// No overwriting. Users own spec and the controller owns status, so neither can accidentally overwrite the other's work.

// Line 176 :-

// what is r.Status().Update()

// r.Status().Update() is a method in the Kubernetes controller-runtime (Go) library used to
// update only the .status subresource of a Kubernetes custom resource. You cannot just use r.Update()
// because Kubernetes separates a resource's desired state (spec) from its observed state (status),
// and standard updates ignore changes to status.

// How Kubernetes Separates spec and status

// In Kubernetes, custom resources are typically split into two main sections:
// • spec (Specification): The desired state defined by the user (e.g., "I want 3 replicas").
// • status (Status): The current, observed state reported by the controller (e.g.,
// "Currently 2 replicas are ready").

// When you enable the /status subresource in your CustomResourceDefinition (CRD)
// (usually via the +kubebuilder:subresource:status marker in Kubebuilder or Operator SDK),
// Kubernetes splits the API into two distinct endpoints:
// 1. /apis/.../myresources/my-instance (handles metadata and spec)
// 2. /apis/.../myresources/my-instance/status (handles only status)

// Why r.Update() Fails to Update Status

// • r.Update(ctx, obj) sends an HTTP PUT request to the main resource endpoint.
// Because the /status subresource is enabled, the Kubernetes API server explicitly
// ignores any modifications you made to obj.Status during this call.

// The line just above this (meta.SetStatusCondition) changed only your local cronJob variable, which lives in the program's memory. If the function ended there, the change would vanish. r.Status().Update(...) is what actually sends it to the cluster.

// r.Status() selects the status part of the object, so this call writes only the status section.
// Update(ctx, &cronJob) sends the whole object, passed by address, and the API server stores the status part.
// if err := ...; err != nil runs the call and checks the result in one line. If the save worked, err is nil and the block is skipped.

// If the save fails (the API server is busy, the network drops), the code writes an error log and returns the error. Returning an error makes the controller put this object back in the queue and try again after a short wait.

// Line 182-187

// Part 2: reload the object

// if err := r.Get(ctx, req.NamespacedName, &cronJob); err != nil {
//     log.Error(err, "Failed to re-fetch CronJob")
//     return ctrl.Result{}, err
// }

// This is the same Get as at the top of Reconcile. It reads the CronJob again and overwrites
// your cronJob variable with the latest copy.

// Why reload? Every object in the cluster has a hidden version number (resourceVersion).
// Each time something changes the object, the number changes. When you write,
// the API server checks that you're working from the latest version, and
// if someone changed the object after you read it, it rejects your write with a conflict error.

// The status save in Part 1 just changed the object,
// so the controller refreshes its copy before it carries on
// and makes more changes later in the function. It's like saving a
// shared document and then reopening it, so your next edits start from the newest version.

// If the reload fails, the code logs the error and returns it, so it gets retried like any other failure.

// One honest note

// This reload is a safety habit, not a strict necessity.
// Update already refreshes your variable with the server's response,
// and r.Get reads from the cache, which may not have caught up yet,
// so it can even return a slightly older copy. If that causes a conflict later,
// the controller simply retries and succeeds. Removing the reload wouldn't break anything.

// The flow in one picture
// cronJob (in memory) gets a new condition
//         │
//         ▼
// r.Status().Update  →  sent to the API server  →  saved in the cluster
//         │
//         ▼
// r.Get  →  reload cronJob  →  continue with the latest copy

// Line 191-210

// DRY RUN NOTES: LISTING CHILD JOBS
// =================================

// SETUP (OBJECTS IN THE CLUSTER)
// -----------------------------

// +-------------+---------+-----------+---------------------------------+
// | Object      | Kind    | Namespace | Owner                           |
// +-------------+---------+-----------+---------------------------------+
// | hello       | CronJob | default   | none (the one being reconciled) |
// | hello-1001  | Job     | default   | CronJob hello                   |
// | hello-1002  | Job     | default   | CronJob hello                   |
// | report-2001 | Job     | default   | CronJob report                  |
// | hello-3001  | Job     | prod      | CronJob hello                   |
// +-------------+---------+-----------+---------------------------------+

// Reconcile is called with:

//     req.Namespace = "default"
//     req.Name      = "hello"

// THE CODE BEING TRACED
// ---------------------

//     var childJobs kbatch.JobList
//     if err := r.List(ctx, &childJobs,
//         client.InNamespace(req.Namespace),
//         client.MatchingFields{jobOwnerKey: req.Name}); err != nil {
//         // failure block
//     }

// - var childJobs creates an empty box (Items = []).
// - r.List fills the box using two filters: namespace and owner.
// - The if is true only when err != nil, meaning the call itself failed.

// HOW THE FILTERS PICK JOBS
// -------------------------

// +-------------+-------------------+-----------------+-----------+
// | Job         | In default?       | Owned by hello? | Included? |
// +-------------+-------------------+-----------------+-----------+
// | hello-1001  | yes               | yes             | yes       |
// | hello-1002  | yes               | yes             | yes       |
// | report-2001 | yes               | no              | no        |
// | hello-3001  | no (it's in prod) | yes             | no        |
// +-------------+-------------------+-----------------+-----------+

// SCENARIO 1: LIST WORKS, 2 JOBS FOUND
// ------------------------------------

// - childJobs.Items = [hello-1001, hello-1002]
// - err = nil
// - err != nil is false, so the if block is skipped.
// - The code continues to the loop that sorts the Jobs.

// SCENARIO 2: LIST WORKS, 0 JOBS FOUND (NEW CRONJOB)
// --------------------------------------------------

// - childJobs.Items = []
// - err = nil
// - The if is false again, so the block is skipped.
// - An empty list is not an error. The controller carries on and treats
//   the CronJob as healthy.

// SCENARIO 3: THE LIST ITSELF FAILS
// ---------------------------------

// Example cause: the index jobOwnerKey was never registered in
// SetupWithManager.

// - err = "index with name field:.metadata.controller does not exist"
// - err != nil is true, so the block runs:

// +------+------------------------------+--------------------------------------+
// | Step | Line                         | What happens                         |
// +------+------------------------------+--------------------------------------+
// | 1    | log.Error(err, ...)          | Writes an error line to the          |
// |      |                              | operator's logs. The cluster is      |
// |      |                              | unchanged.                           |
// +------+------------------------------+--------------------------------------+
// | 2    | r.Get(...)                   | Reloads the CronJob from the cache.  |
// |      |                              | If this fails, it returns fetchErr   |
// |      |                              | immediately and skips steps 3 to 5. |
// +------+------------------------------+--------------------------------------+
// | 3    | meta.SetStatusCondition(...) | Adds Degraded = True with the error  |
// |      |                              | text. Only the local variable        |
// |      |                              | changes.                             |
// +------+------------------------------+--------------------------------------+
// | 4    | r.Status().Update(...)       | Saves the condition to the cluster.  |
// |      |                              | If this fails, it is only logged.    |
// +------+------------------------------+--------------------------------------+
// | 5    | return ctrl.Result{}, err    | Ends Reconcile with the original     |
// |      |                              | list error, so the controller        |
// |      |                              | retries.                             |
// +------+------------------------------+--------------------------------------+

// Result in the cluster:

//     status:
//       conditions:
//       - type: Degraded
//         status: "True"
//         reason: ReconciliationError
//         message: 'Failed to list child jobs: index ... does not exist'

// The controller then puts default/hello back in the work queue and tries
// again after a short delay.

// IF A STEP INSIDE THE FAILURE BLOCK ALSO FAILS
// ---------------------------------------------

// +------------------------------+--------------------------------------------+
// | What fails                   | What the code does                         |
// +------------------------------+--------------------------------------------+
// | Step 2 (r.Get)               | Logs it and returns fetchErr right away    |
// | Step 4 (r.Status().Update)   | Only logs it, then returns the original    |
// |                              | list error                                 |
// +------------------------------+--------------------------------------------+

// SIDE-BY-SIDE SUMMARY
// --------------------

// +-----------------------+--------+----------+----------+----------------------+
// |                       | Items  | err      | if runs? | Result               |
// +-----------------------+--------+----------+----------+----------------------+
// | 1. List works, 2 Jobs | 2 Jobs | nil      | No       | Continue to sorting  |
// | 2. List works, 0 Jobs | empty  | nil      | No       | Continue (healthy)   |
// | 3. List breaks        | empty  | an error | Yes      | Record Degraded,     |
// |                       |        |          |          | save, return error   |
// +-----------------------+--------+----------+----------+----------------------+

// KEY TAKEAWAYS
// -------------

// - The if asks "did the call break?" and not "were Jobs found?".
// - Scenarios 1 and 2 behave the same, even though one has Jobs and one
//   has none.
// - Setting a condition changes only memory. r.Status().Update is what
//   saves it to the cluster.
// - Returning an error means the controller retries with back-off.
// - The child Jobs are separate objects found through owner references.
//   They are not stored "inside" the CronJob.

// +--------------------------------------------------------------------------+
// | Do you set up the manager manually, or does Kubebuilder handle it?         |
// +--------------------------------------------------------------------------+

// It's split. Kubebuilder does the generic wiring, and you add the parts
// specific to your controller.

// +--------------------------------------------------------------------------+--------------------------------------------------+
// | Part                                                                     | Who does it                                      |
// +--------------------------------------------------------------------------+--------------------------------------------------+
// | Creating the manager, cache, client, leader election (cmd/main.go)       | Kubebuilder (init)                               |
// | Registering your own type in the scheme                                  | Kubebuilder (create api adds it to main.go)      |
// | Built-in types like Job in the scheme                                    | Already included by the default setup in main.go |
// | Creating the reconciler and calling SetupWithManager(mgr) in main.go     | Kubebuilder (create api)                         |
// | The skeleton SetupWithManager with For(&CronJob{})                       | Kubebuilder                                      |
// | RBAC markers for your own kind                                           | Kubebuilder                                      |
// | Owns(&kbatch.Job{})                                                      | You                                              |
// | The field index (IndexField for jobOwnerKey)                             | You                                              |
// | RBAC markers for Jobs                                                    | You                                              |
// | The Reconcile logic                                                      | You                                              |
// +--------------------------------------------------------------------------+--------------------------------------------------+

// // What is this index about?

// // The reconciler fetches all jobs owned by the cronjob for the status. As our number of cronjobs increases,
// // looking these up can become quite slow as we have to filter through all of them. For a more efficient lookup,
// // these jobs will be indexed locally on the controller's name. A jobOwnerKey field is added to the cached job objects.
// // This key references the owning controller and functions as the index. Later in this document we will configure the
// // manager to actually index this field.

// Line 212 -226

// Why this function exists

// The CronJob controller needs to sort every child Job into running, succeeded or failed.
// A Job has no simple field like finished: true, so Kubernetes' own Job controller
// records progress in a list of conditions in the Job's status. This function reads
// that list and answers "is this Job done, and how did it end?"

// Here is what a Job's status looks like in each state:

// yaml
// # Running: no Complete or Failed condition yet
// status:
//   active: 1

// # Finished successfully
// status:
//   conditions:
//   - type: Complete
//     status: "True"

// # Finished with failure
// status:
//   conditions:
//   - type: Failed
//     status: "True"
// What the loop does

// for _, c := range job.Status.Conditions {

// This goes through the Job's conditions one by one. c is the current condition, and _ means "I don't need the index number".

// What c.Type == kbatch.JobComplete || c.Type == kbatch.JobFailed means
// c.Type is the condition's type, a text value such as "Complete".
// kbatch.JobComplete and kbatch.JobFailed are constants defined in Kubernetes' own package k8s.io/api/batch/v1, which this file imports under the name kbatch. Their values are the strings "Complete" and "Failed".
// || means or.

// So the whole expression reads: "is this condition's type Complete, or is it Failed?" Those are the only two types that mean a Job has finished.

// The check is needed because a Job can carry other condition types that don't mean it's finished (for example Suspended). Using the constants instead of typing "Complete" by hand means a misspelling fails at compile time.

// Where corev1.ConditionTrue comes from

// Look at the import list at the top of your file:

// corev1 "k8s.io/api/core/v1"

// That line imports Kubernetes' core package under the short name corev1.
// This is the only place in the code that uses it.
// The package defines a text type called ConditionStatus with three constants:

// Constant					Value
// corev1.ConditionTrue		"True"
// corev1.ConditionFalse	"False"
// corev1.ConditionUnknown	"Unknown"

// A Job's condition uses this type for its Status field,
// which is why the constant comes from corev1 and not from kbatch.

// You may also have seen metav1.ConditionTrue earlier,
// when the controller wrote conditions on the CronJob.
// That is a similar-looking constant from a different package,
// because the CronJob's own conditions use a different type.
// The idea is the same, but each type must be compared with its own package's constants.

// Why both checks are needed

// (c.Type == kbatch.JobComplete || c.Type == kbatch.JobFailed) && c.Status == corev1.ConditionTrue

// This reads as "(Complete or Failed) and True". The parentheses make the || check happen first, and then && requires the status as well.

// The type says which kind of condition it is.
// The status says whether that condition is actually in effect.

// A condition can be present with the status False or Unknown, which means
// "this did not happen (yet)". Only True means the Job really finished that way.

// What the function returns

// return true, c.Type    // found one: finished, and here's how
// ...
// return false, ""       // loop ended with no match: still running

// The caller uses it like this:

// _, finishedType := isJobFinished(&job)
// switch finishedType {
// case "":                  // nothing found, so the Job is still running
//     activeJobs = append(activeJobs, ...)
// case kbatch.JobFailed:
//     failedJobs = append(failedJobs, ...)
// case kbatch.JobComplete:
//     successfulJobs = append(successfulJobs, ...)
// }

// The caller ignores the first value (_) and uses only the type. An empty string means "still running", and that is how the Jobs get sorted into the three lists you saw declared.

// This function reads one piece of text from a Job and turns it into a real time value. The text is a timestamp saying "this Job was created for the run scheduled at this time".

// Line 228 - 240

// Purpose: Read the scheduled time recorded on one child Job and convert it from text into a Go time.Time value.

// 1. getScheduledTimeForJob := func(job *kbatch.Job) (*time.Time, error) defines a helper function. It takes a pointer to one Kubernetes Job and returns two values: a pointer to the scheduled time and an error. The pointer can be nil when there’s no time to return.
// 2. timeRaw := job.Annotations[scheduledTimeAnnotation] reads the annotation using scheduledTimeAnnotation as the key. timeRaw holds the text found there, for example "2026-12-05T10:05:00Z".
// 3. if len(timeRaw) == 0 { return nil, nil } handles a missing or empty annotation. The first nil means “no scheduled time recorded.” The second means “no error.”
// 4. timeParsed, err := time.Parse(time.RFC3339, timeRaw) converts the text into a Go time value. time.Parse is the function, time.RFC3339 is the expected format, and timeRaw is the text to convert.
// 5. if err != nil { return nil, err } handles invalid text. For example, "10:05" is too short for this format. The function returns no time and passes the parsing error to the caller.
// 6. return &timeParsed, nil handles success. &timeParsed is a pointer to the parsed time, and nil means no error occurred.

// Assuming scheduledTimeAnnotation is set to "batch.tutorial.kubebuilder.io/scheduled-at", a child Job for the 10:05 run could look like this:

// apiVersion: batch/v1
// kind: Job
// metadata:
//   name: backup-1005
//   annotations:
//     batch.tutorial.kubebuilder.io/scheduled-at: "2026-12-05T10:05:00Z"
// spec:
//   template:
//     spec:
//       restartPolicy: Never
//       containers:
//         - name: backup
//           image: busybox
//           command: ["echo", "Running the scheduled backup"]

// Line 242-265

// Classifying child Jobs and finding the most recent schedule time
// 1. What this code does

// The CronJob controller loops over all child Jobs it owns and does two independent things:

// Classifies each Job as active, failed, or successful.
// Finds the latest scheduled time across all Jobs (mostRecentTime).

// . Part A: Classification (the switch)

// finishedType				Meaning			Goes into

// ""							still running	activeJobs
// JobFailed					failed			failedJobs
// JobComplete					succeeded		successfulJobs

// &childJobs.Items[i] is used instead of &job because job is a copy of the loop variable. Indexing into the slice gives a pointer to the real element.
// Classification happens before the time logic, so a Job is classified even if its time annotation is bad.

// Part B: Finding the most recent time
// Step 1: Read the time

// scheduledTimeForJob, err := getScheduledTimeForJob(&job)

// Returns two things:

// Variable						Type					What nil means
// err								error					no error, everything fine
// scheduledTimeForJob				*time.Time				no time found (annotation missing)

// Important: nil has no built-in meaning of success or failure. It depends on the variable's type. "nil means success" applies only to error variables.

// Step 2: Handle errors

// if err != nil { log...; continue }

// The annotation exists but is malformed. Log it and skip this Job's time logic.

// Step 3: Check that a time exists

// if scheduledTimeForJob != nil
// != nil is true: the Job has a schedule time, so go inside.
// != nil is false: no annotation (e.g. Job created manually), so skip.

// This has nothing to do with whether the Job succeeded or failed.

// Step 4: Running maximum

// if mostRecentTime == nil || mostRecentTime.Before(*scheduledTimeForJob) {
//     mostRecentTime = scheduledTimeForJob
// }

// Here is a dry run of the whole loop with 5 made-up child jobs.

// Input

// i	Job			State			Schedule annotation
// 0	A			Complete		10:00
// 1	B			Running			12:00
// 2	C			Failed			missing
// 3	D			Complete		malformed (can't parse)
// 4	E			Complete		11:00

// Starting state

// activeJobs = []
// failedJobs = []
// successfulJobs = []
// mostRecentTime = nil
// Iteration by iteration

// i=0, Job A

// isJobFinished returns JobComplete, so successfulJobs = [A]
// getScheduledTimeForJob returns 10:00 with err = nil
// scheduledTimeForJob != nil is true
// mostRecentTime == nil is true, so mostRecentTime = 10:00

// i=1, Job B

// Not finished, so finishedType == "" and activeJobs = [B]
// Scheduled time is 12:00
// mostRecentTime == nil is false, but 10:00.Before(12:00) is true
// mostRecentTime = 12:00

// i=2, Job C

// JobFailed, so failedJobs = [C]
// The annotation is missing, so the helper returns nil, nil (no error)
// err != nil is false, so no continue
// scheduledTimeForJob != nil is false, so the whole if block is skipped
// mostRecentTime stays 12:00

// i=3, Job D

// JobComplete, so successfulJobs = [A, D]
// The parse fails, so err != nil is true
// The loop logs the error and hits continue
// The time logic never runs, and mostRecentTime stays 12:00

// i=4, Job E

// JobComplete, so successfulJobs = [A, D, E]
// Scheduled time is 11:00
// mostRecentTime == nil is false, and 12:00.Before(11:00) is false
// The condition fails, so nothing changes
// Final state
// activeJobs     = [B]
// failedJobs     = [C]
// successfulJobs = [A, D, E]
// mostRecentTime = 12:00

// 12:00.Before(11:00) is false. You're mixing up two different meanings of "before".

// What Before checks

// a.Before(b) asks: "is time a earlier on the clock than time b?"

// It looks only at the clock values, not at which job was processed first in the loop.

// 10:00.Before(12:00) is true, because 10:00 is earlier than 12:00
// 12:00.Before(11:00) is false, because 12:00 is later than 11:00, not earlier

// Let me try a simpler way, with a real-life analogy.

// Analogy: a diary of your gym visits

// Imagine you go to the gym on some days, and each visit is written on a sticky note:

// Note 1: Monday
// Note 2: Wednesday
// Note 3: Tuesday

// Someone asks: "When was the last time you went to the gym?"

// You look through all the notes and find the latest day: Wednesday. That answer is mostRecentTime.

// In your code:

// sticky notes = the child Jobs
// the day written on each note = the scheduled time annotation
// "latest day among all notes" = mostRecentTime
// Why the controller asks this question

// The CronJob controller has one main duty: create a new Job when it's time.

// To know whether it's time, it needs to know:

// "When did I last create a Job?"

// Say the CronJob runs every hour:

// Last Job was created at 12:00 (this is mostRecentTime)
// So the next one is due at 13:00
// Current time is 13:05, so 13:00 has passed and a new Job must be created

// If the controller didn't know the last time was 12:00, it couldn't tell whether 13:00 is due or already done.

// Line 267 - 281

// Rebuilding Status.Active, now that you know the pieces
// =====================================================

// This snippet rebuilds the CronJob's list of running Jobs from scratch, using
// the fresh activeJobs list from your earlier loop.

// Two lists, don't mix them up
// ----------------------------

// Name                   What it is                                      Lives
// ---------------------  ----------------------------------------------  ------------------------------------
// activeJobs             full Job objects, collected by the earlier loop  local variable, this reconcile only
// cronJob.Status.Active  list of ID cards (corev1.ObjectReference)       CronJob status, saved in the cluster

// Line by line
// ------------

// go
//     cronJob.Status.Active = nil

// Erase the old list that was loaded from the cluster. It's stale (from the
// last reconcile), so we rebuild it fresh and avoid finished Jobs lingering
// or duplicates.

// go
//     for _, activeJob := range activeJobs {

// Go through each running Job. _ ignores the index because we don't need it.

// go
//     jobRef, err := ref.GetReference(r.Scheme, activeJob)

// Build the ID card for this Job.

// - name, namespace and uid come from the Job itself.
// - kind: Job and apiVersion: batch/v1 come from the Scheme, which has the
//   built-in Job registered via clientgoscheme.AddToScheme in main.go.

// go
//     if err != nil {
//         log.Error(err, "unable to make reference to active job", "job", activeJob)
//         continue
//     }

// If the card can't be built (for example, the type isn't in the Scheme),
// log it and skip this Job. One bad Job shouldn't stop the rest.

// go
//     cronJob.Status.Active = append(cronJob.Status.Active, *jobRef)

// Add the card to the status list. jobRef is a pointer and Active holds values,
// so *jobRef dereferences it first.

// go
//     log.V(1).Info("job count", "active jobs", len(activeJobs), "successful jobs", len(successfulJobs), "failed jobs", len(failedJobs))

// A debug log with the three counts. V(1) means it only prints when debug
// logging is on. It counts the local lists, not Status.Active.

// Gym analogy
// -----------

// Yesterday's wall chart says "visits in progress: [B, F]". Today your scratch
// paper says [F, G]. You erase the chart, then copy an ID card for each item
// on the scratch paper. If a note is unreadable, you skip it and write down
// the problem. At the end you jot "2 in progress, 4 done, 1 failed" in your
// diary.

// Quick dry run
// -------------

// Old Status.Active = [ref(B), ref(F)], and now activeJobs = [F, G].

// Step               Status.Active
// -----------------  ----------------
// after = nil        []
// job F, card built  [ref(F)]
// job G, card built  [ref(F), ref(G)]

// B is gone because it finished, and F appears once, not twice.

// Remember
// --------

// This only changes the in-memory CronJob object. A later
// r.Status().Update(ctx, &cronJob) is what actually saves it to the cluster.

// apiVersion: batch.tutorial.kubebuilder.io/v1   # from TypeMeta (group/version)
// kind: CronJob                                  # from TypeMeta
// metadata:                                      # from ObjectMeta
//   name: busybox-cronjob
//   namespace: default
// spec:                                          # CronJobSpec
//   schedule: "*/1 * * * *"                      # Schedule
//   startingDeadlineSeconds: 60                  # StartingDeadlineSeconds
//   concurrencyPolicy: Forbid                    # ConcurrencyPolicy
//   suspend: false                               # Suspend
//   successfulJobsHistoryLimit: 3                # SuccessfulJobsHistoryLimit
//   failedJobsHistoryLimit: 1                    # FailedJobsHistoryLimit
//   jobTemplate:                                 # JobTemplate
//     spec:
//       template:
//         spec:
//           containers:
//           - name: busybox
//             image: busybox:1.36
//             command: ["/bin/sh", "-c", "date; echo Hello"]
//           restartPolicy: OnFailure

// what the controller writes

// status:                                        # CronJobStatus
//   lastScheduleTime: "2026-12-06T12:00:00Z"     # LastScheduleTime (from mostRecentTime)
//   active:                                      # Active ([]ObjectReference)
//   - apiVersion: batch/v1                       # from the Scheme
//     kind: Job                                  # from the Scheme
//     name: busybox-cronjob-1733486400           # from the Job itself
//     namespace: default                         # from the Job itself
//     uid: a1b2c3d4-...                          # from the Job itself

// Each item under active: is one ID card built by ref.GetReference.

// when we called scheme their it is getting data from batchv1 right not from clientgoscheme ?

// For activeJob, the data comes from clientgoscheme, not from your batchv1.

// Why
// ---

// activeJob is a built-in Job (k8s.io/api/batch/v1, type Job). The child Jobs
// your controller creates and tracks are plain Kubernetes Jobs, not your
// custom CronJob.

// So when this runs:

// go
//     jobRef, err := ref.GetReference(r.Scheme, activeJob)

// GetReference asks the Scheme: "what are the kind and apiVersion for this
// Go type, the built-in Job?"

// Registered by                            Types it added                       Does it answer this question?
// ---------------------------------------  -----------------------------------  -----------------------------
// clientgoscheme.AddToScheme(scheme)       built-in types: Pod, Job, Service,   yes, Job is here
//                                          Deployment, ...
// batchv1.AddToScheme(scheme) (your alias)  your CronJob, CronJobList            no, Job is not here

// The answer, kind: Job and apiVersion: batch/v1, comes from the entry that
// clientgoscheme registered.

// One Scheme, two contributions
// -----------------------------

// There is only one scheme variable. Both AddToScheme calls write into the
// same dictionary:

// scheme (one dictionary)
//  |-- added by clientgoscheme:  Pod, Job, Service, Deployment, ...
//  `-- added by your batchv1:    CronJob, CronJobList

// r.Scheme points to this whole combined dictionary. A lookup finds whichever
// entry matches the Go type you give it.

// Line 287 - 339

// Read it in two halves
// ---------------------

// go
//     cronJob.Spec.Suspend != nil  &&  *cronJob.Spec.Suspend

// 1. cronJob.Spec.Suspend != nil asks: "did the user set this field at all?"
// 2. *cronJob.Spec.Suspend reads the actual value. The * dereferences the
//    pointer, meaning "follow the pointer and get the bool it points to."

// && means both must be true.

// Why the order matters
// ---------------------

// Go evaluates && left to right and stops early. If the left side is false,
// the right side is never run.

// - If Suspend is nil, the left side is false, so Go skips the right side.
// - Without the nil check first, *cronJob.Spec.Suspend on a nil pointer
//   would crash the program (a nil pointer dereference panic).

// So the nil check is a safety guard for the dereference.

// All three cases
// ---------------

// Suspend in YAML    != nil  *Suspend  isSuspended
// -----------------  ------  --------  -----------
// not written (nil)  false   skipped   false
// suspend: false     true    false     false
// suspend: true      true    true      true

// why isSuspended is false most of the time ?

// I assumed isSuspended = false in my dry run. I didn't derive it from
// anything. Here is where the value actually comes from.

// It depends on the YAML the user applied
// ---------------------------------------

// go
//     isSuspended := cronJob.Spec.Suspend != nil && *cronJob.Spec.Suspend

// What the user wrote        isSuspended
// -------------------------  -----------
// no suspend: key at all     false
// suspend: false             false
// suspend: true              true

// So on the very first reconcile of a brand new CronJob, isSuspended is false
// only if the user didn't write suspend: true.

// In the YAML example I gave you earlier, I wrote suspend: false, so
// isSuspended = false there. That's why the dry run took the active-jobs branch.

// Why "false" is the normal starting case
// ---------------------------------------

// The default is "not suspended". Most people create a CronJob because they
// want it to run, so most CronJobs have suspend missing or false.

// What if it's true on the first go?
// ----------------------------------

// Then branch 1 runs immediately and the others are skipped:

//     isSuspended = true  ->  Available = False, Reason "Suspended"

// Even if there are failed or active Jobs, they are ignored for the conditions,
// because else if means the first true check wins.

// Why do we need these checks?

// Short answer: so that anyone looking at the CronJob can tell its health without digging through logs or Jobs.

// 1. A human (or tool) needs a quick answer

// Without conditions, to know "is my CronJob okay?" you would have to:

// list all child Jobs
// check which failed, which are running
// check whether it's suspended
// figure it out yourself

// With conditions, you run one command:

// kubectl describe cronjob busybox-cronjob

// and see:

// Conditions:
//   Type         Status  Reason
//   Available    False   JobsFailed
//   Degraded     True    JobsFailed

// dry run :-

// Walking through the conditions code
// ===================================

// I'll go top to bottom, in the order Go runs it, using one concrete situation.

// The situation
// -------------

// - The user wrote no suspend: key, so isSuspended = false
// - failedJobs = [] (nothing failed)
// - activeJobs = [B] (one Job is running)
// - Status.Conditions = [] (brand new CronJob)

// Step 0: Before the block runs
// -----------------------------

// go
//     isSuspended := cronJob.Spec.Suspend != nil && *cronJob.Spec.Suspend

// Suspend is nil, so the left side is false and Go stops early.
// isSuspended = false.

// The lists failedJobs and activeJobs were filled by the loop you studied first.

// Step 1: First check
// -------------------

// go
//     if isSuspended {

// false, so skip the whole branch. Go jumps to the next check.

// Step 2: Second check
// --------------------

// go
//     } else if len(failedJobs) > 0 {

// len([]) is 0, and 0 > 0 is false, so skip.

// Step 3: Third check
// -------------------

// go
//     } else if len(activeJobs) > 0 {

// len([B]) is 1, and 1 > 0 is true, so run this branch. The else after it
// is never reached.

// Step 4: First condition in this branch
// --------------------------------------

// go
//     meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
//         Type:    typeProgressingCronJob,
//         Status:  metav1.ConditionTrue,
//         Reason:  "JobsActive",
//         Message: fmt.Sprintf("%d job(s) are currently active", len(activeJobs)),
//     })

// 1. Go builds the condition. fmt.Sprintf turns %d into 1, so the message
//    is "1 job(s) are currently active".
// 2. SetStatusCondition looks for a Progressing entry in the list. The list
//    is empty, so it adds one and stamps LastTransitionTime with now.

//     Conditions = [Progressing=True (JobsActive)]

// Step 5: Second condition in this branch
// ---------------------------------------

// go
//     meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
//         Type:    typeAvailableCronJob,
//         Status:  metav1.ConditionTrue,
//         Reason:  "JobsActive",
//         Message: fmt.Sprintf("CronJob is progressing with %d active job(s)", len(activeJobs)),
//     })

// No Available entry yet, so it's added.

//     Conditions = [Progressing=True (JobsActive), Available=True (JobsActive)]

// Step 6: Block ends
// ------------------

// The final else is skipped. Everything so far changed only the in-memory
// cronJob object. Later, r.Status().Update(ctx, &cronJob) saves it to the
// cluster.

// The same block on the next reconcile
// ------------------------------------

// Now B has finished successfully: activeJobs = [], failedJobs = [],
// still not suspended.

// Check                Result
// -------------------  -----------
// isSuspended          false, skip
// len(failedJobs) > 0  false, skip
// len(activeJobs) > 0  false, skip
// else                 runs

// In the else branch:

// 1. Available = True (AllJobsCompleted). The entry exists and the status
//    is the same (True), so only Reason and Message are updated.
//    LastTransitionTime is unchanged.
// 2. Progressing = False (NoJobsActive). The entry exists and the status
//    flipped True to False, so Reason and Message update and
//    LastTransitionTime is refreshed.

//     Conditions = [Progressing=False (NoJobsActive), Available=True (AllJobsCompleted)]

// The whole block in one picture
// ------------------------------

// isSuspended?          -> Available=False
//    no
// failedJobs > 0?       -> Degraded=True, Available=False
//    no
// activeJobs > 0?       -> Progressing=True, Available=True
//    no
// (else, idle)          -> Available=True, Progressing=False

// Only one path runs, and each path calls SetStatusCondition to add or update
// entries by Type.

// Line 336 - 405

// Saving status and cleaning up old Jobs
// ======================================

// 1. What this code does
// ----------------------

// 1. Saves the in-memory status (Active, LastScheduleTime, Conditions) to the
//    cluster.
// 2. Deletes old finished Jobs (failed and successful) so only the newest N
//    are kept, where N is the history limit from the spec.

// 2. Part A: Save the status
// --------------------------

// go
//     if err := r.Status().Update(ctx, &cronJob); err != nil {
//         log.Error(err, "unable to update CronJob status")
//         return ctrl.Result{}, err
//     }

// - Until this line, all cronJob.Status... changes exist only in memory.
// - r.Status() is a writer for the status sub-resource only (enabled by
//   +kubebuilder:subresource:status).
// - .Update(ctx, &cronJob) sends the object to the API server.
// - On error: log it and return ctrl.Result{}, err. Returning an error makes
//   controller-runtime retry the reconcile later.

// Gym analogy: you were writing in a rough notebook (memory). This line copies
// it into the official logbook at the front desk (the cluster).

// 3. Part B: Cleanup overview
// ---------------------------

// Spec field                  Meaning
// --------------------------  --------------------------------
// FailedJobsHistoryLimit      how many failed Jobs to keep
// SuccessfulJobsHistoryLimit  how many successful Jobs to keep

// - The comment says deletion is best effort: if one delete fails, log it and
//   move on. There is no requeue just to finish deleting.
// - The failed and successful blocks are identical. Only the list, the limit
//   field, and the log text differ.
// - This is separate from ConcurrencyPolicy, which controls how many Jobs may
//   run at once.

// 4. Step 1: Is a limit set?
// --------------------------

// go
//     if cronJob.Spec.FailedJobsHistoryLimit != nil {

// The field is *int32:

// Value  Meaning
// -----  -----------------------------------------------------------------
// nil    user didn't set it, so the block is skipped and nothing is deleted
// 0      keep none, so all are deleted
// N      keep the newest N

// 5. Step 2: Sort, oldest first
// -----------------------------

// go
//     slices.SortStableFunc(failedJobs, func(a, b *kbatch.Job) int { ... })

// The comparison function judges one pair (a, b). The sort calls it many times
// to order the whole list.

// Return         Meaning
// -------------  --------------------------
// negative (-1)  a goes before b
// positive (1)   a goes after b
// 0              equal, keep original order

// The cases (a switch runs the first match):

// Case                     Returns  Meaning
// -----------------------  -------  ----------------------------------------------
// both StartTime are nil   0        equal
// only a is nil            -1       a first (never-started Jobs count as oldest)
// only b is nil            1        b first
// a started before b       -1       a first
// b started before a       1        b first
// same time                0        equal

// Notes:

// - StartTime is a *metav1.Time, set by Kubernetes when the Job actually starts.
// - When the code reaches case aStartTime == nil, "both nil" is already ruled
//   out, so b must be non-nil.
// - Stable means equal items keep their original order.
// - The pairs compared are not random. The same list always gives the same
//   comparisons.
// - Behind the scenes, SortStableFunc uses insertion sort on blocks of 20,
//   then merges blocks (SymMerge). Lists of 20 or fewer are just insertion
//   sort ("take the next item, slide it left while it's older").

// Result: oldest first, newest last.

// 6. Step 3: The delete loop
// --------------------------

// go
//     for i, job := range failedJobs {
//         if int32(i) >= int32(len(failedJobs))-*cronJob.Spec.FailedJobsHistoryLimit {
//             break
//         }
//         if err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
//             log.Error(err, "unable to delete old failed job", "job", job)
//         } else {
//             log.V(1).Info("deleted old failed job", "job", job)
//         }
//     }

// The stop condition
// ~~~~~~~~~~~~~~~~~~

// i >= len - limit means "have I reached the part to keep?"

// Piece                                 Meaning
// ------------------------------------  ---------------------------------------
// len(failedJobs)                       total failed Jobs
// *cronJob.Spec.FailedJobsHistoryLimit  the limit (* reads the number from the
//                                       pointer, safe because of the != nil
//                                       check)
// len - limit                           how many Jobs to delete

// - int32(...) casts are needed because the limit is int32 while i and len()
//   are int.
// - Indexes before len - limit are deleted. The loop stops at the keep zone,
//   so the newest N are untouched.

// The delete line
// ~~~~~~~~~~~~~~~

// go
//     err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground))
//     client.IgnoreNotFound(err) != nil

// The form is if <statement>; <condition> {.

// PropagationPolicy decides what happens to the Job's Pods:

// Policy                  Result
// ----------------------  ----------------------------------------------------
// Background (used here)  Job deleted immediately, Pods cleaned up afterward
//                         by the garbage collector
// Foreground              Pods deleted first, then the Job
// Orphan                  Job deleted, Pods left behind

// IgnoreNotFound(err):

// err is                   Returns    Branch
// -----------------------  ---------  ---------------
// nil (deleted)            nil        else, debug log
// NotFound (already gone)  nil        else, debug log
// other error              the error  if, log.Error

// "Already gone" counts as success because the goal ("this Job shouldn't
// exist") is already true. There is no return in the error branch, so one
// bad Job doesn't stop the loop.

// log.V(1) only prints when debug logging is on.

// 7. Dry run
// ----------

// FailedJobsHistoryLimit = 2. The list arrives as:

//     [J3 (10:30), J1 (10:00), J5 (10:50), J2 (10:15), J4 (10:45)]

// After sort (oldest first):

//     [J1 (10:00), J2 (10:15), J3 (10:30), J4 (10:45), J5 (10:50)]

// len = 5, limit = 2, so len - limit = 3.

// i  Job  i >= 3?  What happens
// -  ---  -------  -------------------------------------------
// 0  J1   no       Delete succeeds, debug log
// 1  J2   no       NotFound (already gone), ignored, debug log
// 2  J3   no       real error, log.Error, loop continues
// 3  J4   yes      break

// Result: J1 and J2 are gone, J3 is still there (its delete failed), and
// J4 and J5 are kept. J3 is retried on the next reconcile, since no requeue
// is done just for deletion.

// Edge cases
// ~~~~~~~~~~

// Limit  len - limit (5 Jobs)  Result
// -----  --------------------  ------------------------------------------
// nil    block skipped         nothing deleted
// 0      5                     all deleted
// 2      3                     3 oldest deleted
// 10     -5                    0 >= -5, immediate break, nothing deleted

// Things to remember

// Status changes are in memory until r.Status().Update(...) runs.
// Update comes before cleanup, so the health report is saved even if cleanup has trouble.
// Cleanup only touches failedJobs and successfulJobs, never running Jobs.
// Sort first, because the loop assumes oldest first.
// nil limit means keep everything. 0 means keep nothing.
// Deletion is best effort: log errors, don't return, don't requeue.
// The two blocks (failed and successful) are duplicates and could be refactored into a helper.

// Line 407 - 489

// Notes on how the CronJob controller finds the next run
// ======================================================

// Example to keep in mind: The CronJob runs every five minutes (*/5 * * * *).
// Its last recorded run was 10:00, the controller checks at 10:17, and
// startingDeadlineSeconds is 600. The helper will return 10:15 as the latest
// missed run and 10:20 as the next scheduled run.

// 1. Skip scheduling if the CronJob is suspended
// ----------------------------------------------

//     if isSuspended {
//         log.V(1).Info("cronjob suspended, skipping")
//         return ctrl.Result{}, nil
//     }

// - if isSuspended checks whether scheduling is paused.
// - log.V(1).Info(...) writes the message when logging verbosity is at least 1.
// - return ctrl.Result{}, nil ends this reconciliation without an error or a
//   request for a timed retry. If the CronJob is later updated, the controller
//   can reconcile it again.

// 2. Define the helper and read the schedule
// ------------------------------------------

//     getNextSchedule := func(cronJob *batchv1.CronJob, now time.Time) (lastMissed time.Time, next time.Time, err error) {

// This defines a helper that takes a pointer to the CronJob and the current
// time, now. It returns three values in order:

// Return value  Meaning
// ------------  ------------------------------------------------------------
// lastMissed    The latest missed scheduled time found. It starts as Go's
//               zero time.
// next          The next scheduled time after now.
// err           An error if the calculation fails, otherwise nil.

//     sched, err := cron.ParseStandard(cronJob.Spec.Schedule)
//     if err != nil {
//         return time.Time{}, time.Time{}, fmt.Errorf("unparseable schedule %q: %w", cronJob.Spec.Schedule, err)
//     }

// cron.ParseStandard reads the schedule string from the CronJob. Once parsed,
// sched.Next(t) gives the first scheduled time strictly after t. For a
// five-minute schedule, sched.Next(10:07) gives 10:10, and sched.Next(10:10)
// gives 10:15.

// If parsing fails, the helper returns two zero time values and an error.
// %q puts the invalid schedule in quotes, and %w wraps the original parsing
// error.

// 3. Choose where to start searching
// ----------------------------------

//     var earliestTime time.Time
//     if cronJob.Status.LastScheduleTime != nil {
//         earliestTime = cronJob.Status.LastScheduleTime.Time
//     } else {
//         earliestTime = cronJob.CreationTimestamp.Time
//     }

// earliestTime answers "After what time should I look for missed runs?"

// - If a previous run was recorded, use its scheduled time. In our example,
//   earliestTime starts at 10:00. The controller already calculated
//   LastScheduleTime from the child Jobs earlier, so it reuses that value.
// - If no run was recorded, use the time the CronJob was created. Suppose
//   you created it at 09:52 and the controller checks at 09:57. The first
//   scheduled time after creation is 09:55. If no run was recorded and the
//   deadline allows it, 09:55 is the missed run. The CronJob didn't exist
//   at 09:50.

// The final .Time reads the underlying Go time.Time from the Kubernetes
// timestamp.

// 4. Apply startingDeadlineSeconds
// --------------------------------

//     if cronJob.Spec.StartingDeadlineSeconds != nil {
//         schedulingDeadline := now.Add(-time.Second * time.Duration(*cronJob.Spec.StartingDeadlineSeconds))

//         if schedulingDeadline.After(earliestTime) {
//             earliestTime = schedulingDeadline
//         }
//     }

// This field limits how late a scheduled run can start. If the field is
// omitted, the controller skips this block.

// In our example, *cronJob.Spec.StartingDeadlineSeconds reads 600.
// Multiplying by time.Second gives 10 minutes. The minus sign makes
// now.Add(...) subtract those 10 minutes:

//     now                = 10:17
//     schedulingDeadline = 10:17 minus 10 minutes = 10:07
//     earliestTime       = 10:00   (last recorded run)

// The if asks "Is 10:07 after 10:00?" Yes, so earliestTime becomes 10:07.
// The 10:05 run is already 12 minutes late and falls outside the search.
// The clock stays at 10:17. Only the starting point for the search changes.

// If the last recorded run had already been 10:15, the same check would ask
// "Is 10:07 after 10:15?" No, so earliestTime would stay 10:15. The
// controller has already accounted for that run.

// 5. Handle a starting point in the future
// ----------------------------------------

//     if earliestTime.After(now) {
//         return time.Time{}, sched.Next(now), nil
//     }

// In our example, 10:07 is before 10:17, so the controller skips this return.

// How could this condition ever be true? Suppose the saved last scheduled
// time is 10:25, but the controller's clock was corrected backward and now
// reads 10:17. The saved timestamp is ahead of the current clock. There is
// no past interval to search starting at 10:25, so the helper returns zero
// time for lastMissed, 10:20 for next, and nil for the error.

// 6. Walk through the schedule and record the latest missed run
// -------------------------------------------------------------

//     starts := 0
//     for t := sched.Next(earliestTime); !t.After(now); t = sched.Next(t) {
//         lastMissed = t
//         starts++
//         if starts > 100 {
//             // Return two zero times and an error.
//         }
//     }

// Read the loop in execution order:

// 1. Initialize once. t := sched.Next(earliestTime) sets t to the first
//    scheduled time after 10:07, which is 10:10.
// 2. Check the condition. t.After(now) asks "Is t later than now?" The !
//    flips the answer. So !t.After(now) means "Is t at or before now?"
//    A run due exactly at now is included.
// 3. Run the body. lastMissed = t is the exact line that records the missed
//    time. starts++ adds one to the count. It counts scheduled times
//    examined, not Jobs created.
// 4. Advance after the body. t = sched.Next(t) moves to the next scheduled
//    time. Go then checks the condition again.

// Dry run with earliestTime = 10:07 and now = 10:17
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

// t      t.After(10:17)  After !  What happens
// -----  --------------  -------  --------------------------------------------
// 10:10  false           true     Enter the body. Set lastMissed = 10:10 and
//                                 starts = 1. Then advance t to 10:15.

// 10:15  false           true     Enter the body. Set lastMissed = 10:15 and
//                                 starts = 2. Then advance t to 10:20.

// 10:20  true            false    Stop before entering the body. lastMissed
//                                 stays 10:15.

// What happened to 10:10? You were right that it qualified. At 10:17 it was
// only seven minutes late. The controller did record it on the first pass.
// But lastMissed holds only one time, and the second pass replaced 10:10
// with 10:15. That's why only 10:15 is returned for catch-up.

// Why stop at 100? The long comment describes how downtime or an incorrect
// clock can leave many scheduled times to examine. The code allows 100
// iterations. On the 101st, it returns two zero times and an error. The
// helper remembers one latest time even if it examines many.

// 7. Return the result
// --------------------

//     return lastMissed, sched.Next(now), nil

// For this example, the result is 10:15, 10:20, nil. The caller can create
// one Job at 10:17 for the missed 10:15 run. 10:20 is when the next run
// is due. This helper only calculates and returns the times.

// missedRun, nextRun, err := getNextSchedule(&cronJob, r.Now())
// The controller passes the CronJob and the current time to the helper. It gets three values back:
// - missedRun — the latest missed scheduled time, or Go’s zero time if no run was missed.
// - nextRun — the next scheduled time after the current time.
// - err — nil if the calculation succeeded, or an error explaining why it failed.
// When does the error block run?
// if err != nil {
//     // Everything from log.Error(...) through return ctrl.Result{}, nil is inside here.
// }
// Finding a missed run counts as success. In your example, the controller checks at 10:17 and gets missedRun = 10:15, nextRun = 10:20, and err = nil. Go skips the entire block and continues below it. If no run was missed and the calculation succeeded, Go skips the block then too.
// What happens if the calculation fails?
// 1. Log the schedule error. log.Error(err, ...) records why the helper failed.
// 2. Re-fetch the CronJob. r.Get(ctx, req.NamespacedName, &cronJob) reads the object again before updating its status. If this read fails, the controller logs and returns fetchErr immediately. Returning an error normally triggers a retry.
// 3. Set the condition in memory. meta.SetStatusCondition(...) records Degraded = True with the reason "InvalidSchedule". The message includes the original err.
// 4. Save the condition to Kubernetes. r.Status().Update(ctx, &cronJob) writes the status. If saving fails, the controller logs statusErr and continues to the final return.
// 5. Finish this reconciliation. return ctrl.Result{}, nil requests no timed retry and returns no error to the framework. A later update, such as fixing the schedule, can trigger reconciliation again.

// Line 491 - 542

// When should the controller check again? And is there a missed run that can still start?

// Use the same example throughout. It's 10:17, missedRun is 10:15, nextRun
// is 10:20, and startingDeadlineSeconds is 600 (10 minutes).

// Lines 491-492 -- Save the delay until the next check
// ----------------------------------------------------

//     scheduledResult := ctrl.Result{RequeueAfter: nextRun.Sub(r.Now())}
//     log = log.WithValues("now", r.Now(), "next run", nextRun)

// nextRun.Sub(r.Now()) calculates 10:20 - 10:17 = 3 minutes. The controller
// saves that delay in scheduledResult. Later, when it returns
// scheduledResult, nil, it asks to check this CronJob again after that delay.

// log.WithValues(...) attaches the current time and next scheduled time to
// later log messages.

// Lines 494-499 -- Check whether a run was missed
// -----------------------------------------------

//     if missedRun.IsZero() {
//         log.V(1).Info("no upcoming scheduled times, sleeping until next")
//         return scheduledResult, nil
//     }

// missedRun.IsZero() asks "Did the schedule helper return an empty time?"

// - If true, there's no missed run to start. The controller logs the message
//   and returns the saved delay with no error. "Sleeping until next" means
//   this reconciliation ends and the controller can handle other work.
// - In our example, missedRun holds 10:15, so IsZero() is false. Go skips
//   the return and continues.

// Lines 501-506 -- Calculate the latest allowed start
// ---------------------------------------------------

//     log = log.WithValues("current run", missedRun)
//     tooLate := false
//     if cronJob.Spec.StartingDeadlineSeconds != nil {
//         tooLate = missedRun.Add(time.Duration(*cronJob.Spec.StartingDeadlineSeconds) * time.Second).Before(r.Now())
//     }

// The first line adds the selected run, 10:15, to the log context. Then
// tooLate starts as false. If the deadline field is omitted, it stays false.

// If the field contains 600, read line 505 in three steps:

// 1. *cronJob.Spec.StartingDeadlineSeconds reads 600. Multiplying the
//    converted value by time.Second gives 10 minutes.
// 2. missedRun.Add(...) adds those 10 minutes to the scheduled time.
//    The latest allowed start is 10:15 + 10 minutes = 10:25.
// 3. .Before(r.Now()) asks "Is 10:25 already before the current time?"
//    At 10:17, the answer is no, so tooLate = false.

// Because Before is a strict comparison, at exactly 10:25 this check still
// gives false. Once the clock passes 10:25, it gives true.

// Lines 507-524 -- Handle a missed deadline
// -----------------------------------------

// This entire block runs only if tooLate is true. For example, suppose the
// controller selected the 10:15 run but was delayed until 10:26 before
// checking its deadline.

// Lines    What happens
// -------  -----------------------------------------------------------------
// 507-508  The controller enters if tooLate and logs that the starting
//          deadline passed.

// 509-512  r.Get(...) re-fetches the CronJob by namespace and name. If the
//          read fails, the controller logs and returns fetchErr immediately.

// 513-519  meta.SetStatusCondition(...) sets Degraded to True in memory.
//          The reason is "MissedSchedule", and the message identifies 10:15
//          as the run whose deadline passed.

// 520-522  r.Status().Update(...) tries to save the condition to Kubernetes.
//          If saving fails, the controller logs statusErr and continues to
//          line 523.

// 523-524  return scheduledResult, nil skips this expired run and requests
//          another check using the saved delay.

// Dry-run result at 10:17: missedRun.IsZero() is false because the helper
// found the 10:15 run. tooLate is also false because its deadline is 10:25.
// Go skips both early returns and reaches the concurrency-policy checks
// after line 524. The 10:15 Job is still eligible to start.

// Concurrency policy check (simple version)
// =========================================

// The idea
// --------

// Sometimes the new run is due, but the previous Job is still running. The
// CronJob needs a rule for that. The rule is ConcurrencyPolicy, from your
// spec, with 3 possible values:

// Value    In simple words
// -------  -------------------------------------------------
// Allow    Run the new one too. Both run together.
// Forbid   Don't start the new one. Skip it.
// Replace  Kill the old running one, then start the new one.

// This snippet handles Forbid and Replace. Allow needs no code here, because
// it just carries on to create the new Job.

// By this point in the controller, we already know a run is due. The only
// question left is: "Is it OK to start it, given what is running right now?"

// Part 1: Forbid
// --------------

// go
//     if cronJob.Spec.ConcurrencyPolicy == batchv1.ForbidConcurrent && len(activeJobs) > 0 {
//         log.V(1).Info("concurrency policy blocks concurrent runs, skipping", "num active", len(activeJobs))
//         return scheduledResult, nil
//     }

// Read it as:

//     "If the policy is Forbid and something is still running, then skip
//     this run."

// Piece                                                       Meaning
// ----------------------------------------------------------  -------------------------------------
// cronJob.Spec.ConcurrencyPolicy == batchv1.ForbidConcurrent  the user chose Forbid (this is the
//                                                             named constant from your types file)
// len(activeJobs) > 0                                         at least one Job is running right now
// &&                                                          both must be true
// log.V(1).Info(...)                                          a debug message saying why we're
//                                                             skipping
// return scheduledResult, nil                                 stop here, no error, and come back
//                                                             later

// What is scheduledResult? In the tutorial it is defined earlier as a result
// that says "wake me up again at the next scheduled time" (a RequeueAfter of
// the time until nextRun). As far as I remember it's built from nextRun, so
// please check the line above in your file. So the controller isn't stuck.
// It sleeps until the next slot and tries again.

// Part 2: Replace
// ---------------

// go
//     if cronJob.Spec.ConcurrencyPolicy == batchv1.ReplaceConcurrent {
//         for _, activeJob := range activeJobs {
//             // we don't care if the job was already deleted
//             if err := r.Delete(ctx, activeJob, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
//                 log.Error(err, "unable to delete active job", "job", activeJob)
//                 return ctrl.Result{}, err
//             }
//         }
//     }

// Read it as:

//     "If the policy is Replace, delete every running Job first. Then the
//     code below can create the new one."

// - for _, activeJob := range activeJobs goes through each running Job.
// - r.Delete(...) deletes it. PropagationPolicy(Background) means its Pods
//   are cleaned up afterward. This is the same delete line you studied in
//   the cleanup code.
// - client.IgnoreNotFound(err) != nil ignores "already gone" and catches
//   only real errors.
// - If a real error happens, log it and return ctrl.Result{}, err, which
//   means stop and retry later.

// Why return on error here but not in the cleanup code? Cleanup of old
// history is "nice to have", so errors are only logged. Here, the old Job
// must be gone before the new one starts. If it isn't, we'd break the
// Replace rule, so we stop and retry.

// What happens after this snippet
// -------------------------------

// If we haven't returned, the controller carries on and creates the new Job.
// That happens in the next part of the tutorial.

// Dry run
// -------

// Setup: a run is due now (12:15). Job B (from 12:10) is still running, so
// activeJobs = [B].

// Case 1: policy = Forbid
// ~~~~~~~~~~~~~~~~~~~~~~~

// Step  Check                        Result
// ----  ---------------------------  ------
// 1     policy is Forbid?            yes
// 2     len(activeJobs) > 0?         yes, 1
// 3     both true, so log "skipping"
// 4     return scheduledResult, nil  stop

// Result: no new Job. B keeps running. The controller wakes up at the next
// slot (12:20) and checks again. If B has finished by then, the 12:20 run
// goes ahead.

// Case 2: policy = Replace
// ~~~~~~~~~~~~~~~~~~~~~~~~

// Step  Check                         Result
// ----  ----------------------------  ---------------------
// 1     policy is Forbid?             no, skip the first if
// 2     policy is Replace?            yes
// 3     loop over [B]: r.Delete(B)    B is deleted, no error
// 4     block ends, no return         continue

// Result: B is gone, and the code goes on to create a new Job for 12:15.

// Case 3: policy = Allow
// ~~~~~~~~~~~~~~~~~~~~~~

// Step  Check               Result
// ----  ------------------  --------
// 1     policy is Forbid?   no, skip
// 2     policy is Replace?  no, skip

// Result: nothing happens here. B keeps running, and a new Job is created
// at 12:15 too. Now B and the new Job run together.

// Case 4: policy = Forbid, but nothing is running
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

// activeJobs = []

// Step  Check                               Result
// ----  ----------------------------------  --------
// 1     policy is Forbid?                   yes
// 2     len(activeJobs) > 0?                no (0)
// 3     the if is false, so don't return    continue

// Result: nothing is blocking, so the new Job is created. Forbid only blocks
// when something is actually running.

// Case 5: policy = Replace, the delete fails
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

// activeJobs = [B, C], and deleting B returns a "permission denied" error.

// Step                        Result
// --------------------------  -----------------
// r.Delete(B)                 real error
// IgnoreNotFound(err) != nil  true
// log the error
// return ctrl.Result{}, err   stop, retry later

// C is never deleted and no new Job is created this time. The controller
// retries.

// Case 6: policy = Replace, B is already gone
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

// r.Delete(B) returns NotFound, IgnoreNotFound turns it into nil, so no
// error. The code carries on to the next Job or to creating the new one.

// Summary table
// -------------

// Policy   Something running?  What happens
// -------  ------------------  --------------------------------------------------
// Allow    yes or no           nothing here, a new Job is created
// Forbid   yes                 skip, wake up at the next slot
// Forbid   no                  a new Job is created
// Replace  yes                 delete the running ones, then a new Job is created
// Replace  no                  loop does nothing, a new Job is created

// Gym analogy
// -----------

// It's 12:15 and your next session is due, but you're still on the treadmill
// from the 12:10 session.

// - Allow: you start the new session while still running on the treadmill.
//   Both go on.
// - Forbid: you say "I'm still busy, skip this one" and check again at 12:20.
// - Replace: you stop the treadmill session and start the new one.

// Line 544 - 565

// constructJobForCronJob
// ======================

// 1. What this code does
// ----------------------

// It builds a new Job object in memory. It does not create anything in the
// cluster. Submitting the Job (r.Create) happens in a later step.

// It's a closure (a function stored in a variable), like getNextSchedule. It
// is called later as:

// go
//     job, err := constructJobForCronJob(&cronJob, missedRun)

// Input          Meaning
// -------------  -----------------------------------------------------
// cronJob        the CronJob that wants a new Job (your api/v1 type)
// scheduledTime  the schedule slot this Job is for (e.g. 12:15)

// Output       Meaning
// -----------  ----------------------------
// *kbatch.Job  the Job, ready to be created
// error        set if something went wrong

// kbatch is the built-in k8s.io/api/batch/v1 package, so this is the
// built-in Job, not your custom CronJob.

// 2. The code
// -----------

// go
//     constructJobForCronJob := func(cronJob *batchv1.CronJob, scheduledTime time.Time) (*kbatch.Job, error) {
//         name := fmt.Sprintf("%s-%d", cronJob.Name, scheduledTime.Unix())

//         job := &kbatch.Job{
//             ObjectMeta: metav1.ObjectMeta{
//                 Labels:      make(map[string]string),
//                 Annotations: make(map[string]string),
//                 Name:        name,
//                 Namespace:   cronJob.Namespace,
//             },
//             Spec: *cronJob.Spec.JobTemplate.Spec.DeepCopy(),
//         }
//         maps.Copy(job.Annotations, cronJob.Spec.JobTemplate.Annotations)
//         job.Annotations[scheduledTimeAnnotation] = scheduledTime.Format(time.RFC3339)
//         maps.Copy(job.Labels, cronJob.Spec.JobTemplate.Labels)
//         if err := ctrl.SetControllerReference(cronJob, job, r.Scheme); err != nil {
//             return nil, err
//         }

//         return job, nil
//     }

// 3. Step 1: Make the name
// ------------------------

// go
//     name := fmt.Sprintf("%s-%d", cronJob.Name, scheduledTime.Unix())

// - cronJob.Name is the CronJob's name, like busybox-cronjob.
// - scheduledTime.Unix() is the time as a number (seconds since 1 Jan 1970).
// - Sprintf joins them with a dash. Example: busybox-cronjob-1733486100
//   (made-up number).

// Why this way: the same slot always gives the same name. If the controller
// tries to create the Job for 12:15 twice (a retry or restart), the second
// Create fails with "already exists", so you can't get two Jobs for one
// slot. A different slot gives a different number, so a different name.

// 4. Step 2: Build the Job
// ------------------------

// go
//     job := &kbatch.Job{
//         ObjectMeta: metav1.ObjectMeta{
//             Labels:      make(map[string]string),
//             Annotations: make(map[string]string),
//             Name:        name,
//             Namespace:   cronJob.Namespace,
//         },
//         Spec: *cronJob.Spec.JobTemplate.Spec.DeepCopy(),
//     }

// Piece                Meaning
// -------------------  -----------------------------------------------------
// ObjectMeta           the metadata: block
// Labels, Annotations  start as empty maps. make(...) is needed because
//                      writing into a nil map crashes a Go program
// Name                 the name from step 1
// Namespace            same namespace as the CronJob
// Spec                 the Job's spec, copied from the CronJob's jobTemplate

// DeepCopy() makes a completely separate copy of the template. Without it,
// the Job and the CronJob would share the same underlying data, and a change
// to one could change the other. It returns a pointer, so * unwraps it,
// because Spec holds a value.

// 5. Step 3: Copy labels and annotations, add the time
// ----------------------------------------------------

// go
//     maps.Copy(job.Annotations, cronJob.Spec.JobTemplate.Annotations)
//     job.Annotations[scheduledTimeAnnotation] = scheduledTime.Format(time.RFC3339)
//     maps.Copy(job.Labels, cronJob.Spec.JobTemplate.Labels)

//           Labels                             Annotations
// --------  ---------------------------------  ------------------------------
// Example   app: busybox                       team: data
// Used for  finding and grouping Jobs          extra information for programs
//           (kubectl get jobs -l app=busybox)  or humans

// - maps.Copy(destination, source) copies every key and value from the source
//   map into the destination map. If a key exists in both, the source value
//   overwrites.
// - Line 1 copies the template's annotations onto the Job.
// - Line 2 adds one extra annotation: the scheduled time as text, like
//   2026-12-07T12:15:00Z (RFC3339 format). scheduledTimeAnnotation is a
//   constant in your controller. It comes after line 1, so the controller's
//   value wins if the template had the same key.
// - Line 3 copies the template's labels onto the Job.

// This closes the loop with the very first code you studied.
// getScheduledTimeForJob reads this annotation from each child Job, the
// latest value becomes mostRecentTime, and that is saved as
// Status.LastScheduleTime.

// YAML to Go: the user's YAML is turned into Go data when the controller
// reads the CronJob (r.Get). maps.Copy then copies Go to Go. Later, r.Create
// turns the Job back into YAML for the cluster.

// 6. Step 4: Set the owner
// ------------------------

// go
//     if err := ctrl.SetControllerReference(cronJob, job, r.Scheme); err != nil {
//         return nil, err
//     }

// It stamps the Job with "my owner is this CronJob" by adding an
// ownerReference to metadata:

// yaml
//     ownerReferences:
//     - apiVersion: batch.tutorial.kubebuilder.io/v1
//       kind: CronJob
//       name: busybox-cronjob
//       uid: abc-123-...
//       controller: true
//       blockOwnerDeletion: true

// (The group name is the tutorial default. Yours depends on what you chose
// when you created the API.)

// Input     Meaning
// --------  ---------------------------------------------------------------
// cronJob   the owner (parent)
// job       the child
// r.Scheme  the dictionary that gives the owner's kind and apiVersion. Your
//           CronJob type is found because your api/v1 package registered it

// Why it matters:

// 1. Automatic cleanup: delete the CronJob and Kubernetes' garbage
//    collector deletes its Jobs.
// 2. Finding the children: this is how the controller knows which Jobs
//    belong to which CronJob.
// 3. Waking the controller: as far as I remember, SetupWithManager has
//    .Owns(&kbatch.Job{}), so when a child Job changes the owner CronJob is
//    reconciled again. Please check your own file for that line.
// 4. One boss: a Job can have only one owner marked controller: true.

// It can fail when: the owner's type isn't in the Scheme, the owner and
// child are in different namespaces, or the Job already has another
// controller owner. In the tutorial none of these should happen.

// 7. Step 5: Return
// -----------------

// go
//     return job, nil

// Hand back the finished Job and no error. On failure, the earlier
// return nil, err runs instead.

// 8. Dry run
// ----------

// Input

// - CronJob: name busybox-cronjob, namespace default, uid abc-123
// - Template annotations: {team: data}, template labels: {app: busybox}
// - scheduledTime = 12:15 UTC on 7 Dec 2026 (Unix 1733486100 is a made-up
//   number)

// Step  What happens                              Result
// ----  ----------------------------------------  ----------------------------------
// 1     Sprintf("%s-%d", ...)                     name = busybox-cronjob-1733486100

// 2     build the Job: empty maps, name,          annotations {}, labels {}
//       namespace, deep copy of the template spec

// 3a    copy template annotations                 {team: data}

// 3b    add the scheduled-at annotation           {team: data, scheduled-at:
//                                                 2026-12-07T12:15:00Z}

// 3c    copy template labels                      labels {app: busybox}

// 4     SetControllerReference adds the owner,    owner set
//       no error

// 5     return job, nil                           Job returned

// Result (in memory)

// yaml
//     apiVersion: batch/v1
//     kind: Job
//     metadata:
//       name: busybox-cronjob-1733486100
//       namespace: default
//       labels:
//         app: busybox
//       annotations:
//         team: data
//         batch.tutorial.kubebuilder.io/scheduled-at: "2026-12-07T12:15:00Z"
//       ownerReferences:
//       - kind: CronJob
//         name: busybox-cronjob
//         controller: true
//     spec:
//       template:
//         spec:
//           containers:
//           - name: busybox
//             image: busybox:1.36
//           restartPolicy: OnFailure

// Edge cases
// ~~~~~~~~~~

// Case                                       What happens
// -----------------------------------------  -------------------------------------
// Same slot twice (retry)                    same name, so r.Create later fails
//                                            with "already exists", no duplicate

// Different slot (12:20)                     Unix() is 300 s more, so a different
//                                            name, a different Job

// Template has no labels or annotations      maps.Copy copies nothing, but the
//                                            scheduled-at annotation is still added

// Template already has the scheduled-at key  the controller's value overwrites it

// CronJob not registered in the Scheme       SetControllerReference fails,
//                                            function returns nil, err

// Line 618 - 654

// SetupWithManager
// ================

// 1. What it does
// ---------------

// SetupWithManager runs once, at program startup. It doesn't create Jobs or
// check schedules. It wires up the controller:

// 1. Sets a real clock.
// 2. Builds an index so the controller can quickly find the Jobs owned by a
//    CronJob.
// 3. Registers the controller: what to watch and which function to call.

// main.go calls it, and mgr (the manager) is what runs the controller.

// 2. Variables used (defined above the function)
// ----------------------------------------------

// go
//     var (
//         jobOwnerKey = ".metadata.controller"
//         apiGVStr    = batchv1.GroupVersion.String()
//     )

// Variable     Meaning
// -----------  --------------------------------------------------------------
// jobOwnerKey  The name of the index. It is an arbitrary text chosen by the
//              tutorial, not a built-in Kubernetes name. It only has to be
//              the same in IndexField (builds the index) and in the List call
//              in Reconcile that looks it up

// apiGVStr     Your API's group and version as text (e.g.
//              batch.tutorial.kubebuilder.io/v1; the exact group depends on
//              your project). batchv1 here is your own api/v1 package. An
//              owner reference stores the owner's apiVersion as text, so this
//              is used to compare against it

// 3. Step 1: The clock
// --------------------

// go
//     if r.Clock == nil {
//         r.Clock = realClock{}
//     }

// - The reconciler has a Clock field, and r.Now() (used in
//   getNextSchedule(&cronJob, r.Now())) comes from it.
// - If no clock was set, use realClock{}, which returns the real time.
// - In tests, a fake clock can be set beforehand so time is controllable.
//   That's why the check is == nil.

// 4. Step 2: The index
// --------------------

// go
//     if err := mgr.GetFieldIndexer().IndexField(context.Background(), &kbatch.Job{}, jobOwnerKey, func(rawObj client.Object) []string {
//         job := rawObj.(*kbatch.Job)
//         owner := metav1.GetControllerOf(job)
//         if owner == nil {
//             return nil
//         }
//         if owner.APIVersion != apiGVStr || owner.Kind != "CronJob" {
//             return nil
//         }
//         return []string{owner.Name}
//     }); err != nil {
//         return err
//     }

// Why it is needed
// ~~~~~~~~~~~~~~~~

// At the start of Reconcile, the controller lists the Jobs that belong to the
// CronJob being reconciled. As far as I remember, the line is:

// go
//     r.List(ctx, &childJobs, client.InNamespace(req.Namespace), client.MatchingFields{jobOwnerKey: req.Name})

// MatchingFields only works if an index with that name was registered, and
// this block registers it. Without an index, the controller would have to
// check every Job one by one.

// IndexField inputs
// ~~~~~~~~~~~~~~~~~

// Input                                    Meaning
// ---------------------------------------  -----------------------------------
// context.Background()                     a plain empty context

// &kbatch.Job{}                            build the index for Jobs
//                                          (kbatch = built-in
//                                          k8s.io/api/batch/v1)

// jobOwnerKey                              the index name

// the func(rawObj client.Object) []string  the rule that decides what each Job
//                                          is filed under

// If registering fails, return err stops startup.

// The rule, line by line
// ~~~~~~~~~~~~~~~~~~~~~~

// It runs for each Job and returns its index keys.

// Line                                 Meaning
// -----------------------------------  ---------------------------------------
// job := rawObj.(*kbatch.Job)          type assertion: the input is a generic
//                                      object, treat it as a Job

// owner := metav1.GetControllerOf(job)  find the owner reference marked
//                                       controller: true (the one
//                                       SetControllerReference added).
//                                       nil if none

// if owner == nil { return nil }       no owner (e.g. a Job created by hand),
//                                      so skip it

// owner.APIVersion != apiGVStr ||      the owner isn't your CronJob, so skip it
// owner.Kind != "CronJob"

// return []string{owner.Name}          file the Job under the owner's name

// Returning nil means "don't index this Job".

// Dry run
// ~~~~~~~

// Job                         Owner                   Rule returns         Indexed?
// --------------------------  ----------------------  -------------------  --------
// busybox-cronjob-1733486100  CronJob busybox-cronjob  ["busybox-cronjob"]  yes
//                             (your API)

// manual-job (created with    none                    nil                  no
// kubectl create job)

// other-job                   owner of another kind   nil                  no

// Resulting index:

//     .metadata.controller
//       busybox-cronjob  ->  [busybox-cronjob-1733486100]

// 5. Step 3: Register the controller
// ----------------------------------

// go
//     return ctrl.NewControllerManagedBy(mgr).
//         For(&batchv1.CronJob{}).
//         Owns(&kbatch.Job{}).
//         Named("cronjob").
//         Complete(r)

// Call                         Meaning
// ---------------------------  -----------------------------------------------
// NewControllerManagedBy(mgr)  start building a controller that the manager
//                              runs

// For(&batchv1.CronJob{})      watch CronJobs. On create, update or delete,
//                              call Reconcile for that CronJob

// Owns(&kbatch.Job{})          also watch Jobs. When a Job changes, follow its
//                              owner reference and call Reconcile for the
//                              owner CronJob

// Named("cronjob")             the controller's name, used in logs and metrics

// Complete(r)                  finish, and register r as the object whose
//                              Reconcile method is called

// Owns only works because SetControllerReference (in constructJobForCronJob)
// stamped each Job with its owner.

// 6. How it connects to the earlier code
// --------------------------------------

// Earlier code                          Depends on
// ------------------------------------  --------------------------------------
// The first loop over childJobs         the jobOwnerKey index built here

// SetControllerReference in             read by GetControllerOf here, and
// constructJobForCronJob                followed by Owns

// r.Now()                               the Clock set here

// Reconcile running when a Job          Owns(&kbatch.Job{})
// finishes or changes

// 7. Dry run: startup and one event
// ---------------------------------

// At startup

// Step  What happens
// ----  ----------------------------------------------------------------------
// 1     main.go calls SetupWithManager(mgr)
// 2     Clock is nil, so it is set to realClock{}
// 3     The index .metadata.controller is registered for Jobs
// 4     The controller is registered: watch CronJobs, and watch Jobs owned by
//       CronJobs

// While running

// Step  What happens
// ----  ----------------------------------------------------------------------
// 1     A Job owned by busybox-cronjob finishes, so its status changes
// 2     Owns(&kbatch.Job{}) sees the change and reads the Job's owner reference
// 3     A reconcile is queued for default/busybox-cronjob
// 4     Reconcile runs and lists child Jobs through the index, using key
//       busybox-cronjob
// 5     The finished Job lands in successfulJobs, and the status is updated

// 8. Things to remember
// ---------------------

// 1. It runs once at startup, not on every reconcile.
// 2. .metadata.controller is just a name chosen by the tutorial. It must match
//    between IndexField and the List call.
// 3. The index only includes Jobs whose controller owner is your CronJob. Jobs
//    with no owner or another kind of owner are skipped.
// 4. For triggers reconcile when a CronJob changes. Owns triggers it when an
//    owned Job changes.
// 5. Owns and the index both depend on the owner reference added by
//    SetControllerReference.
// 6. batchv1 in this file is your own API package, while kbatch is the
//    built-in Kubernetes batch package.

// 9. One-line summary
// -------------------

// SetupWithManager runs once at startup: it sets a real clock, builds an index
// that maps each CronJob name to the Jobs it owns, and tells the controller to
// run Reconcile whenever a CronJob or one of its owned Jobs changes.
