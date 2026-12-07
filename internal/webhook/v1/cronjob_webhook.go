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

package v1

import (
	"context"

	"github.com/robfig/cron"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	validationutils "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	batchv1 "tutorial.kubebuilder.io/project/api/v1"
)

// nolint:unused
// log is for logging in this package.
var cronjoblog = logf.Log.WithName("cronjob-resource")

// SetupCronJobWebhookWithManager registers the webhook for CronJob in the manager.
func SetupCronJobWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &batchv1.CronJob{}).
		WithValidator(&CronJobValidator{}).
		WithDefaulter(&CronJobDefaulter{
			DefaultConcurrencyPolicy:          batchv1.AllowConcurrent,
			DefaultSuspend:                    false,
			DefaultSuccessfulJobsHistoryLimit: 3,
			DefaultFailedJobsHistoryLimit:     1,
		}).
		Complete()
}

// TODO(user): EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!

// +kubebuilder:webhook:path=/mutate-batch-tutorial-kubebuilder-io-v1-cronjob,mutating=true,failurePolicy=fail,sideEffects=None,groups=batch.tutorial.kubebuilder.io,resources=cronjobs,verbs=create;update,versions=v1,name=mcronjob-v1.kb.io,admissionReviewVersions=v1

// CronJobDefaulter struct is responsible for setting default values on the custom resource of the
// Kind CronJob when those are created or updated.
//
// NOTE: The +kubebuilder:object:generate=false marker prevents controller-gen from generating DeepCopy methods,
// as it is used only for temporary operations and does not need to be deeply copied.
type CronJobDefaulter struct {

	// Default values for various CronJob fields
	DefaultConcurrencyPolicy          batchv1.ConcurrencyPolicy
	DefaultSuspend                    bool
	DefaultSuccessfulJobsHistoryLimit int32
	DefaultFailedJobsHistoryLimit     int32
}

// Default implements admission.Defaulter so a webhook will be registered for the Kind CronJob.
func (d *CronJobDefaulter) Default(_ context.Context, obj *batchv1.CronJob) error {
	cronjoblog.Info("Defaulting for CronJob", "name", obj.GetName())

	// Set default values
	d.applyDefaults(obj)
	return nil
}

// applyDefaults applies default values to CronJob fields.
func (d *CronJobDefaulter) applyDefaults(cronJob *batchv1.CronJob) {
	if cronJob.Spec.ConcurrencyPolicy == "" {
		cronJob.Spec.ConcurrencyPolicy = d.DefaultConcurrencyPolicy
	}
	if cronJob.Spec.Suspend == nil {
		cronJob.Spec.Suspend = new(bool)
		*cronJob.Spec.Suspend = d.DefaultSuspend
	}
	if cronJob.Spec.SuccessfulJobsHistoryLimit == nil {
		cronJob.Spec.SuccessfulJobsHistoryLimit = new(int32)
		*cronJob.Spec.SuccessfulJobsHistoryLimit = d.DefaultSuccessfulJobsHistoryLimit
	}
	if cronJob.Spec.FailedJobsHistoryLimit == nil {
		cronJob.Spec.FailedJobsHistoryLimit = new(int32)
		*cronJob.Spec.FailedJobsHistoryLimit = d.DefaultFailedJobsHistoryLimit
	}
}

// NOTE: If you want to customise the 'path', use the flags '--defaulting-path' or '--validation-path'.
// +kubebuilder:webhook:path=/validate-batch-tutorial-kubebuilder-io-v1-cronjob,mutating=false,failurePolicy=fail,sideEffects=None,groups=batch.tutorial.kubebuilder.io,resources=cronjobs,verbs=create;update;delete,versions=v1,name=vcronjob-v1.kb.io,admissionReviewVersions=v1

// CronJobValidator struct is responsible for validating the CronJob resource
// when it is created, updated, or deleted.
//
// NOTE: The +kubebuilder:object:generate=false marker prevents controller-gen from generating DeepCopy methods,
// as this struct is used only for temporary operations and does not need to be deeply copied.
type CronJobValidator struct {
	// TODO(user): Add more fields as needed for validation
}

// ValidateCreate implements admission.Validator so a webhook will be registered for the type CronJob.
func (v *CronJobValidator) ValidateCreate(_ context.Context, obj *batchv1.CronJob) (admission.Warnings, error) {
	cronjoblog.Info("Validation for CronJob upon creation", "name", obj.GetName())

	return nil, validateCronJob(obj)
}

// ValidateUpdate implements admission.Validator so a webhook will be registered for the type CronJob.
func (v *CronJobValidator) ValidateUpdate(_ context.Context, _, newObj *batchv1.CronJob) (admission.Warnings, error) {
	cronjoblog.Info("Validation for CronJob upon update", "name", newObj.GetName())

	return nil, validateCronJob(newObj)
}

// ValidateDelete implements admission.Validator so a webhook will be registered for the type CronJob.
func (v *CronJobValidator) ValidateDelete(_ context.Context, obj *batchv1.CronJob) (admission.Warnings, error) {
	cronjoblog.Info("Validation for CronJob upon deletion", "name", obj.GetName())

	// TODO(user): fill in your validation logic upon object deletion.

	return nil, nil
}

// validateCronJob validates the fields of a CronJob object.
func validateCronJob(cronjob *batchv1.CronJob) error {
	var allErrs field.ErrorList
	if err := validateCronJobName(cronjob); err != nil {
		allErrs = append(allErrs, err)
	}
	if err := validateCronJobSpec(cronjob); err != nil {
		allErrs = append(allErrs, err)
	}
	if len(allErrs) == 0 {
		return nil
	}

	return apierrors.NewInvalid(
		schema.GroupKind{Group: "batch.tutorial.kubebuilder.io", Kind: "CronJob"},
		cronjob.Name, allErrs)
}

func validateCronJobSpec(cronjob *batchv1.CronJob) *field.Error {
	// The field helpers from the kubernetes API machinery help us return nicely
	// structured validation errors.
	return validateScheduleFormat(
		cronjob.Spec.Schedule,
		field.NewPath("spec").Child("schedule"))
}

func validateScheduleFormat(schedule string, fldPath *field.Path) *field.Error {
	if _, err := cron.ParseStandard(schedule); err != nil {
		return field.Invalid(fldPath, schedule, err.Error())
	}
	return nil
}

func validateCronJobName(cronjob *batchv1.CronJob) *field.Error {
	if len(cronjob.Name) > validationutils.DNS1035LabelMaxLength-11 {
		// The job name length is 63 characters like all Kubernetes objects
		// (which must fit in a DNS subdomain). The cronjob controller appends
		// a 11-character suffix to the cronjob (`-$TIMESTAMP`) when creating
		// a job. The job name length limit is 63 characters. Therefore cronjob
		// names must have length <= 63-11=52. If we don't validate this here,
		// then job creation will fail later.
		return field.Invalid(field.NewPath("metadata").Child("name"), cronjob.Name, "must be no more than 52 characters")
	}
	return nil
}

// Webhooks: what they are and how they fit your project
// =====================================================

// What a webhook is
// -----------------

// A webhook is a small web server inside your controller program. When
// someone runs kubectl apply on a CronJob, the Kubernetes API server calls
// your webhook first, before saving the CronJob. Your code can then:

// 1. Fill in missing values (called defaulting, or a mutating webhook).
// 2. Reject bad input (called validating).

// So it works on the CronJob before it is saved. The Reconcile code you
// studied works on it after it is saved.

// Order of events
// ---------------

// kubectl apply -> API server -> defaulting webhook -> validating webhook
//               -> saved in cluster -> Reconcile runs

// If the validating webhook returns an error, the CronJob is not saved,
// and the user sees the error right away.

// The relation with your project
// ------------------------------

// You've been studying cronjob_types.go, SetupWithManager and the reconcile
// code. The webhook is an optional extra on the same project, and it fixes
// two things you already noticed.

// 1. Defaulting fills the pointer fields
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

// You learned that fields like Suspend *bool and SuccessfulJobsHistoryLimit
// *int32 can be nil when the user doesn't write them. The defaulter fills
// them in:

// go
//     if cronJob.Spec.Suspend == nil {
//         cronJob.Spec.Suspend = new(bool)
//         *cronJob.Spec.Suspend = d.DefaultSuspend
//     }

// - new(bool) creates a new bool and returns a pointer to it.
// - *cronJob.Spec.Suspend = false sets the value it points to.

// Field                       Default set
// --------------------------  -----------
// ConcurrencyPolicy           Allow
// Suspend                     false
// SuccessfulJobsHistoryLimit  3
// FailedJobsHistoryLimit      1

// So the cleanup code (if cronJob.Spec.FailedJobsHistoryLimit != nil) now
// always finds a value, so history cleanup actually happens. Your
// isSuspended := Suspend != nil && *Suspend line still works, but Suspend
// will always be set.

// 2. Validation catches a bad schedule early
// ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

// Remember this in getNextSchedule:

// go
//     sched, err := cron.ParseStandard(cronJob.Spec.Schedule)

// and the Degraded=True (InvalidSchedule) condition when it fails. That is
// the late safety net: the bad CronJob is already saved, and the controller
// only finds out when it reconciles.

// The validator runs the same cron.ParseStandard check before saving, in
// validateScheduleFormat:

// go
//     if _, err := cron.ParseStandard(schedule); err != nil {
//         return field.Invalid(fldPath, schedule, err.Error())
//     }

// So a bad schedule never gets into the cluster.

// The pieces in the file
// ----------------------

// Piece                                  What it does
// -------------------------------------  -------------------------------------------
// kubebuilder create webhook ...         the command that generates the file
// --defaulting --programmatic-validation  internal/webhook/v1/cronjob_webhook.go and
//                                        registers the webhook in main.go

// SetupCronJobWebhookWithManager         like SetupWithManager, it runs once at
//                                        startup. It plugs in the validator and the
//                                        defaulter, with the default values

// // +kubebuilder:webhook:... markers    used by make manifests to generate the
//                                        webhook configuration YAML (which path,
//                                        which operations, mutating or not)

// CronJobDefaulter and its Default       fills in missing values. applyDefaults has
// method                                 the actual if nil checks

// CronJobValidator                       has ValidateCreate, ValidateUpdate and
//                                        ValidateDelete

// validateCronJob                        collects all errors into a list. If there
//                                        are none, returns nil. Otherwise returns
//                                        one combined "invalid" error

// validateCronJobName                    checks the name. The page you pasted ends
//                                        before this code

// validateCronJobSpec and                check the schedule text with the same cron
// validateScheduleFormat                 parser the controller uses

// ValidateDelete does nothing here (return nil, nil), and ValidateCreate
// and ValidateUpdate share the same check.

// batchv1 in this file is your own api/v1 package, the same alias you saw
// in main.go.

// Dry run 1: defaulting
// ---------------------

// The user applies this YAML, writing only the schedule and the job template:

// yaml
//     spec:
//       schedule: "*/5 * * * *"
//       jobTemplate: ...

// Step  What happens
// ----  -------------------------------------------------------------------
// 1     The API server calls the defaulting webhook
// 2     applyDefaults: ConcurrencyPolicy == "", so it is set to Allow
// 3     Suspend == nil, so it is set to false
// 4     SuccessfulJobsHistoryLimit == nil, so it is set to 3
// 5     FailedJobsHistoryLimit == nil, so it is set to 1
// 6     The changed CronJob goes on to validation, then is saved

// What gets stored in the cluster:

// yaml
//     spec:
//       schedule: "*/5 * * * *"
//       concurrencyPolicy: Allow
//       suspend: false
//       successfulJobsHistoryLimit: 3
//       failedJobsHistoryLimit: 1
//       jobTemplate: ...

// If the user had written successfulJobsHistoryLimit: 0, the pointer is not
// nil, so the defaulter leaves it alone. This is the "nil means not written,
// 0 means chosen" idea from your notes.

// Dry run 2: validation rejects a bad schedule
// --------------------------------------------

// The user applies schedule: "banana".

// Step  What happens
// ----  -------------------------------------------------------------------
// 1     The defaulting webhook fills the other fields
// 2     ValidateCreate calls validateCronJob
// 3     validateScheduleFormat: cron.ParseStandard("banana") fails
// 4     It returns a field error for spec.schedule
// 5     validateCronJob wraps it into one "invalid" error
// 6     The API server refuses to save it

// The user sees an error on the screen, something like:

//     The CronJob "busybox-cronjob" is invalid: spec.schedule: Invalid value: "banana": ...

// The controller never sees this CronJob, so InvalidSchedule never needs to
// happen for it.

// Dry run 3: a valid CronJob
// --------------------------

// Step        Result
// ----------  ------------------------------------------------
// Defaulting  fills in missing values
// Validation  ParseStandard("*/5 * * * *") works, so no errors
// API server  saves it
// Controller  Reconcile runs as in your earlier dry runs

// Does the controller need it?
// ----------------------------

// No. As far as I know, your controller works without webhooks. It already
// has its own safety nets: nil checks on the pointer fields, and the
// InvalidSchedule condition. Webhooks make things cleaner and earlier.

// One practical point: as far as I know, webhooks need a TLS certificate,
// and the Kubebuilder scaffold normally uses cert-manager for it. That makes
// them harder to run on a local cluster. The tutorial does it, but it isn't
// needed for basic controller learning.
