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
	batchv1 "k8s.io/api/batch/v1" // k8s.io/api/batch/v1 (batchv1) holds the types for the batch API group, which is about run-to-completion workloads: Job, CronJob (the built-in one), and JobSpec.
	corev1 "k8s.io/api/core/v1"   // k8s.io/api/core/v1 (corev1) holds the types for the core API group, the foundational objects in Kubernetes: Pod, Service, ConfigMap, Secret, Namespace, Node, PersistentVolumeClaim, and also helper types like ObjectReference, Container, and EnvVar.
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime" // It's the machinery that lets Kubernetes turn Go structs into JSON/YAML and back
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// CronJobSpec defines the desired state of CronJob
type CronJobSpec struct {

	// schedule in Cron format, see https://en.wikipedia.org/wiki/Cron.
	// We’ll use several markers (// +comment) to specify additional metadata. These will be used by controller-tools when generating our CRD manifest.
	// +kubebuilder:validation:MinLength=0
	// +required
	Schedule string `json:"schedule"` // The cron expression, like "*/1 * * * *"

	// startingDeadlineSeconds defines in seconds for starting the job if it misses scheduled
	// time for any reason.  Missed jobs executions will be counted as failed ones.
	// +optional
	// +kubebuilder:validation:Minimum=0
	StartingDeadlineSeconds *int64 `json:"startingDeadlineSeconds,omitempty"` // How many seconds late a job may start before it's counted as missed.

	// concurrencyPolicy specifies how to treat concurrent executions of a Job.
	// Valid values are:
	// - "Allow" (default): allows CronJobs to run concurrently;
	// - "Forbid": forbids concurrent runs, skipping next run if previous run hasn't finished yet;
	// - "Replace": cancels currently running job and replaces it with a new one
	// +optional
	// +kubebuilder:default:=Allow

	ConcurrencyPolicy ConcurrencyPolicy `json:"concurrencyPolicy,omitempty"` // What to do if the previous run is still going: Allow, Forbid, or Replace. It's a named string type rather than a bare string so the code can say ForbidConcurrent instead of a typo-prone "Forbid"

	// suspend tells the controller to suspend subsequent executions, it does
	// not apply to already started executions.  Defaults to false.
	// +optional
	Suspend *bool `json:"suspend,omitempty"` // If true, don't start new runs. So with *bool there are three states: nil(nothing set), true, false. plain bool can only say true or false

	// jobTemplate defines the job that will be created when executing a CronJob.
	// +required
	JobTemplate batchv1.JobTemplateSpec `json:"jobTemplate"` // The template for the Jobs to create. It reuses the built-in Kubernetes type, which already contains metadata plus a full JobSpec (and inside it a Pod template).

	// successfulJobsHistoryLimit defines the number of successful finished jobs to retain.
	// This is a pointer to distinguish between explicit zero and not specified.
	// +optional
	// +kubebuilder:validation:Minimum=0
	SuccessfulJobsHistoryLimit *int32 `json:"successfulJobsHistoryLimit,omitempty"` // How many finished Jobs to keep around before cleaning up the oldest.

	// failedJobsHistoryLimit defines the number of failed finished jobs to retain.
	// This is a pointer to distinguish between explicit zero and not specified.
	// +optional
	// +kubebuilder:validation:Minimum=0
	FailedJobsHistoryLimit *int32 `json:"failedJobsHistoryLimit,omitempty"`
}

// ConcurrencyPolicy describes how the job will be handled.
// Only one of the following concurrent policies may be specified.
// If none of the following policies is specified, the default one
// is AllowConcurrent.
// +kubebuilder:validation:Enum=Allow;Forbid;Replace

type ConcurrencyPolicy string

const (
	// AllowConcurrent allows CronJobs to run concurrently.
	AllowConcurrent ConcurrencyPolicy = "Allow"

	// ForbidConcurrent forbids concurrent runs, skipping next run if previous
	// hasn't finished yet.
	ForbidConcurrent ConcurrencyPolicy = "Forbid"

	// ReplaceConcurrent cancels currently running job and replaces it with a new one.
	ReplaceConcurrent ConcurrencyPolicy = "Replace"
)

// CronJobStatus defines the observed state of CronJob.
type CronJobStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// active defines a list of pointers to currently running jobs.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=10
	Active []corev1.ObjectReference `json:"active,omitempty"` // ObjectReference is the generic pointer to any k8s object like namespace of the object, name of the object. The Jobs currently running. ObjectReference is the generic "pointer to an object" type (kind, name, namespace, UID), so the status can point at Jobs without embedding them.

	// lastScheduleTime defines when was the last time the job was successfully scheduled.
	// +optional
	LastScheduleTime *metav1.Time `json:"lastScheduleTime,omitempty"` // When a Job was last created.

	// For Kubernetes API conventions, see:
	// https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md#typical-status-properties

	// conditions represent the current state of the CronJob resource.
	// Each condition has a unique type and reflects the status of a specific aspect of the resource.
	//
	// Standard condition types include:
	// - "Available": the resource is fully functional
	// - "Progressing": the resource is being created or updated
	// - "Degraded": the resource failed to reach or maintain its desired state
	//
	// The status of each condition is one of True, False, or Unknown.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"` // The standard Kubernetes status-condition list (type, status, reason, message, lastTransitionTime).
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
//
// # CronJob is the Schema for the cronjobs API
//
// CronJob is our root type, and describes the CronJob kind.
// Like all Kubernetes objects, it contains TypeMeta (which describes API version and Kind), and also contains ObjectMeta,
// which holds things like name, namespace, and labels.
type CronJob struct {
	metav1.TypeMeta `json:",inline"` // metav1.TypeMeta carries apiVersion and kind. It's what tells the API server "this is a CronJob in group/version batch.tutorial.kubebuilder.io/v1". You embed it with json:",inline" so those two fields appear at the top level of the YAML rather than nested under a TypeMeta key.

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"` // metav1.ObjectMeta is the metadata: block: name, namespace, labels, annotations, uid, creationTimestamp, finalizers, ownerReferences, and so on. Every object has one.

	// spec defines the desired state of CronJob
	// +required
	Spec CronJobSpec `json:"spec"`

	// status defines the observed state of CronJob
	// +optional
	Status CronJobStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// CronJobList contains a list of CronJob
// CronJobList is simply a container for multiple CronJobs
type CronJobList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []CronJob `json:"items"`
}

//Finally, we add the Go types to the API group. This allows us to add the
// types in this API group to any Scheme.

// It tells the Kubernetes Scheme (a type registry) that CronJob and CronJobList
// exist and belong to your group/version. Without this, the client and
// API machinery can't turn JSON from the API server into Go structs, or
// Go structs back into JSON, because they don't know which Go
// type matches kind: CronJob.

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error { // maps go types to groupversionkind (gvk) and back. the scheme is how the client knows which Go struct to decode it into
		s.AddKnownTypes(SchemeGroupVersion, &CronJob{}, &CronJobList{})
		return nil
	})
}

// The big idea: Spec vs Status
// ============================

// Struct         Who writes it     Meaning
// -------------  ----------------  ----------------------------------------------
// CronJobSpec    you (in YAML)     the desired state: what you want
// CronJobStatus  the controller    the observed state: what is actually happening

// Gym analogy: Spec is your workout plan ("go every Monday, keep 3 old logs").
// Status is your logbook ("last visit: Wednesday, visit in progress: #2").
// You write the plan, and the logbook gets filled by watching what happens.

// CronJobSpec: your plan
// ======================

// Field                       Meaning
// --------------------------  --------------------------------------------------------
// Schedule                    cron expression, like */5 * * * *
// StartingDeadlineSeconds     how late a run may start before it counts as missed
// ConcurrencyPolicy           if the previous Job is still running: Allow, Forbid or
//                             Replace
// Suspend                     if true, don't start new runs
// JobTemplate                 the blueprint of the Job to create each time
// SuccessfulJobsHistoryLimit  how many finished Jobs to keep
// FailedJobsHistoryLimit      how many failed Jobs to keep

// The * fields (*int64, *bool, *int32) can be nil, meaning "the user didn't say
// anything." That is the pointer explanation you already have in your notes.

// ConcurrencyPolicy: a named string
// =================================

// go
// type ConcurrencyPolicy string
// const ( AllowConcurrent ... = "Allow"; ForbidConcurrent = "Forbid"; ReplaceConcurrent = "Replace" )

// It's still a string underneath, but naming it lets the code say ForbidConcurrent
// instead of a typo-prone "Forbid". The Enum=Allow;Forbid;Replace marker makes the
// API server reject any other value.

// CronJobStatus: the logbook
// ==========================

// Field             Meaning                                 Who fills it in your controller
// ----------------  --------------------------------------  ----------------------------------------------
// Active            ID cards (references) of running Jobs   the for _, activeJob := range activeJobs loop
// LastScheduleTime  when a Job was last created             mostRecentTime
// Conditions        standard status list (type, status,     later, if you use it
//                   reason, message)

/*




Let me drop the pointer talk for a second and look at the types themselves, because I think the confusion is about int32 vs int64, plus the *.

Part 1: int32 vs int64 (just a size)

They're both whole numbers. The only difference is how big a number they can hold:

int32 holds up to about 2 billion
int64 holds up to about 9 quintillion (a huge number)

That's it. We use int32 for small counts (how many old jobs to keep: 3, 5, 10). We use int64 for seconds, which can get big. Kubernetes just picked these as habits, and you could swap them and nothing would break.

Part 2: the * (an "optional" marker)

Read *int32 as "an int32 that might be missing."


SuccessfulJobsHistoryLimit *int32

means "a number, or nothing."

Why do we need "or nothing"? Because of a problem with plain numbers. Look at this field:


SuccessfulJobsHistoryLimit int32   // plain, no star

If the user doesn't write it in YAML, Go fills in 0. But 0 also means "keep zero old jobs". So Go can't tell:

user wrote successfulJobsHistoryLimit: 0 (they want to keep none)
user wrote nothing (they want the default, which is 3)

Both look like 0. That's a bug waiting to happen.

With the star:


SuccessfulJobsHistoryLimit *int32   // with star
What the user wrote	Value in Go
nothing	nil (empty)
0	pointer to 0
5	pointer to 5




 the core idea: the * adds one extra possible value, nil, meaning "the user didn't say anything."


What the user wrote	Value in Go	Meaning

replicas: 0		pointer to 0	"I want zero replicas" (a deliberate choice)
replicas: 3		pointer to 3	"I want three"
nothing	nil		"No opinion, apply the default"



*/

// YAML of a cronjob:-

// apiVersion: batch/v1
// kind: CronJob
// metadata:
//   name: busybox-cronjob
//   namespace: default

// spec:
//   # Run every five minutes.
//   schedule: "*/5 * * * *"

//   # Do not start a new Job if the previous one is still running.
//   concurrencyPolicy: Forbid

//   # Keep the three most recent successful Jobs.
//   successfulJobsHistoryLimit: 3

//   # Keep the most recent failed Job.
//   failedJobsHistoryLimit: 1

//   # Template used to create a Job at each scheduled time.
//   jobTemplate:
//     spec:
//       template:
//         spec:
//           containers:
//             - name: busybox
//               image: busybox:1.36
//               command:
//                 - /bin/sh
//                 - -c
//                 - 'echo "Hello from the BusyBox CronJob"; date'

//           # Required for a Job: Never or OnFailure.
//           restartPolicy: OnFailure

// # Example only: Kubernetes manages these fields.
// status:
//   lastScheduleTime: "2026-11-30T05:00:00Z"
//   lastSuccessfulTime: "2026-11-30T05:00:04Z"

// Kubernetes adds and updates the status section for the CronJob as it observes what is happening.

// You define the desired behavior in spec, such as the schedule and the container to run. After you create the CronJob, the Kubernetes CronJob controller manages its status.

// For example, after the CronJob runs, you might see:
// status:
//   lastScheduleTime: "2026-11-30T05:00:00Z"
//   lastSuccessfulTime: "2026-11-30T05:00:04Z"

// This tells you when a Job was last scheduled and when one last completed successfully. Before the CronJob has run, these fields may be absent.

// You can inspect the current status with:
// kubectl get cronjob busybox-cronjob -o yaml

// You don’t need to include status in the YAML you apply.
// This is similar to your EC2 operator: you write the custom resource’s
// spec, while the operator updates its status with details such
// as the instance ID and state.

// apiVersion: batch.tutorial.kubebuilder.io/v1
// kind: CronJob
// metadata:
//   name: busybox-cronjob
//   namespace: default
// spec:
//   schedule: "*/5 * * * *"
//   startingDeadlineSeconds: 60
//   concurrencyPolicy: Forbid
//   suspend: false
//   successfulJobsHistoryLimit: 3
//   failedJobsHistoryLimit: 1
//   jobTemplate:
//     spec:
//       template:
//         spec:
//           restartPolicy: OnFailure
//           containers:
//             - name: busybox
//               image: busybox:1.36
//               command:
//                 - /bin/sh
//                 - -c
//                 - |
//                   echo "Hello from the BusyBox CronJob"
//                   date

// Field									What it means

// successfulJobsHistoryLimit: 3			Keep the 3 most recent Jobs that succeeded.
// failedJobsHistoryLimit: 1				Keep the most recent Job that failed.

// For example, when a fourth Job succeeds, the controller deletes the oldest successful Job. When a second Job fails, it deletes the older failed Job.

// Field									What it means
// startingDeadlineSeconds: 60				If the controller misses a scheduled run, it has up to 60 seconds after the scheduled time to start the Job.
// 										    This limits how late it can start. Once started, the Job can run longer than 60 seconds.

// concurrencyPolicy: Forbid				Only one Job from this CronJob can run at a time. If the previous Job is still running, the controller lets
// 										   it continue and holds off on starting the next one.

// Example: Your CronJob runs every five minutes. At 10:05, the 10:00 Job is still running, so Forbid prevents the 10:05 Job from starting then.
// If the controller checks again at 10:05:30 and the previous Job has finished, it can still start the 10:05 Job. If it checks at 10:06:10,
// the 60-second deadline has passed, so it skips that run.
