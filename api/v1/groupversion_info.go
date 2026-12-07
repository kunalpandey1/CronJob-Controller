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

// Package v1 contains API Schema definitions for the batch v1 API group.
// +kubebuilder:object:generate=true
// +groupName=batch.tutorial.kubebuilder.io
package v1

// groupversion_info.go contains common metadata about the group-version:

// groupversion_info.go is a small generated file in api/v1/ that declares the
// identity of your API group and version, and creates the SchemeBuilder
// you've been seeing. It's created once per group-version
// (so if you add another kind in the same group/version, it isn't regenerated).

// First, we have some package-level markers that denote that there are Kubernetes
// objects in this package, and that this package represents
// the group batch.tutorial.kubebuilder.io. The object generator makes use of the
// former, while the latter is used by the CRD generator to generate the right
// metadata for the CRDs it creates from this package.

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	// Then, we have the commonly useful variables that help us set up our Scheme. Since we need to use all the types in this package in our controller, it’s helpful (and the convention) to have a convenient method to add all the types to some other Scheme. SchemeBuilder makes this easy for us.
	// SchemeGroupVersion is group version used to register these objects.
	// This name is used by applyconfiguration generators (e.g. controller-gen).
	SchemeGroupVersion = schema.GroupVersion{Group: "batch.tutorial.kubebuilder.io", Version: "v1"}

	// GroupVersion is an alias for SchemeGroupVersion, for backward compatibility.
	GroupVersion = SchemeGroupVersion

	// SchemeBuilder is used to add go types to the GroupVersionKind scheme.
	SchemeBuilder = runtime.NewSchemeBuilder(func(scheme *runtime.Scheme) error {
		metav1.AddToGroupVersion(scheme, SchemeGroupVersion)
		return nil
	})

	// AddToScheme adds the types in this group-version to the given scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)

// The +kubebuilder:object:generate=true marker tells make generate to create DeepCopy methods for this package.
// The +groupName marker tells make manifests which API group to put in the CRD YAML.
// GroupVersion: the group + version pair. This is where batch.tutorial.kubebuilder.io/v1 comes from. The group name is your --group flag joined with the --domain you gave at kubebuilder init.
// SchemeBuilder: the object that collects type registrations. This is what SchemeBuilder.Register(&CronJob{}, &CronJobList{}) in cronjob_types.go adds to.
// AddToScheme: the function you call in main.go (batchv1.AddToScheme(scheme)) to apply everything collected by the builder.

// GroupVersion is simply a pair: API group + API version, combined into one identifier. It's what appears in the apiVersion: field of every Kubernetes YAML.

// apiVersion: batch.tutorial.kubebuilder.io/v1
// kind: CronJob

// Here:

// Group = batch.tutorial.kubebuilder.io
// Version = v1
// GroupVersion = batch.tutorial.kubebuilder.io/v1
