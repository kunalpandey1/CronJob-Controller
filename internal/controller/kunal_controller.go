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
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	batchv1alpha1 "tutorial.kubebuilder.io/project/api/v1alpha1"
)

// KunalReconciler reconciles a Kunal object
type KunalReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=batch.tutorial.kubebuilder.io,resources=kunals,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch.tutorial.kubebuilder.io,resources=kunals/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=batch.tutorial.kubebuilder.io,resources=kunals/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the Kunal object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/reconcile
func (r *KunalReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// TODO(user): your logic here

	// k8s client
	//1. get the CR first
	var kunal batchv1alpha1.Kunal

	if err := r.Get(ctx, req.NamespacedName, &kunal); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// 2. call the secret api and list the secret in this namespace and check if the secret is already created or not
	var secretList corev1.SecretList
	if err := r.List(ctx, &secretList, client.InNamespace(req.Namespace)); err != nil {
		return ctrl.Result{}, err
	}

	secretName := kunal.Name + "-secret"
	var existing *corev1.Secret
	for i := range secretList.Items {
		if secretList.Items[i].Name == secretName {
			existing = &secretList.Items[i]
			break
		}
	}

	if existing == nil {
		// not found -> create
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      secretName,
				Namespace: kunal.Namespace,
			},
			Data: map[string][]byte{
				"name": []byte(kunal.Spec.Name),
			},
		}
		if err := r.Create(ctx, secret); err != nil {
			return ctrl.Result{}, err
		}
		log.Info("Secret created", "secret", secretName)
	} else if string(existing.Data["name"]) != kunal.Spec.Name {
		existing.Data = map[string][]byte{
			"name": []byte(kunal.Spec.Name),
		}
		if err := r.Update(ctx, existing); err != nil {
			return ctrl.Result{}, err
		}
		log.Info("Secret updated", "secret", secretName)
	}

	// 3. update the status of the CR to true
	if !kunal.Status.Ready {
		kunal.Status.Ready = true
		if err := r.Status().Update(ctx, &kunal); err != nil {
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *KunalReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&batchv1alpha1.Kunal{}).
		Named("kunal").
		Complete(r) // finishes building the controller and connects it to r, your *KunalReconciler.
}
