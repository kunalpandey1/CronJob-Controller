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
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	batchv1alpha1 "tutorial.kubebuilder.io/project/api/v1alpha1"
)

var _ = Describe("Kunal Controller", func() {
	Context("When reconciling a resource", func() {
		const (
			resourceName      = "test-resource"
			resourceNamespace = "default"
		)

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: resourceNamespace,
		}
		kunal := &batchv1alpha1.Kunal{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind Kunal")
			err := k8sClient.Get(ctx, typeNamespacedName, kunal)
			if err != nil && errors.IsNotFound(err) {
				resource := &batchv1alpha1.Kunal{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: resourceNamespace,
					},
					// TODO(user): Specify other spec details if needed.
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			// TODO(user): Cleanup logic after each test, like removing the resource instance.
			resource := &batchv1alpha1.Kunal{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance Kunal")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})
		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &KunalReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			// TODO(user): Add more specific assertions depending on your controller's reconciliation logic.
			// Example: If you expect a certain status condition after reconciliation, verify it here.
		})
	})
})

func TestKunalUpdatesExistingSecret(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	g.Expect(batchv1alpha1.AddToScheme(scheme.Scheme)).To(Succeed())
	key := types.NamespacedName{Namespace: "default", Name: "kunal-demo"}
	kunal := &batchv1alpha1.Kunal{
		ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
		Spec:       batchv1alpha1.KunalSpec{Name: "updated"},
		Status:     batchv1alpha1.KunalStatus{Ready: true},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name + "-secret"},
		Data:       map[string][]byte{"name": []byte("test"), "other": []byte("preserve")},
	}
	c := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(kunal, secret).Build()
	r := &KunalReconciler{Client: c, Scheme: c.Scheme()}
	_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(c.Get(ctx, types.NamespacedName{Namespace: key.Namespace, Name: secret.Name}, secret)).To(Succeed())
	g.Expect(string(secret.Data["name"])).To(Equal("updated"))
	g.Expect(string(secret.Data["other"])).To(Equal("preserve"))
}
