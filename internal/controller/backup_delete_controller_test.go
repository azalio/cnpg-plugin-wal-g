/*
Copyright 2025 YANDEX LLC.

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
	"time"

	cnpgv1 "github.com/cloudnative-pg/cloudnative-pg/api/v1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/wal-g/cnpg-plugin-wal-g/api/v1beta1"
)

// setupDeadlineAwareFakeClient returns a fake client whose Update fails once the request
// context is done, like a real API client, which the plain fake client does not do.
func setupDeadlineAwareFakeClient(objs ...client.Object) client.Client {
	scheme := runtime.NewScheme()
	Expect(clientgoscheme.AddToScheme(scheme)).To(Succeed())
	Expect(v1beta1.AddToScheme(scheme)).To(Succeed())
	Expect(cnpgv1.AddToScheme(scheme)).To(Succeed())
	return fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objs...).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				return c.Update(ctx, obj, opts...)
			},
		}).
		Build()
}

func deletingBackupWithFinalizer(name, backupID string) *cnpgv1.Backup {
	backup := createTestBackup(name, "default", "test-cluster", backupID, true)
	now := metav1.Now()
	backup.Finalizers = append(backup.Finalizers, v1beta1.BackupFinalizerName)
	backup.DeletionTimestamp = &now
	return backup
}

var _ = Describe("BackupDeletionController", func() {
	var testCtx context.Context

	BeforeEach(func() {
		testCtx = context.Background()
	})

	It("removes the cleanup finalizer although the deletion context has already expired", func() {
		backup := deletingBackupWithFinalizer("expired-ctx-backup", "base_000000010000000100000001")
		fakeClient := setupDeadlineAwareFakeClient(backup)

		// The deletion context ran out while WAL-G was still deleting the physical backup.
		expiredCtx, cancel := context.WithDeadline(testCtx, time.Now().Add(-time.Second))
		defer cancel()

		// Using the expired context directly fails, which left Backups stuck in Terminating.
		Expect(removeBackupFinalizer(expiredCtx, backup.DeepCopy(), fakeClient)).To(MatchError(context.DeadlineExceeded))

		Expect(removeBackupFinalizerDetached(expiredCtx, backup, fakeClient)).To(Succeed())

		// With its last finalizer removed, the Backup that is being deleted is gone.
		err := fakeClient.Get(testCtx, client.ObjectKeyFromObject(backup), &cnpgv1.Backup{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})

	It("treats an already deleted Backup as done", func() {
		controller := NewBackupDeletionController(setupFakeBackupClient())
		err := controller.deleteWALGBackup(testCtx, client.ObjectKey{Namespace: "default", Name: "missing-backup"})
		Expect(err).NotTo(HaveOccurred())
	})

	It("reports ErrBackupSecretsPrefetch with the backup key when CustomCA is missing ca.crt", func() {
		backupConfig, s3Secret := createTestBackupConfig("test-backupconfig", "default")
		backupConfig.Spec.Storage.S3.CustomCA = &v1beta1.CustomCAReference{
			Kind: "ConfigMap",
			Name: "custom-ca",
			Key:  "ca.crt",
		}
		caCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "custom-ca",
				Namespace: "default",
			},
			Data: map[string]string{},
		}
		backup := deletingBackupWithFinalizer("missing-ca-backup", "base_000000010000000100000001")
		backup.Labels = map[string]string{v1beta1.BackupPgVersionLabelName: "17"}
		backup.Annotations = map[string]string{v1beta1.BackupAllDependentsAnnotationName: ""}

		fakeClient := setupFakeBackupClient(backupConfig, s3Secret, caCM, backup)
		controller := NewBackupDeletionController(fakeClient)

		err := controller.deleteWALGBackup(testCtx, client.ObjectKeyFromObject(backup))
		Expect(err).To(MatchError(ErrBackupSecretsPrefetch))
		Expect(err.Error()).To(ContainSubstring("default/missing-ca-backup"))
		Expect(err.Error()).To(ContainSubstring("ca.crt"))
		Expect(err.Error()).NotTo(ContainSubstring("deletionQueues"))

		stored := &cnpgv1.Backup{}
		Expect(fakeClient.Get(testCtx, client.ObjectKeyFromObject(backup), stored)).To(Succeed())
		Expect(stored.Finalizers).To(ContainElement(v1beta1.BackupFinalizerName))
	})

	It("reports ErrBackupSecretsPrefetch with the BackupConfig key when CustomCA is missing ca.crt", func() {
		backupConfig, s3Secret := createTestBackupConfig("test-backupconfig", "default")
		backupConfig.Finalizers = append(backupConfig.Finalizers, v1beta1.BackupConfigFinalizerName)
		backupConfig.Spec.Storage.S3.CustomCA = &v1beta1.CustomCAReference{
			Kind: "ConfigMap",
			Name: "custom-ca",
			Key:  "ca.crt",
		}
		caCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "custom-ca",
				Namespace: "default",
			},
			Data: map[string]string{},
		}

		fakeClient := setupFakeBackupClient(backupConfig, s3Secret, caCM)
		controller := NewBackupDeletionController(fakeClient)

		err := controller.deleteBackupConfig(testCtx, client.ObjectKeyFromObject(backupConfig))
		Expect(err).To(MatchError(ErrBackupSecretsPrefetch))
		Expect(err.Error()).To(ContainSubstring("default/test-backupconfig"))
		Expect(err.Error()).To(ContainSubstring("ca.crt"))

		stored := &v1beta1.BackupConfig{}
		Expect(fakeClient.Get(testCtx, client.ObjectKeyFromObject(backupConfig), stored)).To(Succeed())
		Expect(stored.Finalizers).To(ContainElement(v1beta1.BackupConfigFinalizerName))
	})

	It("deduplicates concurrent prefetch retries and cleans up pendingRetries on cancellation", func() {
		controller := NewBackupDeletionController(setupFakeBackupClient())
		controller.prefetchRetryInterval = 40 * time.Millisecond
		queueKey := "default/test-backupconfig"
		ch := make(chan DeletionRequest, 4)
		controller.deletionQueues[queueKey] = ch
		req := DeletionRequest{
			Type: ResourceTypeBackup,
			Key:  client.ObjectKey{Namespace: "default", Name: "dedup-backup"},
		}

		// Two calls before the timer fires must only enqueue one retry.
		queueCtx, cancel := context.WithCancel(testCtx)
		defer cancel()
		controller.schedulePrefetchRetry(queueCtx, queueKey, req)
		controller.schedulePrefetchRetry(queueCtx, queueKey, req)

		Eventually(ch, time.Second, 10*time.Millisecond).Should(Receive(Equal(req)))
		Consistently(ch, 100*time.Millisecond, 10*time.Millisecond).ShouldNot(Receive())

		controller.queueMX.Lock()
		_, stillPending := controller.pendingRetries[req]
		controller.queueMX.Unlock()
		Expect(stillPending).To(BeFalse())

		// Canceling the queue context before the timer fires drops the pendingRetries entry without enqueueing.
		cancelCtx, cancelTimer := context.WithCancel(testCtx)
		controller.schedulePrefetchRetry(cancelCtx, queueKey, req)
		cancelTimer()

		Eventually(func() bool {
			controller.queueMX.Lock()
			defer controller.queueMX.Unlock()
			_, exists := controller.pendingRetries[req]
			return exists
		}, time.Second, 10*time.Millisecond).Should(BeFalse())
		Consistently(ch, 80*time.Millisecond, 10*time.Millisecond).ShouldNot(Receive())
	})

	It("does not schedule a prefetch retry for non-prefetch deletion errors", func() {
		backupConfig, s3Secret := createTestBackupConfig("test-backupconfig", "default")
		backup := deletingBackupWithFinalizer("bad-label-backup", "base_000000010000000100000001")
		backup.Labels = map[string]string{v1beta1.BackupPgVersionLabelName: "not-a-number"}
		backup.Annotations = map[string]string{v1beta1.BackupAllDependentsAnnotationName: ""}

		fakeClient := setupFakeBackupClient(backupConfig, s3Secret, backup)
		controller := NewBackupDeletionController(fakeClient)
		controller.prefetchRetryInterval = 40 * time.Millisecond
		defer func() {
			controller.queueMX.Lock()
			for k, cancel := range controller.queueCtxCancels {
				cancel()
				delete(controller.queueCtxCancels, k)
				delete(controller.deletionQueues, k)
			}
			controller.queueMX.Unlock()
		}()

		Expect(controller.EnqueueBackupDeletion(testCtx, backup)).To(Succeed())

		// Give processDeletionQueue time to fail pgVersion parsing and confirm no retry is scheduled.
		Consistently(func() bool {
			controller.queueMX.Lock()
			defer controller.queueMX.Unlock()
			return len(controller.pendingRetries) == 0
		}, 150*time.Millisecond, 15*time.Millisecond).Should(BeTrue())
	})

	It("automatically retries queued Backup deletion after CustomCA ca.crt is restored", func() {
		backupConfig, s3Secret := createTestBackupConfig("test-backupconfig", "default")
		backupConfig.Spec.Retention.IgnoreForBackupDeletion = false
		backupConfig.Spec.Storage.S3.CustomCA = &v1beta1.CustomCAReference{
			Kind: "ConfigMap",
			Name: "custom-ca",
			Key:  "ca.crt",
		}
		caCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "custom-ca",
				Namespace: "default",
			},
			Data: map[string]string{},
		}
		backup := deletingBackupWithFinalizer("retry-ca-backup", "base_000000010000000100000001")
		backup.Labels = map[string]string{v1beta1.BackupPgVersionLabelName: "17"}
		backup.Annotations = map[string]string{v1beta1.BackupAllDependentsAnnotationName: ""}

		fakeClient := setupFakeBackupClient(backupConfig, s3Secret, caCM, backup)
		controller := NewBackupDeletionController(fakeClient)
		controller.prefetchRetryInterval = 50 * time.Millisecond
		defer func() {
			controller.queueMX.Lock()
			for k, cancel := range controller.queueCtxCancels {
				cancel()
				delete(controller.queueCtxCancels, k)
				delete(controller.deletionQueues, k)
			}
			controller.queueMX.Unlock()
		}()

		Expect(controller.EnqueueBackupDeletion(testCtx, backup)).To(Succeed())

		// While ca.crt is missing and IgnoreForBackupDeletion is false, the Backup keeps its cleanup finalizer.
		Consistently(func() bool {
			stored := &cnpgv1.Backup{}
			if err := fakeClient.Get(testCtx, client.ObjectKeyFromObject(backup), stored); err != nil {
				return false
			}
			return containsString(stored.Finalizers, v1beta1.BackupFinalizerName)
		}, 120*time.Millisecond, 20*time.Millisecond).Should(BeTrue())

		// Restore ca.crt and set IgnoreForBackupDeletion so the scheduled retry completes without shelling out to wal-g.
		caCM.Data["ca.crt"] = "-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n"
		Expect(fakeClient.Update(testCtx, caCM)).To(Succeed())
		Expect(fakeClient.Get(testCtx, client.ObjectKeyFromObject(backupConfig), backupConfig)).To(Succeed())
		backupConfig.Spec.Retention.IgnoreForBackupDeletion = true
		Expect(fakeClient.Update(testCtx, backupConfig)).To(Succeed())

		Eventually(func() bool {
			err := fakeClient.Get(testCtx, client.ObjectKeyFromObject(backup), &cnpgv1.Backup{})
			return apierrors.IsNotFound(err)
		}, 2*time.Second, 20*time.Millisecond).Should(BeTrue())
	})
})

var _ = Describe("BackupReconciler deletion retry", func() {
	It("requeues a Backup that is being deleted so a failed or postponed deletion is retried", func() {
		testCtx := context.Background()
		cluster := createTestCluster("test-cluster", "default")
		backupConfig, s3Secret := createTestBackupConfig("test-backupconfig", "default")
		// No backup ID: the physical backup does not exist, so deletion only removes the finalizer.
		backup := deletingBackupWithFinalizer("deleting-backup", "")

		fakeClient := setupFakeBackupClient(backupConfig, s3Secret, backup, cluster)
		reconciler := &BackupReconciler{
			Client:             fakeClient,
			Scheme:             fakeClient.Scheme(),
			DeletionController: NewBackupDeletionController(fakeClient),
		}

		result, err := reconciler.Reconcile(testCtx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(backup)})
		Expect(err).NotTo(HaveOccurred())
		Expect(result.RequeueAfter).To(Equal(DeletionRetryInterval))

		// The queued deletion removes the finalizer, after which the Backup is gone and a
		// later reconcile does not requeue it.
		Eventually(func() bool {
			err := fakeClient.Get(testCtx, client.ObjectKeyFromObject(backup), &cnpgv1.Backup{})
			return apierrors.IsNotFound(err)
		}, 5*time.Second, 50*time.Millisecond).Should(BeTrue())

		result, err = reconciler.Reconcile(testCtx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(backup)})
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(ctrl.Result{}))
	})
})
