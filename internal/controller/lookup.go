package controller

import (
	"context"
	"encoding/json"
	"fmt"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"snooze/controller/internal/api"
	"snooze/controller/internal/netcard"
)

const annoBoot = "snooze/boot-id" // on a lookup Job, and on a machine once that boot was looked up

func lookupJobName(node string) string { return "snooze-lookup-" + node }

// lookupMAC finds a machine's MAC address with a Job on the machine itself, once per boot. Waking from
// sleep keeps the boot ID, so nothing runs then. It reports whether the lookup is still going on.
func (c *Controller) lookupMAC(ctx context.Context, n *corev1.Node) (bool, error) {
	boot := n.Status.NodeInfo.BootID
	if boot == "" || n.Annotations[annoBoot] == boot {
		return false, nil
	}
	job, err := c.kube.GetJob(ctx, lookupJobName(n.Name))
	if err != nil {
		return false, err
	}
	if job == nil {
		err := c.kube.CreateJob(ctx, c.kube.lookupJob(n.Name, boot))
		if apierrors.IsAlreadyExists(err) {
			err = nil // the one of an earlier boot is still being deleted
		}
		return true, err
	}
	if job.Annotations[annoBoot] != boot {
		return true, c.kube.DeleteJob(ctx, job.Name)
	}
	done, failed := finished(job)
	if !done {
		return true, nil
	}
	// The Job may have finished only after the pods were listed.
	pods, err := c.kube.PodsOnNode(ctx, n.Name)
	if err != nil {
		return true, err
	}
	annos := map[string]any{annoBoot: boot}
	card, lookupErr := lookupResult(job, pods)
	if failed {
		lookupErr = fmt.Errorf("job %s failed", job.Name)
	}
	switch {
	case lookupErr != nil:
		c.kube.Event(ctx, n, corev1.EventTypeWarning, "MACLookupFailed",
			fmt.Sprintf("Could not find its MAC address (%v); keeping the last known one (%q)", lookupErr, api.MAC(n.Annotations)))
	default:
		annos[api.AnnoFoundMAC] = card.MAC
		logf("%s: found MAC address of %s", n.Name, card.Interface)
		if card.WiFi {
			c.kube.Event(ctx, n, corev1.EventTypeWarning, "OnlyWiFi",
				fmt.Sprintf("Only Wi-Fi (%s) leads to the router; waking over Wi-Fi is often unreliable", card.Interface))
		}
	}
	// The result first and the Job's deletion last, so a crash in between only repeats the deletion.
	if err := c.kube.patchNode(ctx, n.Name, nodePatch{annos: annos}); err != nil {
		return true, err
	}
	c.wakeLoop() // the next pass sees the address
	return true, c.kube.DeleteJob(ctx, job.Name)
}

// lookupResult reads what the Job's pod left in its termination message. It comes from the machine, so
// it is checked like any other input.
func lookupResult(job *batchv1.Job, pods []corev1.Pod) (netcard.Card, error) {
	for i := range pods {
		p := &pods[i]
		if !metav1.IsControlledBy(p, job) || p.Status.Phase != corev1.PodSucceeded {
			continue
		}
		for _, s := range p.Status.ContainerStatuses {
			if s.State.Terminated == nil {
				continue
			}
			var card netcard.Card
			if err := json.Unmarshal([]byte(s.State.Terminated.Message), &card); err != nil {
				return card, fmt.Errorf("unreadable result: %w", err)
			}
			mac, err := netcard.ParseMAC(card.MAC)
			card.MAC = mac
			return card, err
		}
	}
	return netcard.Card{}, fmt.Errorf("no result from job %s", job.Name)
}

// finished: the job completed or failed for good.
func finished(j *batchv1.Job) (done, failed bool) {
	for _, c := range j.Status.Conditions {
		if c.Status == corev1.ConditionTrue && (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) {
			return true, c.Type == batchv1.JobFailed
		}
	}
	return false, false
}

// lookupJob only reads /sys and /proc in the host's network. It has no privileges and no service
// account token.
func (k *Kube) lookupJob(node, boot string) *batchv1.Job {
	no, yes, retries, limit, ttl, user := false, true, int32(2), int64(300), int32(3600), int64(65532)
	j := k.ownJob(lookupJobName(node), node, corev1.PodSpec{
		HostNetwork: true,
		Containers: []corev1.Container{{
			Name:            "lookup",
			Image:           k.cfg.NodeImage,
			ImagePullPolicy: corev1.PullIfNotPresent,
			Command:         []string{"/snooze-lookup"},
			SecurityContext: &corev1.SecurityContext{RunAsNonRoot: &yes, RunAsUser: &user, AllowPrivilegeEscalation: &no, ReadOnlyRootFilesystem: &yes,
				Capabilities:   &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}},
		}},
	})
	j.Annotations = map[string]string{annoBoot: boot}
	j.Spec.BackoffLimit, j.Spec.ActiveDeadlineSeconds, j.Spec.TTLSecondsAfterFinished = &retries, &limit, &ttl
	return j
}
