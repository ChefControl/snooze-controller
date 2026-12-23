package controller

import (
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	"snooze/controller/internal/api"
)

// jobReasons lists the jobs that need this machine: every unfinished one that names it or has a pod on
// it. Other jobs never wake a machine by surprise, because Kubernetes places no pods on one that sleeps.
// But a pod whose placing had already begun can arrive just as the machine is suspended. It would be
// frozen, so it brings the machine back.
func (c *Controller) jobReasons(n *corev1.Node, state State, jobs map[string]*batchv1.Job, pods []corev1.Pod) []api.Because {
	var out []api.Because
	here := jobPods(pods, state == Awake)
	for key, j := range jobs {
		if c.unfinished(j) && (names(&j.Spec.Template.Spec, n) || here[key]) {
			out = append(out, api.Because{Job: key})
		}
	}
	return out
}

// jobEnded says why a job no longer needs the machine; empty while it does.
func (c *Controller) jobEnded(key string, n *corev1.Node, jobs map[string]*batchv1.Job, pods []corev1.Pod) string {
	j := jobs[key]
	switch {
	case j == nil:
		return "the job is gone"
	case !c.unfinished(j):
		return "the job is over"
	// Between two tries a job has no pod at all, and the next one may well come back here.
	case !names(&j.Spec.Template.Spec, n) && !jobPods(pods, true)[key] && j.Status.Active > 0:
		return "the job runs somewhere else"
	}
	return ""
}

// unfinished: the job still has work to do, and isn't one of snooze's own.
func (c *Controller) unfinished(j *batchv1.Job) bool {
	done, _ := finished(j)
	suspended := j.Spec.Suspend != nil && *j.Spec.Suspend
	own := j.Namespace == c.cfg.Namespace && j.Labels["app.kubernetes.io/name"] == ownJobLabel
	return !done && !suspended && !own
}

// names: the pod spec asks for exactly this machine.
func names(s *corev1.PodSpec, n *corev1.Node) bool {
	host := s.NodeSelector[corev1.LabelHostname]
	return s.NodeName == n.Name || host != "" && (host == n.Labels[corev1.LabelHostname] || host == n.Name)
}

// jobPods lists the jobs with a live pod among pods, as namespace/name. Pods that are being deleted only
// count with leaving: on a machine that is down they stay listed, although their work goes on elsewhere.
func jobPods(pods []corev1.Pod, leaving bool) map[string]bool {
	out := map[string]bool{}
	for _, p := range pods {
		if api.Over(&p) || p.DeletionTimestamp != nil && !leaving {
			continue
		}
		for _, o := range p.OwnerReferences {
			if o.Kind == "Job" {
				out[p.Namespace+"/"+o.Name] = true
			}
		}
	}
	return out
}
