package controller

import (
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"snooze/controller/internal/api"
)

// job adds a job in namespace apps. host is its node selector, if any.
func (w *world) job(name, host string) {
	w.t.Helper()
	j := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "apps"}}
	if host != "" {
		j.Spec.Template.Spec.NodeSelector = map[string]string{corev1.LabelHostname: host}
	}
	_, err := w.cs.BatchV1().Jobs("apps").Create(ctx, j, metav1.CreateOptions{})
	check(w.t, err)
}

func (w *world) jobStatus(name string, active int32, cond batchv1.JobConditionType) {
	w.t.Helper()
	j, err := w.cs.BatchV1().Jobs("apps").Get(ctx, name, metav1.GetOptions{})
	check(w.t, err)
	j.Status.Active = active
	if cond != "" {
		j.Status.Conditions = []batchv1.JobCondition{{Type: cond, Status: corev1.ConditionTrue}}
	}
	_, err = w.cs.BatchV1().Jobs("apps").UpdateStatus(ctx, j, metav1.UpdateOptions{})
	check(w.t, err)
}

func (w *world) jobPod(ns, job string, phase corev1.PodPhase) *corev1.Pod {
	w.t.Helper()
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: job + "-x", Namespace: ns, OwnerReferences: []metav1.OwnerReference{{Kind: "Job", Name: job}}},
		Spec: corev1.PodSpec{NodeName: "gpu"}, Status: corev1.PodStatus{Phase: phase}}
	check(w.t, w.cs.Tracker().Add(p))
	return p
}

func (w *world) dropPod(p *corev1.Pod) {
	w.t.Helper()
	check(w.t, w.cs.CoreV1().Pods(p.Namespace).Delete(ctx, p.Name, metav1.DeleteOptions{}))
}

// A job that names the machine wakes it, and keeps it awake until the job is over, however it ends.
func TestJobWakesItsMachine(t *testing.T) {
	for _, end := range []string{"complete", "failed", "deleted", "suspended"} {
		t.Run(end, func(t *testing.T) {
			w := newWorld(t)
			w.sleep()
			w.job("train", "gpu")
			w.run(5 * time.Second)
			w.want(Waking, "a job names it")
			if b := w.requests()[0].Spec.Because; b != (api.Because{Job: "apps/train"}) {
				t.Errorf("because %+v", b)
			}
			w.silent = false
			w.run(10 * time.Second)
			w.jobStatus("train", 1, "")
			w.run(5 * time.Hour)
			w.want(Awake, "the job isn't over")

			switch end {
			case "complete":
				w.jobStatus("train", 0, batchv1.JobComplete)
			case "failed":
				w.jobStatus("train", 0, batchv1.JobFailed)
			case "deleted":
				check(t, w.cs.BatchV1().Jobs("apps").Delete(ctx, "train", metav1.DeleteOptions{}))
			case "suspended":
				j, err := w.cs.BatchV1().Jobs("apps").Get(ctx, "train", metav1.GetOptions{})
				check(t, err)
				yes := true
				j.Spec.Suspend = &yes
				_, err = w.cs.BatchV1().Jobs("apps").Update(ctx, j, metav1.UpdateOptions{})
				check(t, err)
			}
			w.run(5 * time.Second)
			if len(w.requests()) != 0 {
				t.Fatal("the request outlived the job")
			}
			w.run(time.Minute + 5*time.Second)
			w.want(Snoozing, "the job is over")
		})
	}
}

func TestOtherJobsNeverWakeButAreProtected(t *testing.T) {
	w := newWorld(t)
	w.job("backup", "")
	w.job("elsewhere", "another-machine")
	w.sleep()
	w.run(time.Hour)
	w.want(Snoozing, "no job names it")

	w.silent = false
	w.run(5 * time.Second) // switched on by hand
	w.want(Awake, "found running")
	p := w.jobPod("apps", "backup", corev1.PodRunning)
	w.jobStatus("backup", 1, "")
	w.run(3 * time.Hour)
	w.want(Awake, "a job landed on it")

	// Its pod failed, and the next try may come back here.
	w.dropPod(p)
	w.jobStatus("backup", 0, "")
	w.run(10 * time.Minute)
	w.want(Awake, "the job is between two tries")
	// It went somewhere else.
	w.jobStatus("backup", 1, "")
	w.run(5 * time.Second)
	if len(w.requests()) != 0 {
		t.Error("still held awake for a job on another machine")
	}
	w.run(time.Minute + 5*time.Second)
	w.want(Snoozing, "nothing on it is needed")
}

// The machine crashed under a job that didn't name it. The job isn't over, so the machine is needed.
func TestMachineCrashesUnderAJob(t *testing.T) {
	w := newWorld(t)
	w.job("backup", "")
	w.jobPod("apps", "backup", corev1.PodRunning)
	w.jobStatus("backup", 1, "")
	w.run(time.Minute)
	w.silent = true
	w.run(2 * time.Minute)
	w.want(Waking, "its job isn't over")
}

func TestOwnJobsNeverCount(t *testing.T) {
	w := newWorld(t)
	for _, j := range []*batchv1.Job{w.c.kube.suspendJob("gpu"), w.c.kube.lookupJob("gpu", "one")} {
		if w.c.unfinished(j) {
			t.Errorf("%s counts as a reason", j.Name)
		}
	}
	// The label alone is not enough: anyone can set it.
	j := w.c.kube.suspendJob("gpu")
	j.Namespace = "apps"
	if !w.c.unfinished(j) {
		t.Error("a job outside snooze's namespace was ignored")
	}
}
