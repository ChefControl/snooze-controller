package api

import (
	"context"
	"encoding/json"
	"log"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

// Client reads and writes snooze's objects.
type Client struct{ Dynamic dynamic.Interface }

// From converts an object from the dynamic client or an informer to T.
func From[T any](obj any) (*T, error) {
	out := new(T)
	return out, runtime.DefaultUnstructuredConverter.FromUnstructured(obj.(*unstructured.Unstructured).Object, out)
}

// Request converts a wake request. The API server accepts a few times that Go can't read. Then the
// request counts without them, so its machine stays awake.
func Request(obj any) (*WakeRequest, error) {
	r, err := From[WakeRequest](obj)
	if err != nil {
		u := obj.(*unstructured.Unstructured).DeepCopy()
		unstructured.RemoveNestedField(u.Object, "spec", "until")
		unstructured.RemoveNestedField(u.Object, "status", "lastActive")
		log.Printf("wake request %s: ignoring its times: %v", u.GetName(), err)
		return From[WakeRequest](u)
	}
	return r, nil
}

// Policy converts a wake policy. A duration that can't be read counts as the default.
func Policy(obj any) (*WakePolicy, error) {
	p, err := From[WakePolicy](obj)
	if err != nil {
		u := obj.(*unstructured.Unstructured).DeepCopy()
		unstructured.RemoveNestedField(u.Object, "spec", "quietTime")
		unstructured.RemoveNestedField(u.Object, "spec", "busyProbe", "interval")
		log.Printf("wake policy %s/%s: using the default times: %v", u.GetNamespace(), u.GetName(), err)
		if p, err = From[WakePolicy](u); err != nil {
			return nil, err
		}
		p.Spec.QuietTime.Duration = 20 * time.Minute
		if p.Spec.BusyProbe != nil {
			p.Spec.BusyProbe.Interval.Duration = 30 * time.Second
		}
	}
	// The last use is written in whole seconds, so nothing shorter can be told apart.
	p.Spec.QuietTime.Duration = max(p.Spec.QuietTime.Duration, time.Second)
	return p, nil
}

// all converts a list. One object that can't be read must not stop the others.
func all[T any](l *unstructured.UnstructuredList, convert func(any) (*T, error)) []T {
	out := make([]T, 0, len(l.Items))
	for i := range l.Items {
		t, err := convert(&l.Items[i])
		if err != nil {
			log.Printf("%s %s: %v", l.Items[i].GetKind(), l.Items[i].GetName(), err)
			continue
		}
		out = append(out, *t)
	}
	return out
}

func (c Client) ListRequests(ctx context.Context) ([]WakeRequest, error) {
	l, err := c.Dynamic.Resource(WakeRequests).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	return all(l, Request), nil
}

func (c Client) ListPolicies(ctx context.Context) ([]WakePolicy, error) {
	l, err := c.Dynamic.Resource(WakePolicies).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	return all(l, Policy), nil
}

func (c Client) CreateRequest(ctx context.Context, r *WakeRequest) (*WakeRequest, error) {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(r)
	if err != nil {
		return nil, err
	}
	u, err := c.Dynamic.Resource(WakeRequests).Create(ctx, &unstructured.Unstructured{Object: m}, metav1.CreateOptions{})
	if err != nil {
		return nil, err
	}
	return From[WakeRequest](u)
}

// DeleteRequest deletes the request as it was read. If it changed since, for instance because the
// service was used again, that is a conflict and it stays.
func (c Client) DeleteRequest(ctx context.Context, r *WakeRequest) error {
	pre := &metav1.Preconditions{UID: &r.UID}
	if r.ResourceVersion != "" {
		pre.ResourceVersion = &r.ResourceVersion
	}
	return c.Dynamic.Resource(WakeRequests).Delete(ctx, r.Name, metav1.DeleteOptions{Preconditions: pre})
}

// PatchStatus merges only the fields set in s, so the controller and the activator can each write
// their own without overwriting the other's.
func (c Client) PatchStatus(ctx context.Context, name string, s WakeRequestStatus) error {
	body, err := json.Marshal(map[string]any{"status": s})
	if err != nil {
		return err
	}
	_, err = c.Dynamic.Resource(WakeRequests).Patch(ctx, name, types.MergePatchType, body, metav1.PatchOptions{}, "status")
	return err
}

// AnnotateRequest sets one annotation.
func (c Client) AnnotateRequest(ctx context.Context, name, key, value string) error {
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": map[string]string{key: value}}})
	if err != nil {
		return err
	}
	_, err = c.Dynamic.Resource(WakeRequests).Patch(ctx, name, types.MergePatchType, body, metav1.PatchOptions{})
	return err
}
