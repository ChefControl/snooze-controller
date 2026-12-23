package api

import (
	"context"
	"encoding/json"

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

func fromList[T any](l *unstructured.UnstructuredList) ([]T, error) {
	out := make([]T, 0, len(l.Items))
	for i := range l.Items {
		t, err := From[T](&l.Items[i])
		if err != nil {
			return nil, err
		}
		out = append(out, *t)
	}
	return out, nil
}

func (c Client) ListRequests(ctx context.Context) ([]WakeRequest, error) {
	l, err := c.Dynamic.Resource(WakeRequests).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	return fromList[WakeRequest](l)
}

func (c Client) ListPolicies(ctx context.Context) ([]WakePolicy, error) {
	l, err := c.Dynamic.Resource(WakePolicies).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	return fromList[WakePolicy](l)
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
