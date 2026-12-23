#!/usr/bin/env bash
# Runs snooze in a throwaway kind cluster, with the real kubelet, kube-proxy, scheduler and endpoint
# controllers. The worker node plays the machine: "suspending" it stops its kubelet, and a wake signal
# for its MAC address starts it again. Nothing on this computer is ever suspended.
#
# Needs Go, docker, kind, kubectl and helm. It uses its own kubeconfig, and a cluster of its own that it deletes at the end.
set -euo pipefail
cd "$(dirname "$0")/../.."

cluster=snooze-e2e-$$ # never one that is already there
created=
machine=$cluster-worker
always_on=$cluster-control-plane
app_image=registry.k8s.io/e2e-test-images/agnhost:2.47
work=$(mktemp -d)
export KUBECONFIG=$work/kubeconfig

finish() {
  code=$?
  if [ $code -ne 0 ] && [ -n "$created" ]; then
    echo "=== failed ==="
    kubectl get nodes -L snooze/state -o wide || true
    kubectl describe node "$machine" | grep -E 'snooze|Ready|Taints|Unschedulable' || true
    kubectl get wakerequests,wakepolicies,services,endpointslices,pods,jobs -A || true
    kubectl get events -A --sort-by=.lastTimestamp | grep -v kube-system | tail -40 || true
    for app in snooze-controller snooze-activator snooze-relay snooze-job; do
      echo "--- $app"
      kubectl -n snooze-system logs -l app.kubernetes.io/name=$app --tail=60 || true
    done
    docker exec "$machine" journalctl -u fake-suspend -n 30 --no-pager || true
  fi
  if [ -n "$created" ]; then kind delete cluster --name "$cluster" || true; fi
  rm -rf "$work"
  exit $code
}
trap finish EXIT

say() { echo "=== $*"; }
# until_true <seconds> <what> <command...>
until_true() {
  local end=$((SECONDS + $1)) what=$2
  shift 2
  until "$@" >/dev/null 2>&1; do
    if [ $SECONDS -ge $end ]; then echo "timed out: $what"; return 1; fi
    sleep 1
  done
  echo "ok: $what"
}

say "cluster"
cat > "$work/kind.yaml" <<Y
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes: [{role: control-plane}, {role: worker}]
Y
if kind get clusters 2>/dev/null | grep -qx "$cluster"; then echo "there is already a cluster called $cluster"; exit 1; fi
created=yes
kind create cluster --name "$cluster" --config "$work/kind.yaml" --wait 120s
for name in controller node; do docker build -q --provenance=false --target "$name" -t "snooze-$name:e2e" .; done
kind load docker-image --name "$cluster" snooze-controller:e2e snooze-node:e2e
# The nodes pull the public images themselves: "kind load" fails on images for several platforms.
for node in "$always_on" "$machine"; do docker exec "$node" crictl pull "$app_image"; done

say "a harmless suspend on the worker"
CGO_ENABLED=0 GOOS=linux GOARCH=$(docker version -f '{{.Server.Arch}}') go build -o "$work/listen" ./test/kind/listen
docker cp -q "$work/listen" "$machine:/usr/local/bin/listen"
docker exec -i "$machine" sh -c 'cat > /usr/local/bin/fake-suspend && chmod +x /usr/local/bin/fake-suspend' <<'S'
#!/bin/bash
set -e
systemctl stop kubelet
echo "asleep"
/usr/local/bin/listen "$(cat /sys/class/net/eth0/address)"
systemctl start kubelet
S
docker exec -i "$machine" sh -c 'cat > /etc/systemd/system/fake-suspend.service && systemctl daemon-reload' <<'S'
[Unit]
Description=Stands in for suspend
[Service]
Type=oneshot
ExecStart=/usr/local/bin/fake-suspend
TimeoutStartSec=infinity
S
# "systemctl suspend" asks logind, which kind's nodes don't have. So this one command, exactly as the
# suspend job gives it, starts the stand-in instead. Everything else goes to the real systemctl.
docker exec -i "$machine" sh -c 'cat > /usr/local/bin/systemctl && chmod +x /usr/local/bin/systemctl' <<'S'
#!/bin/bash
if [ "$*" = "suspend --check-inhibitors=no" ]; then
  exec /usr/bin/systemctl start --no-block fake-suspend.service
fi
exec /usr/bin/systemctl "$@"
S
docker exec "$machine" systemctl cat fake-suspend.service >/dev/null

say "the app, before snooze"
kubectl create namespace demo
kubectl apply -f - <<Y
apiVersion: apps/v1
kind: Deployment
metadata: {name: app, namespace: demo}
spec:
  selector: {matchLabels: {app: app}}
  template:
    metadata: {labels: {app: app}}
    spec:
      nodeSelector: {kubernetes.io/hostname: $machine}
      tolerations:
        - {key: node.kubernetes.io/not-ready, operator: Exists, effect: NoExecute}
        - {key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute}
      containers:
        - name: app
          image: $app_image
          args: [netexec, --http-port=8080]
          readinessProbe: {httpGet: {path: /healthz, port: 8080}, periodSeconds: 2}
---
apiVersion: v1
kind: Service
metadata: {name: app, namespace: demo}
spec:
  selector: {app: app}
  ports: [{name: http, port: 80, targetPort: 8080}]
---
apiVersion: v1
kind: Pod
metadata: {name: caller, namespace: demo}
spec:
  nodeName: $always_on
  containers: [{name: caller, image: $app_image, args: [pause]}]
Y
kubectl -n demo rollout status deploy/app --timeout=90s
kubectl -n demo wait pod/caller --for=condition=Ready --timeout=60s
pod=$(kubectl -n demo get pods -l app=app -o jsonpath='{.items[0].metadata.name}')
call() { kubectl -n demo exec caller -- curl -sS --max-time "$1" http://app/hostname; }
reaches_app() { [ "$(call "$1")" = "$pod" ]; }
until_true 30 "the app answers" reaches_app 5

say "snooze"
helm install snooze charts/snooze-controller -n snooze-system --create-namespace \
  --set image.repository=snooze-controller --set nodeImage.repository=snooze-node --set image.tag=e2e \
  --set-string nodeSelector."kubernetes\.io/hostname"="$always_on" \
  --set config.SNOOZE_GRACE=5s --set config.SNOOZE_SETTLE=10s
kubectl -n snooze-system rollout status deploy/snooze-controller --timeout=90s
kubectl -n snooze-system rollout status deploy/snooze-activator --timeout=90s
kubectl apply -f - <<Y
apiVersion: snooze.chefcontrol.github.io/v1alpha1
kind: WakePolicy
metadata: {name: app, namespace: demo}
spec: {selector: {app: app}, service: app, quietTime: 5s}
Y
only_activator() {
  [ -z "$(kubectl -n demo get service app -o jsonpath='{.spec.selector}')" ] &&
    [ "$(kubectl -n demo get endpointslices -l kubernetes.io/service-name=app -o name)" = endpointslice.discovery.k8s.io/app-activator ]
}
until_true 40 "the service leads to the activator" only_activator
sleep 5 # Kubernetes' own controllers must not bring the old way back
only_activator
until_true 20 "the app answers through the activator" reaches_app 10

say "sleep"
kubectl label nodes --all topology.kubernetes.io/zone=here
kubectl label node "$always_on" snooze/relay=true
kubectl annotate node "$machine" snooze/mac="$(docker exec "$machine" cat /sys/class/net/eth0/address)"
kubectl label node "$machine" snooze/enabled=true
state() { [ "$(kubectl get node "$machine" -o jsonpath='{.metadata.labels.snooze/state}')" = "$1" ]; }
kubelet_stopped() { ! docker exec "$machine" systemctl is-active kubelet; }
until_true 120 "the machine is marked as snoozing" state snoozing
until_true 60 "the suspend job ran on it" kubelet_stopped
kubectl -n demo get pods -o wide

for how in "just asleep" "asleep for so long that Kubernetes calls it unreachable"; do
  say "wake: $how"
  if [ "$how" != "just asleep" ]; then
    until_true 120 "the machine sleeps again" state snoozing
    until_true 60 "the suspend job ran on it" kubelet_stopped
    kubectl wait node "$machine" --for=condition=Ready=Unknown --timeout=120s
  fi
  start=$SECONDS
  reaches_app 170
  echo "ok: a held call was answered after $((SECONDS - start)) s"
  state awake
done
[ "$(kubectl -n demo get pods -l app=app -o jsonpath='{.items[*].metadata.name}:{.items[0].status.containerStatuses[0].restartCount}')" = "$pod:0" ]
echo "ok: it is still the same pod"

say "without the policy"
kubectl label node "$machine" snooze/enabled=false --overwrite
kubectl -n demo delete wakepolicy app
given_back() {
  [ "$(kubectl -n demo get service app -o jsonpath='{.spec.selector.app}')" = app ] &&
    ! kubectl -n demo get endpointslice app-activator && ! kubectl -n demo get service app-snooze
}
until_true 30 "the service has its selector again" given_back
until_true 30 "the app answers directly" reaches_app 5
say "passed"
