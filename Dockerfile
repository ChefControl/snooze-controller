# Two images with the same version, by where they run. The chart picks which program each pod runs.
#   node        on the machines that sleep: the MAC lookup, and nsenter for the suspend job
#   controller  on always-on nodes: the controller, the activator and the relay (the default)
FROM --platform=$BUILDPLATFORM golang:1.26 AS build
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/
RUN mkdir /out && CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM gcr.io/distroless/static-debian12:nonroot AS node
# A static BusyBox that goes by the name of one of its tools is only that tool: there is no shell here.
COPY --from=busybox:1.37.0-musl /bin/busybox /bin/nsenter
COPY --from=build /out/snooze-lookup /

FROM gcr.io/distroless/static-debian12:nonroot AS controller
COPY --from=build /out/snooze-controller /out/snooze-activator /out/snooze-relay /
ENTRYPOINT ["/snooze-controller"]
