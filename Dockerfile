FROM --platform=$BUILDPLATFORM golang:1.26 AS build
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/
RUN CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /snooze-controller ./cmd/snooze-controller

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /snooze-controller /snooze-controller
ENTRYPOINT ["/snooze-controller"]
