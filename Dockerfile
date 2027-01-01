# Must satisfy the "go" directive in go.mod (currently 1.27).
ARG GO_VERSION=1.27.2

FROM golang:${GO_VERSION}-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
ARG COMMIT=unknown

RUN CGO_ENABLED=0 GOOS=linux \
    go build \
    -trimpath \
    -ldflags="-s -w \
      -X main.version=${VERSION} \
      -X main.commit=${COMMIT}" \
    -o /out/order \
    ./cmd/order

RUN CGO_ENABLED=0 GOOS=linux \
    go build \
    -trimpath \
    -o /out/migrate \
    ./cmd/migrate

FROM gcr.io/distroless/static-debian13:nonroot

COPY --from=builder /out/order /order
COPY --from=builder /out/migrate /migrate

EXPOSE 50051
EXPOSE 8080
EXPOSE 9464

# Inside a container, Prometheus connects over the Docker network, so loopback
# would not work. Do not publish this port to the host.
ENV METRICS_ADDRESS=:9464

USER nonroot:nonroot

ENTRYPOINT ["/order"]
