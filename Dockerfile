# syntax=docker/dockerfile:1
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd/ cmd/
COPY pkg/ pkg/
COPY frontend/ frontend/
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /out/anyagent ./cmd/anyagent && \
    CGO_ENABLED=0 go build -trimpath -o /out/anyagent-worker ./cmd/anyagent-worker && \
    CGO_ENABLED=0 go build -trimpath -o /out/anyagent-node-agent ./cmd/anyagent-node-agent

FROM alpine:3
RUN apk add --no-cache ca-certificates
COPY --from=build /out/anyagent /usr/local/bin/anyagent
COPY --from=build /out/anyagent-worker /usr/local/bin/anyagent-worker
COPY --from=build /out/anyagent-node-agent /usr/local/bin/anyagent-node-agent
EXPOSE 8080 9090 9091
ENTRYPOINT ["anyagent"]
