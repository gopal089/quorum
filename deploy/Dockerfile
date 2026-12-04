# Builds quorum-server and quorum-cli into a small image.
# Build from the repository root:
#   docker build -f deploy/Dockerfile -t quorum:dev .

FROM golang:1.27-alpine AS build
WORKDIR /src
# Download modules first, so code changes don't invalidate this layer.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/quorum-server ./cmd/quorum-server \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/quorum-cli ./cmd/quorum-cli

FROM alpine:3
COPY --from=build /out/ /usr/local/bin/
VOLUME /data
# 8080: client HTTP API. 9000: Raft traffic between nodes.
EXPOSE 8080 9000
ENTRYPOINT ["quorum-server"]
CMD ["-data-dir", "/data", "-addr", ":8080", "-raft-addr", ":9000"]
