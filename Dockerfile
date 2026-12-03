# One build stage compiles every binary; each runtime image carries only what it needs.
# Go 1.26: the newest release Sonic (JSON) and Netpoll ship optimised code paths for.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS=linux TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM alpine:3.22 AS service
RUN apk add --no-cache ca-certificates tzdata && adduser -D -u 10001 app
COPY --from=build /out/ /usr/local/bin/
USER 10001
# The binary is chosen per container: command: ["gateway"], ["video"], ...

# Transcoding needs FFmpeg with x264/x265 and nothing else from the host.
FROM alpine:3.22 AS worker
RUN apk add --no-cache ca-certificates ffmpeg && adduser -D -u 10001 app
COPY --from=build /out/worker /usr/local/bin/worker
USER 10001
ENTRYPOINT ["/usr/local/bin/worker"]
