# syntax=docker/dockerfile:1
FROM golang:1.27-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/quorumkv ./cmd/quorumkv  && CGO_ENABLED=0 go build -o /out/qkvctl ./cmd/qkvctl

FROM alpine:3.21
RUN apk add --no-cache ca-certificates curl
COPY --from=builder /out/quorumkv /usr/local/bin/quorumkv
COPY --from=builder /out/qkvctl /usr/local/bin/qkvctl
EXPOSE 7001 8001
ENTRYPOINT ["quorumkv"]
