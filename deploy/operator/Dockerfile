# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder
WORKDIR /src

COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal

ARG TARGETOS=linux
ARG TARGETARCH=amd64

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/zm-operator ./cmd/zm-operator

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /
COPY --from=builder /out/zm-operator /zm-operator

USER 65532:65532
EXPOSE 8080

ENTRYPOINT ["/zm-operator"]
