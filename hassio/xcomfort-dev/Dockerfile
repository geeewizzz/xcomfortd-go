# Builds xcomfortd-go from the source copied into src/ by sync-addon.sh.
ARG BUILD_FROM=ghcr.io/home-assistant/aarch64-base:latest
FROM golang:1.25-alpine AS builder

RUN apk add --no-cache gcc musl-dev linux-headers pkgconfig libusb-dev

WORKDIR /src
COPY src/go.mod src/go.sum ./
COPY src/third_party ./third_party
RUN go mod download
COPY src/ ./
RUN go build -trimpath -ldflags "-s -w" -o /xcomfortd .

FROM ${BUILD_FROM}

ENV LANG=C.UTF-8

RUN apk add --no-cache libusb
COPY --from=builder /xcomfortd /usr/bin/xcomfortd

COPY rootfs /
RUN chmod a+x /etc/services.d/xcomfort/run
