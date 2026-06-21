# syntax=docker/dockerfile:1

# ---- build stage ----
FROM golang:1.26-alpine AS build
WORKDIR /src

# Cache dependencies first
COPY go.mod go.sum ./
RUN go mod download

# Build a static binary
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" \
    -o /out/extractor ./cmd/extractor

# ---- runtime stage ----
FROM alpine:3.20
# CA certificates are required for HTTPS calls to app.asana.com
RUN apk add --no-cache ca-certificates \
 && adduser -D -u 10001 app
COPY --from=build /out/extractor /usr/local/bin/extractor

# Default output location; override OUTPUT_DIR to change it
ENV OUTPUT_DIR=/output
RUN mkdir -p /output && chown app:app /output
VOLUME ["/output"]

USER app
ENTRYPOINT ["extractor"]
