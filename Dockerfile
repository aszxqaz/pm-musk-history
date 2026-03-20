# syntax=docker/dockerfile:1

###
# Build
###
FROM golang:1.26-alpine AS builder

WORKDIR /app

# Pre-download dependencies (better build caching).
COPY go.mod go.sum ./
RUN go mod download

# Copy the rest of the source and build.
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o /app/pm-musk-history .

###
# Run
###
FROM alpine:3.20

RUN apk add --no-cache ca-certificates && update-ca-certificates

ENV PORT=8080
ENV DATA_DIR=/data

WORKDIR /app
COPY --from=builder /app/pm-musk-history /app/pm-musk-history

RUN mkdir -p "${DATA_DIR}/meta" "${DATA_DIR}/appendlog"
VOLUME ["/data"]

EXPOSE 8080

CMD ["/app/pm-musk-history"]

