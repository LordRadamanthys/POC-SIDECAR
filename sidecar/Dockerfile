FROM golang:1.25-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o /bin/sidecar .

FROM alpine:3.20
COPY --from=builder /bin/sidecar /sidecar
ENTRYPOINT ["/sidecar"]
