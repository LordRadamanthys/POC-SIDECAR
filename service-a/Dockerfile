FROM golang:1.25-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o /bin/service-a .

FROM alpine:3.20
COPY --from=builder /bin/service-a /service-a
ENTRYPOINT ["/service-a"]
