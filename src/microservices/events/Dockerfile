FROM golang:1.23-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o events-service .

FROM alpine:3.21

RUN apk --no-cache add ca-certificates && adduser -D -H events
USER events

WORKDIR /home/events
COPY --from=builder /app/events-service ./events-service

EXPOSE 8082
CMD ["./events-service"]
