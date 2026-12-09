FROM golang:1.23-alpine AS builder

WORKDIR /app

COPY go.mod ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o proxy-service .

FROM alpine:3.21

RUN apk --no-cache add ca-certificates && adduser -D -H proxy
USER proxy

WORKDIR /home/proxy
COPY --from=builder /app/proxy-service ./proxy-service

EXPOSE 8000
CMD ["./proxy-service"]
