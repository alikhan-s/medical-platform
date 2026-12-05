FROM golang:1.24-alpine AS builder
WORKDIR /src

COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mock-gateway .

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app

COPY --from=builder /out/mock-gateway /app/mock-gateway

USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/app/mock-gateway"]
