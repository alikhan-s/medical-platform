FROM golang:1.24-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/doctor-s ./cmd/doctor-s

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app

COPY --from=builder /out/doctor-s /app/doctor-s
COPY --from=builder /src/migrations /app/migrations

USER nonroot:nonroot
EXPOSE 8081
ENTRYPOINT ["/app/doctor-s"]
