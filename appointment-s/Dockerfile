FROM golang:1.24-alpine AS builder
WORKDIR /src

COPY doctor-s/go.mod doctor-s/go.sum ./doctor-s/
COPY appointment-s/go.mod appointment-s/go.sum ./appointment-s/
WORKDIR /src/appointment-s
RUN go mod download

WORKDIR /src
COPY doctor-s/proto ./doctor-s/proto
COPY appointment-s ./appointment-s
WORKDIR /src/appointment-s
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/appointment-s ./cmd/appointment-s

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app

COPY --from=builder /out/appointment-s /app/appointment-s
COPY --from=builder /src/appointment-s/migrations /app/migrations

USER nonroot:nonroot
EXPOSE 8082
ENTRYPOINT ["/app/appointment-s"]
