# ── Stage 1: Build Go binaries ────────────────────────────────────────────────
FROM golang:1.26-alpine AS go-builder

WORKDIR /src

RUN apk add --no-cache git

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/server ./cmd/server
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker

# ── Stage 2: Build React frontend ─────────────────────────────────────────────
FROM oven/bun:1.2-alpine AS frontend-builder

WORKDIR /app/frontend
COPY frontend/package.json frontend/bun.lock ./
RUN bun install --frozen-lockfile

COPY frontend/ ./
RUN bun run build

# ── Stage 3: Server image ────────────────────────────────────────────────────
FROM gcr.io/distroless/static-debian12 AS server

COPY --from=go-builder /out/server /server
COPY --from=frontend-builder /app/frontend/dist /static
COPY dags/ /dags/

EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
  CMD ["/server", "--healthcheck"]

ENTRYPOINT ["/server"]
CMD ["--dag-dir=/dags", "--port=8080"]

# ── Stage 4: Worker image ─────────────────────────────────────────────────────
FROM gcr.io/distroless/static-debian12 AS worker

COPY --from=go-builder /out/worker /worker

ENTRYPOINT ["/worker"]
CMD ["--server=http://server:8080"]
