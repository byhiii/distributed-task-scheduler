# syntax=docker/dockerfile:1

# ---------- 构建阶段 ----------
FROM golang:1.25-alpine AS builder

WORKDIR /src

# 先只复制依赖清单：只要 go.mod/go.sum 未变，依赖层就能命中缓存，
# 代码改动不会触发重新下载全部依赖。
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# 静态链接（CGO_ENABLED=0）：产物不依赖 libc，可直接放进 scratch 运行。
# -trimpath 去掉构建机路径，-s -w 去掉符号表，缩小镜像体积。
ARG TARGETOS=linux
ARG TARGETARCH=amd64
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/scheduler ./cmd/scheduler && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/worker    ./cmd/worker

# ---------- 运行阶段 ----------
FROM alpine:3.20

# 任务是通过 shell 执行任意命令的，因此运行镜像里必须保留 sh 与常用工具，
# 不能用 scratch。ca-certificates 供命令中访问 HTTPS 使用，tzdata 保证
# 容器内时区正确（任务状态里的时间戳依赖它）。
RUN apk add --no-cache ca-certificates tzdata bash curl && \
    adduser -D -u 10001 appuser

WORKDIR /app
COPY --from=builder /out/scheduler /app/scheduler
COPY --from=builder /out/worker    /app/worker
COPY configs/ /app/configs/

# 以非 root 运行：任务会执行外部命令，一旦被利用可降低影响面
USER appuser

EXPOSE 8080 50051

ENTRYPOINT ["/app/scheduler"]
CMD ["-config", "/app/configs/config.json"]
