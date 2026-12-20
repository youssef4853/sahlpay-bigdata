# MinIO server + mc client built from source (no prebuilt community image is available)
FROM golang:1.24-bookworm AS build
ENV GOTOOLCHAIN=auto CGO_ENABLED=0
RUN go install github.com/minio/minio@latest && go install github.com/minio/mc@latest

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /go/bin/minio /go/bin/mc /usr/local/bin/
EXPOSE 9000 9001
