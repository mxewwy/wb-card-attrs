# Образ шлюза: card-attrs и healthcheck, потому что в distroless нет curl.
# Контекст сборки это корень репозитория: docker build -f gateway/Dockerfile .
FROM golang:1.27-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY proto ./proto
COPY gateway/cmd/card-attrs ./gateway/cmd/card-attrs
COPY gateway/cmd/healthcheck ./gateway/cmd/healthcheck
COPY gateway/internal ./gateway/internal

RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/card-attrs ./gateway/cmd/card-attrs \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/healthcheck ./gateway/cmd/healthcheck

FROM gcr.io/distroless/static-debian13:nonroot

WORKDIR /app
COPY --from=build /out/ /app/
EXPOSE 8080

ENTRYPOINT []
CMD ["/app/card-attrs"]
