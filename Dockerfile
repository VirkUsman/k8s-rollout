FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/probed ./cmd/probed

# Static binary, no shell, non-root. Matches the manifest's securityContext.
FROM scratch
COPY --from=build /out/probed /probed
USER 10001
EXPOSE 8080
ENTRYPOINT ["/probed"]
