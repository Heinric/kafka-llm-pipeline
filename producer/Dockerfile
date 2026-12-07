FROM golang:1.23 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /producer .

# distroless, no shell, runs as an unprivileged user
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /producer /producer
USER nonroot:nonroot
ENTRYPOINT ["/producer"]
