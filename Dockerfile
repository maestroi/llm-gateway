FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /gateway ./cmd/gateway && CGO_ENABLED=0 go build -o /agent ./cmd/agent && CGO_ENABLED=0 go build -o /llm ./cmd/llm
FROM gcr.io/distroless/static-debian12
USER root
COPY --from=build /gateway /agent /llm /
COPY config.example.json /etc/llm-gateway/config.json
EXPOSE 8100 8101 8102
ENTRYPOINT ["/gateway"]
CMD ["-config", "/etc/llm-gateway/config.json"]
