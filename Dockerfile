FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go .
RUN CGO_ENABLED=0 go build -trimpath -o /processador .

FROM alpine:3.23
COPY --from=build /processador /usr/local/bin/processador
USER 65534
ENTRYPOINT ["/usr/local/bin/processador"]
