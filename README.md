# go-processador

Asynchronous order processor built with Go and Gin.

Consumes orders from `demo.pedidos.recebidos` and publishes processed orders to `demo.pedidos.processados`.

The integration environment and Kafka, MySQL, and Redis configuration are documented in [kube-kafka-infra](https://github.com/thiagogaldiano/kube-kafka-infra).

## Run unit tests

Requirements: Go 1.25.

```bash
go test ./...
```

## CI/CD

Every push to `main` runs the unit tests. After they pass, the workflow builds and publishes `ghcr.io/thiagogaldiano/go-processador` with the `main` tag and a tag for the full commit SHA.
