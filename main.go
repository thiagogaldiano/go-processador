package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
)

type pedido struct {
	ID      string `json:"id"`
	Produto string `json:"produto"`
	Status  string `json:"status"`
}

var orderID = regexp.MustCompile(`^[0-9a-f]{32}$`)

func transformar(value []byte) (pedido, bool) {
	var order pedido
	if json.Unmarshal(value, &order) != nil || !orderID.MatchString(order.ID) ||
		strings.TrimSpace(order.Produto) == "" || len(order.Produto) > 120 {
		return pedido{}, false
	}
	order.Status = "processado"
	return order, true
}

func rotas(ok, failed *atomic.Uint64) http.Handler {
	router := gin.New()
	router.Use(gin.Recovery())
	router.GET("/healthz", func(c *gin.Context) {
		c.String(http.StatusOK, "ok\n")
	})
	router.GET("/metrics", func(c *gin.Context) {
		c.Header("Content-Type", "text/plain; version=0.0.4")
		c.String(http.StatusOK, "# TYPE demo_pedidos_total counter\ndemo_pedidos_total{etapa=\"processado\",resultado=\"ok\"} %d\ndemo_pedidos_total{etapa=\"processado\",resultado=\"erro\"} %d\n", ok.Load(), failed.Load())
	})
	return router
}

func processar(ctx context.Context, reader *kafka.Reader, writer *kafka.Writer, ok, failed *atomic.Uint64) error {
	for {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			failed.Add(1)
			return fmt.Errorf("consumir: %w", err)
		}

		order, valid := transformar(message.Value)
		if valid {
			value, err := json.Marshal(order)
			if err != nil {
				return err
			}
			if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte(order.ID), Value: value}); err != nil {
				failed.Add(1)
				return fmt.Errorf("publicar: %w", err)
			}
		} else {
			failed.Add(1)
			log.Printf("mensagem inválida partição=%d offset=%d", message.Partition, message.Offset)
		}

		if err := reader.CommitMessages(ctx, message); err != nil {
			failed.Add(1)
			return fmt.Errorf("confirmar offset: %w", err)
		}
		if valid {
			ok.Add(1)
			log.Printf("pedido processado id=%s", order.ID)
		}
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	broker := os.Getenv("KAFKA_BROKER")
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: "demo.pedidos.recebidos", GroupID: "demo-go-processador",
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()
	writer := &kafka.Writer{
		Addr: kafka.TCP(broker), Topic: "demo.pedidos.processados",
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, BatchTimeout: 10 * time.Millisecond,
	}
	defer writer.Close()

	var ok, failed atomic.Uint64
	gin.SetMode(gin.ReleaseMode)
	server := &http.Server{Addr: ":8080", Handler: rotas(&ok, &failed), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	if err := processar(ctx, reader, writer, &ok, &failed); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdown)
}
