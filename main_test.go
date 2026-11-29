package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestTransformar(t *testing.T) {
	const id = "0123456789abcdef0123456789abcdef"
	order, valid := transformar([]byte(`{"id":"` + id + `","produto":"Café","status":"recebido"}`))
	if !valid || order != (pedido{ID: id, Produto: "Café", Status: "processado"}) {
		t.Fatalf("pedido inválido após transformação: %+v", order)
	}

	cases := map[string]string{
		"JSON inválido": "{",
		"ID inválido":   `{"id":"bad","produto":"Café"}`,
		"produto vazio": `{"id":"` + id + `","produto":" "}`,
		"produto longo": `{"id":"` + id + `","produto":"` + strings.Repeat("é", 61) + `"}`,
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			if _, valid := transformar([]byte(value)); valid {
				t.Fatalf("evento aceito: %s", value)
			}
		})
	}
}

func TestRotas(t *testing.T) {
	var ok, failed atomic.Uint64
	ok.Store(2)
	failed.Store(1)
	app := rotas(&ok, &failed)
	for _, test := range []struct {
		path string
		body []string
	}{
		{"/healthz", []string{"ok\n"}},
		{"/metrics", []string{
			`demo_pedidos_total{etapa="processado",resultado="ok"} 2`,
			`demo_pedidos_total{etapa="processado",resultado="erro"} 1`,
		}},
	} {
		response := httptest.NewRecorder()
		app.ServeHTTP(response, httptest.NewRequest(http.MethodGet, test.path, nil))
		if response.Code != http.StatusOK {
			t.Fatalf("%s retornou HTTP %d", test.path, response.Code)
		}
		for _, expected := range test.body {
			if !strings.Contains(response.Body.String(), expected) {
				t.Fatalf("%s: resposta %q sem %q", test.path, response.Body.String(), expected)
			}
		}
	}
}
