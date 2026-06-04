package main

import (
	"flag"
	"log"
	"net/http"
	"os"

	"github.com/dberkov/substrate-poc-1/internal/ingressbroker"
)

func main() {
	listen := flag.String("listen", ":80", "Address to listen on")
	atenetAddr := flag.String("atenet", envOr("ATENET_ADDR", "atenet-router.ate-system.svc:80"),
		"host:port of the substrate atenet router used to reach actors")
	flag.Parse()

	b := ingressbroker.New(*atenetAddr)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /run", b.HandleRun)
	mux.HandleFunc("POST /notify", b.HandleNotify)

	log.Printf("ingress-broker listening on %s, upstream atenet=%s", *listen, *atenetAddr)
	log.Fatal(http.ListenAndServe(*listen, mux))
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
