package main

import (
	"flag"
	"log"
	"net/http"
	"os"

	"github.com/dberkov/substrate-poc-1/internal/egressbroker"
)

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	listen := flag.String("listen", envOr("LISTEN_ADDR", ":80"), "Address to listen on")
	upstream := flag.String("upstream", envOr("MCP_UPSTREAM_URL", ""),
		"URL of the upstream MCP server (e.g. http://mcp-server.ate-demo-adk-calc.svc/mcp)")
	ateapi := flag.String("ateapi", envOr("ATEAPI_ADDR", "api.ate-system.svc:443"),
		"host:port of the substrate ateapi gRPC service used to resume suspended actors")
	flag.Parse()

	if *upstream == "" {
		log.Fatal("--upstream or MCP_UPSTREAM_URL is required")
	}

	b, closeAteapi, err := egressbroker.New(egressbroker.Config{
		UpstreamURL: *upstream,
		AteapiAddr:  *ateapi,
	})
	if err != nil {
		log.Fatalf("build broker: %v", err)
	}
	defer closeAteapi()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /mcp", b.HandleMCP)
	mux.HandleFunc("POST /mcp/", b.HandleMCP)

	log.Printf("egress-broker listening on %s (upstream=%s, ateapi=%s)", *listen, *upstream, *ateapi)
	log.Fatal(http.ListenAndServe(*listen, mux))
}
