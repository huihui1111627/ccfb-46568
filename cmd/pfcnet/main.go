// Command pfcnet runs the single-process PFC switched-network simulator
// with its web dashboard.
package main

import (
	"embed"
	"flag"
	"io/fs"
	"log"
	"net/http"

	"pfcnet/web"
)

//go:embed all:static
var staticFS embed.FS

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	scenario := flag.String("scenario", "incast-storm", "initial scenario id")
	profile := flag.String("profile", "balanced", "initial buffer profile id")
	seed := flag.Int64("seed", 42, "fixed RNG seed")
	ticks := flag.Int64("ticks", 120000, "simulated ticks per run")
	flag.Parse()

	srv := web.NewServer(*scenario, *profile, *seed, *ticks)
	mux := http.NewServeMux()
	srv.Routes(mux)

	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		log.Fatal(err)
	}
	mux.Handle("/", http.FileServer(http.FS(sub)))

	log.Printf("PFC network simulator listening on http://localhost%s", *addr)
	log.Fatal(http.ListenAndServe(*addr, mux))
}
