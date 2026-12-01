package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/irhinandrej399-jpg/AvitoNotificator/internal/telegramemulator"
)

func main() {
	address := flag.String("listen", "127.0.0.1:8082", "HTTP listen address")
	flag.Parse()

	server := http.Server{
		Addr:              *address,
		Handler:           telegramemulator.NewHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
	}
	log.Fatal(server.ListenAndServe())
}
