package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/irhinandrej399-jpg/AvitoNotificator/internal/listingsource"
)

func main() {
	address := flag.String("listen", "127.0.0.1:8081", "HTTP listen address")
	path := flag.String("scenario", "scenarios/listing-source.json", "scenario JSON path")
	flag.Parse()

	file, err := os.Open(*path)
	if err != nil {
		log.Fatal(err)
	}
	source, err := listingsource.Load(file)
	_ = file.Close()
	if err != nil {
		log.Fatalf("load %s: %v", *path, err)
	}

	server := http.Server{
		Addr:              *address,
		Handler:           source.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
	}
	log.Fatal(server.ListenAndServe())
}
