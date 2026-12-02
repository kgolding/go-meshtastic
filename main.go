package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"go-meshtastic/meshtastic"
)

func main() {
	verbose := flag.Bool("v", false, "verbose: log raw frames, decoded messages and device console output")
	flag.Parse()

	if flag.NArg() != 1 || flag.Arg(0) == "" {
		fmt.Fprintf(os.Stderr, "Usage: %s [-v] <serial-port>\n", os.Args[0])
		os.Exit(1)
	}
	device := flag.Arg(0)

	opts := meshtastic.Options{
		OnMessage: func(m *meshtastic.Message) {
			fmt.Println(m)
		},
	}
	if *verbose {
		opts.Debugf = func(format string, args ...any) {
			log.Printf("[debug] "+format, args...)
		}
	}

	client, err := meshtastic.Open(device, opts)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("Connected to %s", device)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Println("Listening for messages...")
	if err := client.Run(ctx); err != nil {
		log.Fatal(err)
	}
	log.Println("Shut down")
}
