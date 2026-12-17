package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/tinkerverse-dev/go-redis/pkg/server"
	"github.com/tinkerverse-dev/go-redis/pkg/store"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6379", "TCP listen address")
	aofPath := flag.String("aof", "", "optional Append-Only File path")
	flag.Parse()

	var aof *store.AOF
	var err error
	if *aofPath != "" {
		aof, err = store.OpenAOF(*aofPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "open AOF failed: %v\n", err)
			os.Exit(1)
		}
	}

	srv, err := server.New(store.New(nil), aof)
	if err != nil {
		fmt.Fprintf(os.Stderr, "init server failed: %v\n", err)
		os.Exit(1)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		_ = srv.Close()
	}()

	fmt.Printf("go-redis listening on %s\n", *addr)
	if err := srv.ListenAndServe(*addr); err != nil {
		fmt.Fprintf(os.Stderr, "server error: %v\n", err)
		os.Exit(1)
	}
}
