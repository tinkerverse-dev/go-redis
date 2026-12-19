package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/tinkerverse-dev/go-redis/pkg/server"
	"github.com/tinkerverse-dev/go-redis/pkg/store"
)

func run(args []string, stdout, stderr io.Writer, stopCh <-chan struct{}) int {
	fs := flag.NewFlagSet("goredis", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "127.0.0.1:6379", "TCP listen address")
	aofPath := fs.String("aof", "", "optional Append-Only File path")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	var aof *store.AOF
	var err error
	if *aofPath != "" {
		aof, err = store.OpenAOF(*aofPath)
		if err != nil {
			fmt.Fprintf(stderr, "open AOF failed: %v\n", err)
			return 1
		}
	}

	srv, err := server.New(store.New(nil), aof)
	if err != nil {
		if aof != nil {
			_ = aof.Close()
		}
		fmt.Fprintf(stderr, "init server failed: %v\n", err)
		return 1
	}

	if stopCh != nil {
		go func() {
			<-stopCh
			_ = srv.Close()
		}()
	}

	fmt.Fprintf(stdout, "go-redis listening on %s\n", *addr)
	if err := srv.ListenAndServe(*addr); err != nil {
		fmt.Fprintf(stderr, "server error: %v\n", err)
		return 1
	}
	return 0
}

func main() {
	stopCh := make(chan struct{})
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		close(stopCh)
	}()
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, stopCh))
}
