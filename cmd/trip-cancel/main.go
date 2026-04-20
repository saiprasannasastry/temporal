package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"go.temporal.io/sdk/client"

	demo "github.com/saiprasannasastry/temporal"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: trip-cancel <workflow-id> [reason]")
	}
	wfID := os.Args[1]
	reason := "user requested"
	if len(os.Args) > 2 {
		reason = os.Args[2]
	}

	c, err := client.Dial(client.Options{HostPort: client.DefaultHostPort})
	if err != nil {
		log.Fatalf("dial temporal: %v", err)
	}
	defer c.Close()

	if err := c.SignalWorkflow(context.Background(), wfID, "", demo.CancelSignal, reason); err != nil {
		log.Fatalf("signal workflow: %v", err)
	}
	fmt.Printf("cancel signal sent to %s (reason: %q)\n", wfID, reason)
}
