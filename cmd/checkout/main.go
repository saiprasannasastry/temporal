package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"go.temporal.io/sdk/client"

	demo "github.com/saiprasannasastry/temporal"
)

func main() {
	user := "user-42"
	if len(os.Args) > 1 {
		user = os.Args[1]
	}
	orderID := fmt.Sprintf("ord-%s", time.Now().Format("150405"))

	c, err := client.Dial(client.Options{HostPort: client.DefaultHostPort})
	if err != nil {
		log.Fatalf("dial temporal: %v", err)
	}
	defer c.Close()

	wfID := fmt.Sprintf("checkout-%s-%s", user, time.Now().Format("20060102-150405"))
	we, err := c.ExecuteWorkflow(context.Background(),
		client.StartWorkflowOptions{ID: wfID, TaskQueue: demo.TaskQueue},
		demo.CheckoutWorkflow,
		demo.CheckoutInput{OrderID: orderID, UserID: user, Amount: 2999},
	)
	if err != nil {
		log.Fatalf("start workflow: %v", err)
	}
	fmt.Printf("started workflow\n  id : %s\n  ui : http://localhost:8233/namespaces/default/workflows/%s\n", we.GetID(), we.GetID())

	var out demo.CheckoutResult
	if err := we.Get(context.Background(), &out); err != nil {
		log.Fatalf("workflow failed: %v", err)
	}
	fmt.Printf("result: %+v\n", out)
}
