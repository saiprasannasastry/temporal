package main

import (
	"log"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	demo "github.com/saiprasannasastry/temporal"
)

func main() {
	c, err := client.Dial(client.Options{HostPort: client.DefaultHostPort})
	if err != nil {
		log.Fatalf("dial temporal: %v", err)
	}
	defer c.Close()

	w := worker.New(c, demo.TaskQueue, worker.Options{})

	w.RegisterWorkflow(demo.OnboardingWorkflow)
	w.RegisterWorkflow(demo.TripWorkflow)
	w.RegisterWorkflow(demo.CheckoutWorkflow)
	w.RegisterWorkflow(demo.PaymentWorkflow)

	w.RegisterActivity(demo.CreateAccount)
	w.RegisterActivity(demo.SendWelcome)
	w.RegisterActivity(demo.ProvisionDashboard)
	w.RegisterActivity(demo.MarkOnboarded)

	w.RegisterActivity(demo.BookFlight)
	w.RegisterActivity(demo.BookHotel)
	w.RegisterActivity(demo.SendSMS)
	w.RegisterActivity(demo.SendConfirmation)

	w.RegisterActivity(demo.ValidateCart)
	w.RegisterActivity(demo.AuthorizeCard)
	w.RegisterActivity(demo.CaptureFunds)
	w.RegisterActivity(demo.SendReceipt)

	log.Printf("worker started, polling %q (UI: http://localhost:8233)", demo.TaskQueue)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("worker run: %v", err)
	}
}
