package demo

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

type TripInput struct {
	UserID string
	Origin string
	Dest   string
}

type TripResult struct {
	FlightID string
	HotelID  string
	Status   string
}

const (
	CancelSignal = "cancel"
	StatusQuery  = "status"
)

// TripWorkflow is the "feature tour": sequential deps, parallel fan-out,
// retries, signal, query, and a timer.
func TripWorkflow(ctx workflow.Context, in TripInput) (TripResult, error) {
	log := workflow.GetLogger(ctx)
	result := TripResult{Status: "booking"}

	if err := workflow.SetQueryHandler(ctx, StatusQuery, func() (TripResult, error) {
		return result, nil
	}); err != nil {
		return result, err
	}

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    5,
		},
	})

	if err := workflow.ExecuteActivity(ctx, BookFlight, in).Get(ctx, &result.FlightID); err != nil {
		return result, err
	}

	hotelFut := workflow.ExecuteActivity(ctx, BookHotel, in, result.FlightID)
	smsFut := workflow.ExecuteActivity(ctx, SendSMS, in.UserID, "flight booked: "+result.FlightID)
	if err := hotelFut.Get(ctx, &result.HotelID); err != nil {
		return result, err
	}
	if err := smsFut.Get(ctx, nil); err != nil {
		return result, err
	}

	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	defer cancelTimer()

	cancelled := false
	selector := workflow.NewSelector(ctx)
	selector.AddFuture(workflow.NewTimer(timerCtx, 60*time.Second), func(f workflow.Future) {
		_ = f.Get(ctx, nil)
	})
	selector.AddReceive(workflow.GetSignalChannel(ctx, CancelSignal), func(c workflow.ReceiveChannel, _ bool) {
		var reason string
		c.Receive(ctx, &reason)
		cancelled = true
		log.Info("cancel signal received", "reason", reason)
	})
	selector.Select(ctx)

	if cancelled {
		result.Status = "cancelled"
		return result, nil
	}

	if err := workflow.ExecuteActivity(ctx, SendConfirmation, in.UserID, result).Get(ctx, nil); err != nil {
		return result, err
	}
	result.Status = "confirmed"
	return result, nil
}

func BookFlight(ctx context.Context, in TripInput) (string, error) {
	activity.GetLogger(ctx).Info("booking flight", "user", in.UserID, "route", in.Origin+"->"+in.Dest)
	time.Sleep(500 * time.Millisecond)
	if activity.GetInfo(ctx).Attempt < 2 && rand.Intn(2) == 0 {
		return "", fmt.Errorf("flight API transient failure")
	}
	return fmt.Sprintf("AA-%04d", rand.Intn(9000)+1000), nil
}

func BookHotel(ctx context.Context, _ TripInput, flightID string) (string, error) {
	activity.GetLogger(ctx).Info("booking hotel", "flight", flightID)
	time.Sleep(800 * time.Millisecond)
	return fmt.Sprintf("HOT-%04d", rand.Intn(9000)+1000), nil
}

func SendSMS(ctx context.Context, userID, msg string) error {
	activity.GetLogger(ctx).Info("sending SMS", "user", userID, "msg", msg)
	time.Sleep(300 * time.Millisecond)
	return nil
}

func SendConfirmation(ctx context.Context, userID string, r TripResult) error {
	activity.GetLogger(ctx).Info("sending confirmation", "user", userID, "trip", r)
	time.Sleep(300 * time.Millisecond)
	return nil
}
