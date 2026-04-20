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

type CheckoutInput struct {
	OrderID string
	UserID  string
	Amount  int // in cents
}

type CheckoutResult struct {
	PaymentID string
	Status    string
}

type PaymentInput struct {
	OrderID string
	UserID  string
	Amount  int
}

type PaymentResult struct {
	PaymentID string
	Captured  bool
}

// CheckoutWorkflow is the PARENT. It validates the cart, delegates payment to a
// CHILD workflow (own history, own retry policy), then sends the receipt.
func CheckoutWorkflow(ctx workflow.Context, in CheckoutInput) (CheckoutResult, error) {
	log := workflow.GetLogger(ctx)
	var out CheckoutResult

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    3,
		},
	})

	if err := workflow.ExecuteActivity(ctx, ValidateCart, in).Get(ctx, nil); err != nil {
		return out, err
	}

	childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID: fmt.Sprintf("payment-%s", in.OrderID),
		TaskQueue:  TaskQueue,
	})
	var pay PaymentResult
	if err := workflow.ExecuteChildWorkflow(childCtx, PaymentWorkflow, PaymentInput{
		OrderID: in.OrderID, UserID: in.UserID, Amount: in.Amount,
	}).Get(childCtx, &pay); err != nil {
		log.Error("payment child failed", "err", err)
		return out, err
	}
	out.PaymentID = pay.PaymentID

	if err := workflow.ExecuteActivity(ctx, SendReceipt, in, pay.PaymentID).Get(ctx, nil); err != nil {
		return out, err
	}

	out.Status = "complete"
	return out, nil
}

// PaymentWorkflow is the CHILD. It has its own activities and retry policy.
func PaymentWorkflow(ctx workflow.Context, in PaymentInput) (PaymentResult, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    500 * time.Millisecond,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    5,
		},
	})

	var out PaymentResult
	if err := workflow.ExecuteActivity(ctx, AuthorizeCard, in).Get(ctx, &out.PaymentID); err != nil {
		return out, err
	}
	if err := workflow.ExecuteActivity(ctx, CaptureFunds, in, out.PaymentID).Get(ctx, nil); err != nil {
		return out, err
	}
	out.Captured = true
	return out, nil
}

func ValidateCart(ctx context.Context, in CheckoutInput) error {
	activity.GetLogger(ctx).Info("validating cart", "order", in.OrderID)
	time.Sleep(200 * time.Millisecond)
	return nil
}

func AuthorizeCard(ctx context.Context, in PaymentInput) (string, error) {
	activity.GetLogger(ctx).Info("authorizing card", "user", in.UserID, "amount_cents", in.Amount)
	time.Sleep(400 * time.Millisecond)
	if activity.GetInfo(ctx).Attempt < 2 && rand.Intn(2) == 0 {
		return "", fmt.Errorf("card network transient")
	}
	return fmt.Sprintf("pay-%04d", rand.Intn(9000)+1000), nil
}

func CaptureFunds(ctx context.Context, in PaymentInput, paymentID string) error {
	activity.GetLogger(ctx).Info("capturing funds", "payment", paymentID, "amount", in.Amount)
	time.Sleep(300 * time.Millisecond)
	return nil
}

func SendReceipt(ctx context.Context, in CheckoutInput, paymentID string) error {
	activity.GetLogger(ctx).Info("sending receipt", "order", in.OrderID, "payment", paymentID)
	time.Sleep(200 * time.Millisecond)
	return nil
}
