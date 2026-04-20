package demo

import (
	"context"
	"fmt"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

type OnboardingInput struct {
	UserID string
	Email  string
}

type OnboardingResult struct {
	AccountID   string
	DashboardID string
	Status      string
}

// OnboardingWorkflow is the simplest possible shape: 4 activities, one after another.
// Each activity gets automatic retries from the RetryPolicy below.
func OnboardingWorkflow(ctx workflow.Context, in OnboardingInput) (OnboardingResult, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    3,
		},
	})

	var out OnboardingResult

	if err := workflow.ExecuteActivity(ctx, CreateAccount, in).Get(ctx, &out.AccountID); err != nil {
		return out, err
	}
	if err := workflow.ExecuteActivity(ctx, SendWelcome, in, out.AccountID).Get(ctx, nil); err != nil {
		return out, err
	}
	if err := workflow.ExecuteActivity(ctx, ProvisionDashboard, in, out.AccountID).Get(ctx, &out.DashboardID); err != nil {
		return out, err
	}
	if err := workflow.ExecuteActivity(ctx, MarkOnboarded, in, out.AccountID).Get(ctx, nil); err != nil {
		return out, err
	}

	out.Status = "onboarded"
	return out, nil
}

func CreateAccount(ctx context.Context, in OnboardingInput) (string, error) {
	activity.GetLogger(ctx).Info("creating account", "user", in.UserID)
	time.Sleep(400 * time.Millisecond)
	return fmt.Sprintf("acct-%s", in.UserID), nil
}

func SendWelcome(ctx context.Context, in OnboardingInput, acct string) error {
	activity.GetLogger(ctx).Info("sending welcome email", "email", in.Email, "acct", acct)
	time.Sleep(200 * time.Millisecond)
	return nil
}

func ProvisionDashboard(ctx context.Context, in OnboardingInput, acct string) (string, error) {
	activity.GetLogger(ctx).Info("provisioning dashboard", "acct", acct)
	time.Sleep(600 * time.Millisecond)
	return fmt.Sprintf("dash-%s", in.UserID), nil
}

func MarkOnboarded(ctx context.Context, in OnboardingInput, acct string) error {
	activity.GetLogger(ctx).Info("marking onboarded", "acct", acct)
	time.Sleep(100 * time.Millisecond)
	return nil
}
