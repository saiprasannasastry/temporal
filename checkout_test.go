package demo

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
)

// Exercises the parent + child together: register the child workflow,
// mock all activities, run the parent, assert composed result.
func TestCheckoutWorkflow_WithChild(t *testing.T) {
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()

	env.RegisterWorkflow(PaymentWorkflow)

	env.OnActivity(ValidateCart, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(AuthorizeCard, mock.Anything, mock.Anything).Return("pay-0001", nil)
	env.OnActivity(CaptureFunds, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(SendReceipt, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	env.ExecuteWorkflow(CheckoutWorkflow, CheckoutInput{OrderID: "ord-1", UserID: "u1", Amount: 999})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var out CheckoutResult
	require.NoError(t, env.GetWorkflowResult(&out))
	require.Equal(t, "complete", out.Status)
	require.Equal(t, "pay-0001", out.PaymentID)
}

// Child workflow by itself — proves you can unit-test it in isolation.
func TestPaymentWorkflow_Standalone(t *testing.T) {
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()

	env.OnActivity(AuthorizeCard, mock.Anything, mock.Anything).Return("pay-7777", nil)
	env.OnActivity(CaptureFunds, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	env.ExecuteWorkflow(PaymentWorkflow, PaymentInput{OrderID: "ord-x", UserID: "u", Amount: 500})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var out PaymentResult
	require.NoError(t, env.GetWorkflowResult(&out))
	require.Equal(t, "pay-7777", out.PaymentID)
	require.True(t, out.Captured)
}
