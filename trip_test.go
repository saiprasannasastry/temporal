package demo

import (
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
)

// Happy path: timer fires (testsuite fast-forwards it), confirmation sent.
func TestTripWorkflow_HappyPath(t *testing.T) {
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()

	env.OnActivity(BookFlight, mock.Anything, mock.Anything).Return("AA-1234", nil)
	env.OnActivity(BookHotel, mock.Anything, mock.Anything, mock.Anything).Return("HOT-5678", nil)
	env.OnActivity(SendSMS, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(SendConfirmation, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	env.ExecuteWorkflow(TripWorkflow, TripInput{UserID: "u1", Origin: "SFO", Dest: "JFK"})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var out TripResult
	require.NoError(t, env.GetWorkflowResult(&out))
	require.Equal(t, "confirmed", out.Status)
	require.Equal(t, "AA-1234", out.FlightID)
	require.Equal(t, "HOT-5678", out.HotelID)
}

// Cancel path: signal arrives during the 60s hold, workflow short-circuits to "cancelled".
func TestTripWorkflow_CancelSignal(t *testing.T) {
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()

	env.OnActivity(BookFlight, mock.Anything, mock.Anything).Return("AA-9999", nil)
	env.OnActivity(BookHotel, mock.Anything, mock.Anything, mock.Anything).Return("HOT-8888", nil)
	env.OnActivity(SendSMS, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	// SendConfirmation must NOT be called when cancelled.

	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(CancelSignal, "unit test cancel")
	}, 5*time.Second)

	env.ExecuteWorkflow(TripWorkflow, TripInput{UserID: "u2", Origin: "SFO", Dest: "JFK"})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var out TripResult
	require.NoError(t, env.GetWorkflowResult(&out))
	require.Equal(t, "cancelled", out.Status)
}
