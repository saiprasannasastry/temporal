package demo

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
)

func TestOnboardingWorkflow_HappyPath(t *testing.T) {
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()

	env.OnActivity(CreateAccount, mock.Anything, mock.Anything).Return("acct-xyz", nil)
	env.OnActivity(SendWelcome, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(ProvisionDashboard, mock.Anything, mock.Anything, mock.Anything).Return("dash-xyz", nil)
	env.OnActivity(MarkOnboarded, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	env.ExecuteWorkflow(OnboardingWorkflow, OnboardingInput{UserID: "test", Email: "test@example.com"})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var out OnboardingResult
	require.NoError(t, env.GetWorkflowResult(&out))
	require.Equal(t, "onboarded", out.Status)
	require.Equal(t, "acct-xyz", out.AccountID)
	require.Equal(t, "dash-xyz", out.DashboardID)
}
