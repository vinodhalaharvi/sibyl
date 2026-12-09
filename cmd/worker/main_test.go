package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/vinodhalaharvi/sibyl/agent"
)

// isolateTemporalEnv clears all TEMPORAL_* environment variables for the
// duration of t and points TEMPORAL_CONFIG_FILE at an absent path so a
// developer's local ~/.config/temporalio/temporal.toml cannot affect tests.
func isolateTemporalEnv(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "TEMPORAL_") {
			key, _, _ := strings.Cut(kv, "=")
			t.Setenv(key, "")
			require.NoError(t, os.Unsetenv(key))
		}
	}
	t.Setenv("TEMPORAL_CONFIG_FILE", filepath.Join(t.TempDir(), "absent.toml"))
}

func TestClientOptions_DefaultsToLocalhost7233AndDefaultNamespace(t *testing.T) {
	isolateTemporalEnv(t)

	opts := clientOptions()
	require.Empty(t, opts.HostPort, "empty HostPort lets client.Dial fall back to client.DefaultHostPort")
	require.Empty(t, opts.Namespace, "empty Namespace lets client.Dial fall back to client.DefaultNamespace")
	require.Equal(t, "localhost:7233", client.DefaultHostPort)
	require.Equal(t, "default", client.DefaultNamespace)
	require.Nil(t, opts.Credentials)
	require.Nil(t, opts.ConnectionOptions.TLS)
	require.False(t, opts.ConnectionOptions.TLSDisabled)

	c, err := client.NewLazyClient(opts)
	require.NoError(t, err)
	c.Close()
}

func TestClientOptions_LoadsAddressNamespaceAPIKeyAndTLS(t *testing.T) {
	isolateTemporalEnv(t)
	t.Setenv("TEMPORAL_ADDRESS", "remote.example.com:443")
	t.Setenv("TEMPORAL_NAMESPACE", "sibyl-staging")
	t.Setenv("TEMPORAL_API_KEY", "test-api-key")
	t.Setenv("TEMPORAL_TLS", "true")

	opts := clientOptions()
	require.Equal(t, "remote.example.com:443", opts.HostPort)
	require.Equal(t, "sibyl-staging", opts.Namespace)
	require.NotNil(t, opts.Credentials)
	require.NotNil(t, opts.ConnectionOptions.TLS)
	require.False(t, opts.ConnectionOptions.TLSDisabled)

	c, err := client.NewLazyClient(opts)
	require.NoError(t, err)
	c.Close()
}

func TestClientOptions_TLSFalseOverridesAPIKeyImplicitTLS(t *testing.T) {
	isolateTemporalEnv(t)
	t.Setenv("TEMPORAL_ADDRESS", "localhost:7233")
	t.Setenv("TEMPORAL_NAMESPACE", "custom-ns")
	t.Setenv("TEMPORAL_API_KEY", "local-dev-key")
	t.Setenv("TEMPORAL_TLS", "false")

	opts := clientOptions()
	require.Equal(t, "localhost:7233", opts.HostPort)
	require.Equal(t, "custom-ns", opts.Namespace)
	require.NotNil(t, opts.Credentials)
	require.Nil(t, opts.ConnectionOptions.TLS)
	require.True(t, opts.ConnectionOptions.TLSDisabled)
}

func newWorkerTestEnv(t *testing.T, complete agent.CompleteFunc) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(agent.ConvergeWorkflow, workflow.RegisterOptions{
		Name: "ConvergeWorkflow",
	})
	env.RegisterWorkflowWithOptions(agent.SupervisorWorkflow, workflow.RegisterOptions{
		Name: agent.SupervisorWorkflowName,
	})
	acts := &agent.Activities{Complete: complete}
	env.RegisterActivityWithOptions(acts.Research, activity.RegisterOptions{Name: agent.ResearchActivityName})
	env.RegisterActivityWithOptions(acts.Critique, activity.RegisterOptions{Name: agent.CritiqueActivityName})
	env.RegisterActivityWithOptions(acts.Decompose, activity.RegisterOptions{Name: agent.DecomposeActivityName})
	env.RegisterActivityWithOptions(acts.Synthesize, activity.RegisterOptions{Name: agent.SynthesizeActivityName})
	return env
}

func TestScriptedBackend_SingleConvergeTwoRounds(t *testing.T) {
	complete, err := pickBackend("scripted", "")
	require.NoError(t, err)

	env := newWorkerTestEnv(t, complete)

	env.ExecuteWorkflow(agent.ConvergeWorkflow, agent.Question{
		Text:      "What is the capital of France?",
		MaxRounds: 3,
	})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var ans agent.Answer
	require.NoError(t, env.GetWorkflowResult(&ans))
	require.True(t, ans.Converged)
	require.Equal(t, 2, ans.Rounds)
	require.Len(t, ans.History, 2)
	require.False(t, ans.History[0].Verdict.Approved)
	require.True(t, ans.History[1].Verdict.Approved)
}

func TestScriptedBackend_ConcurrentFanOutNeverCrossesRoles(t *testing.T) {
	raw, err := pickBackend("scripted", "")
	require.NoError(t, err)
	complete := agent.Chain(raw, agent.WithCache(agent.NewMemoryCache(time.Hour)))

	// 1. Verify 3-way parallel SupervisorWorkflow fan-out in the Temporal test suite.
	env := newWorkerTestEnv(t, complete)

	env.ExecuteWorkflow(agent.SupervisorWorkflow, agent.SupervisorInput{
		Question:          "Postgres vs SQLite vs MySQL for a side project",
		MaxRoundsPerChild: 3,
		MaxSubQuestions:   5,
	})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var out agent.SupervisorOutput
	require.NoError(t, env.GetWorkflowResult(&out))
	require.Equal(t, 3, out.SuccessCount)
	require.Equal(t, 0, out.FailureCount)
	for _, sa := range out.SubAnswers {
		require.Empty(t, sa.Error)
		require.True(t, sa.Converged)
		require.Equal(t, 2, sa.Rounds)
	}

	// 2. Simulate real worker scheduling where all 3 child Research activities
	// execute before any child's Critique activity runs.
	acts := &agent.Activities{Complete: complete}
	subs := []string{"Postgres", "SQLite", "MySQL for a side project"}
	candidates := make([]string, len(subs))

	var wg sync.WaitGroup
	errs := make(chan error, len(subs)*2)
	for i, q := range subs {
		wg.Add(1)
		go func(i int, q string) {
			defer wg.Done()
			ans, rErr := acts.Research(context.Background(), agent.ResearchInput{Question: q})
			if rErr != nil {
				errs <- rErr
				return
			}
			candidates[i] = ans
		}(i, q)
	}
	wg.Wait()
	close(errs)
	for rErr := range errs {
		require.NoError(t, rErr)
	}

	verdictErrs := make(chan error, len(subs))
	for i, q := range subs {
		wg.Add(1)
		go func(i int, q string) {
			defer wg.Done()
			v, cErr := acts.Critique(context.Background(), agent.CritiqueInput{
				Question: q,
				Answer:   candidates[i],
				Round:    1,
			})
			if cErr != nil {
				verdictErrs <- cErr
				return
			}
			if v.Approved {
				verdictErrs <- os.ErrInvalid
			}
		}(i, q)
	}
	wg.Wait()
	close(verdictErrs)
	for cErr := range verdictErrs {
		require.NoError(t, cErr)
	}
}
