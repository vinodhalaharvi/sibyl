package activities_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/vinodhalaharvi/sibyl/algo/activities"
	"github.com/vinodhalaharvi/sibyl/plan"
)

func run[R any](t *testing.T, fn func(context.Context, plan.Input) (string, error), req string) R {
	t.Helper()
	out, err := fn(context.Background(), plan.Input{NodeID: "n", Args: []string{req}})
	require.NoError(t, err)
	var res R
	require.NoError(t, json.Unmarshal([]byte(out), &res))
	return res
}

func requireInvalid(t *testing.T, err error) {
	t.Helper()
	var appErr *temporal.ApplicationError
	require.True(t, errors.As(err, &appErr), "want an ApplicationError, got %v", err)
	require.Equal(t, activities.InvalidInputType, appErr.Type())
	require.True(t, appErr.NonRetryable())
}

func TestColorGraph_Algorithms(t *testing.T) {
	// A 5-cycle plus an isolated vertex: chromatic number 3.
	edges := `"edges":[["a","b"],["b","c"],["c","d"],["d","e"],["e","a"]],"vertices":["z"]`
	for _, algo := range []string{"", "dsatur", "greedy", "welsh-powell", "exact"} {
		res := run[activities.ColorGraphResult](t, activities.ColorGraph, `{`+edges+`,"algorithm":"`+algo+`"}`)
		require.Equal(t, 3, res.NumColors, algo)
		require.Len(t, res.Colors, 6)
		require.Len(t, res.Classes, 3)
		require.Equal(t, algo == "exact", res.Optimal, algo)
		if algo == "" {
			require.Equal(t, "dsatur", res.Algorithm)
		}
	}

	res := run[activities.ColorGraphResult](t, activities.ColorGraph, `{`+edges+`,"algorithm":"bipartite"}`)
	require.NotNil(t, res.Bipartite)
	require.False(t, *res.Bipartite)
	require.Equal(t, "dsatur", res.Algorithm, "falls back when two colors are not enough")

	res = run[activities.ColorGraphResult](t, activities.ColorGraph, `{"edges":[["a","b"],["b","c"]],"algorithm":"bipartite"}`)
	require.True(t, *res.Bipartite)
	require.True(t, res.Optimal)
	require.Equal(t, [][]string{{"a", "c"}, {"b"}}, res.Classes)
}

func TestColorGraph_GreedyOrder(t *testing.T) {
	res := run[activities.ColorGraphResult](t, activities.ColorGraph,
		`{"edges":[["a","b"],["b","c"]],"algorithm":"greedy","order":["b"]}`)
	require.Equal(t, 0, res.Colors["b"])
}

func TestColorGraph_ExactTimeoutFallsBack(t *testing.T) {
	// A dense random-ish graph big enough that exact search will not
	// finish in 1ms.
	var edges [][2]string
	seed := uint32(1)
	name := func(i int) string { return string(rune('A'+i/26)) + string(rune('a'+i%26)) }
	for i := 0; i < 120; i++ {
		for j := 0; j < i; j++ {
			seed = seed*1664525 + 1013904223
			if seed>>16&1 == 1 {
				edges = append(edges, [2]string{name(i), name(j)})
			}
		}
	}
	req, _ := json.Marshal(activities.ColorGraphRequest{Edges: edges, Algorithm: "exact", TimeoutMs: 1})
	res := run[activities.ColorGraphResult](t, activities.ColorGraph, string(req))
	require.Equal(t, "dsatur", res.Algorithm)
	require.False(t, res.Optimal)
	require.Len(t, res.Colors, 120)
}

func TestColorGraph_Invalid(t *testing.T) {
	for _, req := range []string{
		`not json`,
		`{"edges":[["a","a"]]}`,
		`{"edges":[],"algorithm":"magic"}`,
		`{"edgez":[]}`,
		`{"edges":[],"timeoutMs":-1}`,
		`{"edges":[]} {"edges":[]}`,
	} {
		_, err := activities.ColorGraph(context.Background(), plan.Input{NodeID: "n", Args: []string{req}})
		requireInvalid(t, err)
	}
	_, err := activities.ColorGraph(context.Background(), plan.Input{NodeID: "n"})
	requireInvalid(t, err)
}

func TestKnapsack(t *testing.T) {
	res := run[activities.KnapsackResult](t, activities.Knapsack,
		`{"weights":[1,3,4,5],"values":[1,4,5,7],"capacity":7}`)
	require.Equal(t, 9.0, res.Best)
	require.Equal(t, 7, res.Weight)
	require.Equal(t, []int{1, 2}, res.Chosen)

	res = run[activities.KnapsackResult](t, activities.Knapsack, `{"weights":[],"values":[],"capacity":3}`)
	require.Equal(t, []int{}, res.Chosen)

	for _, req := range []string{
		`{"weights":[1],"values":[],"capacity":1}`,
		`{"weights":[1],"values":[1],"capacity":-1}`,
		`{"weights":[1],"values":[1],"capacity":1000000000}`,
	} {
		_, err := activities.Knapsack(context.Background(), plan.Input{NodeID: "n", Args: []string{req}})
		requireInvalid(t, err)
	}
}

func TestScheduleIntervals(t *testing.T) {
	res := run[activities.ScheduleIntervalsResult](t, activities.ScheduleIntervals, `{"jobs":[
		{"id":"late","start":8,"end":11,"weight":4},
		{"id":"early","start":1,"end":4,"weight":5},
		{"id":"long","start":0,"end":6,"weight":8},
		{"start":4,"end":7,"weight":4}
	]}`)
	require.Equal(t, 13.0, res.Best)
	require.Equal(t, []string{"early", "3", "late"}, res.Chosen, "start order; missing ID becomes the index")

	_, err := activities.ScheduleIntervals(context.Background(), plan.Input{NodeID: "n",
		Args: []string{`{"jobs":[{"start":5,"end":1,"weight":1}]}`}})
	requireInvalid(t, err)
}

func TestEditDistance(t *testing.T) {
	res := run[activities.EditDistanceResult](t, activities.EditDistance, `{"a":"kitten","b":"sitting"}`)
	require.Equal(t, 3, res.Distance)
	require.InDelta(t, 1-3.0/7, res.Similarity, 1e-9)
	require.Equal(t, "ittn", res.Common)
	require.Len(t, res.Ops, 7)

	res = run[activities.EditDistanceResult](t, activities.EditDistance,
		`{"a":"one\ntwo\nthree","b":"one\n2\nthree\nfour","lines":true}`)
	require.Equal(t, 2, res.Distance)
	require.Equal(t, "one\nthree", res.Common)
	require.Equal(t, []string{"keep", "substitute", "keep", "insert"}, res.Ops)

	res = run[activities.EditDistanceResult](t, activities.EditDistance, `{"a":"","b":""}`)
	require.Equal(t, 1.0, res.Similarity)
}

func TestRequestFromUpstream(t *testing.T) {
	out, err := activities.Knapsack(context.Background(), plan.Input{
		NodeID:   "pack",
		Upstream: map[string]string{"problem": `{"weights":[2],"values":[3],"capacity":2}`},
	})
	require.NoError(t, err)
	require.JSONEq(t, `{"best":3,"weight":2,"chosen":[0]}`, out)

	_, err = activities.Knapsack(context.Background(), plan.Input{
		NodeID:   "pack",
		Upstream: map[string]string{"x": "{}", "y": "{}"},
	})
	requireInvalid(t, err)
}

// TestInPlanWorkflow runs the activities as nodes of a plan: an Echo node
// produces the problem, and ColorGraph and Knapsack nodes consume it.
func TestInPlanWorkflow(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	plan.Register(env)
	activities.Register(env)

	p := plan.Plan{Nodes: []plan.Node{
		{ID: "conflicts", Activity: plan.EchoName,
			Args: []string{`{"edges":[["build","test"],["build","lint"],["deploy","test"]],"vertices":["docs"],"algorithm":"exact"}`}},
		{ID: "slots", Activity: activities.ColorGraphName, Requires: []plan.NodeID{"conflicts"}},
		{ID: "budget", Activity: activities.KnapsackName,
			Args: []string{`{"weights":[5,4,3],"values":[10,40,30],"capacity":7}`}},
	}}
	env.ExecuteWorkflow(plan.Workflow, p)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var res plan.Result
	require.NoError(t, env.GetWorkflowResult(&res))

	var slots activities.ColorGraphResult
	require.NoError(t, json.Unmarshal([]byte(res.Outputs["slots"]), &slots))
	require.Equal(t, 2, slots.NumColors)
	require.True(t, slots.Optimal)
	require.Equal(t, [][]string{{"build", "deploy", "docs"}, {"lint", "test"}}, slots.Classes)

	require.JSONEq(t, `{"best":70,"weight":7,"chosen":[1,2]}`, res.Outputs["budget"])
}

func TestInPlanWorkflow_BadRequestFailsFast(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	plan.Register(env)
	activities.Register(env)

	calls := 0
	env.SetOnActivityStartedListener(func(*activity.Info, context.Context, converter.EncodedValues) { calls++ })

	p := plan.Plan{Nodes: []plan.Node{
		{ID: "bad", Activity: activities.ColorGraphName, Args: []string{`{"edges":[["x","x"]]}`}},
	}}
	env.ExecuteWorkflow(plan.Workflow, p)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, 1, calls, "InvalidInput is not retried")
}
