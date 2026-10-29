// Package activities exposes the algo packages as plan activities, so a
// plan.Plan can color a conflict graph, pack a knapsack, schedule weighted
// intervals or diff two texts as durable, retried, auditable steps.
//
// Every activity follows the plan I/O contract: it takes a plan.Input and
// returns a string. The request is a JSON object, taken from the node's
// first Arg if it has one, or else from its single upstream node's output,
// so a node can be fed by an earlier step that produced the problem. The
// result is a JSON object. Unknown request fields are rejected, so a typo
// fails fast rather than being silently ignored.
//
// A malformed request fails with the non-retryable error type
// "InvalidInput" (already in plan.DefaultOptions.NonRetryable): retrying
// cannot fix bad input.
//
//	activities.Register(w)
//	p := plan.Plan{Nodes: []plan.Node{{
//		ID:       "slots",
//		Activity: activities.ColorGraphName,
//		Args:     []string{`{"edges":[["build","test"],["build","lint"]],"algorithm":"exact"}`},
//	}}}
package activities

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/vinodhalaharvi/sibyl/algo/dp"
	"github.com/vinodhalaharvi/sibyl/algo/graph"
	"github.com/vinodhalaharvi/sibyl/plan"
)

// Registered activity names.
const (
	ColorGraphName        = "ColorGraph"
	KnapsackName          = "Knapsack"
	ScheduleIntervalsName = "ScheduleIntervals"
	EditDistanceName      = "EditDistance"
)

// InvalidInputType is the application error type of a malformed request.
const InvalidInputType = "InvalidInput"

// Registry is the part of a Temporal worker (or test environment) Register
// needs.
type Registry interface {
	RegisterActivityWithOptions(a any, options activity.RegisterOptions)
}

// Register adds every activity in this package to r under its name.
func Register(r Registry) {
	r.RegisterActivityWithOptions(ColorGraph, activity.RegisterOptions{Name: ColorGraphName})
	r.RegisterActivityWithOptions(Knapsack, activity.RegisterOptions{Name: KnapsackName})
	r.RegisterActivityWithOptions(ScheduleIntervals, activity.RegisterOptions{Name: ScheduleIntervalsName})
	r.RegisterActivityWithOptions(EditDistance, activity.RegisterOptions{Name: EditDistanceName})
}

// === Plumbing ==============================================================

func invalidInput(format string, args ...any) error {
	msg := fmt.Sprintf(format, args...)
	return temporal.NewNonRetryableApplicationError(msg, InvalidInputType, errors.New(msg))
}

// request is the JSON a node was given: its first Arg, or the output of
// its only upstream node.
func request(in plan.Input) (string, error) {
	switch {
	case len(in.Args) > 0:
		return in.Args[0], nil
	case len(in.Upstream) == 1:
		for _, v := range in.Upstream {
			return v, nil
		}
	}
	return "", invalidInput("node %q: want a JSON request as the first arg or from exactly one upstream node, have %d args and %d upstream",
		in.NodeID, len(in.Args), len(in.Upstream))
}

func decode(in plan.Input, into any) error {
	raw, err := request(in)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return invalidInput("node %q: bad request: %v", in.NodeID, err)
	}
	if dec.More() {
		return invalidInput("node %q: bad request: trailing data after JSON object", in.NodeID)
	}
	return nil
}

func encode(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// === ColorGraph ============================================================

// Coloring algorithm names accepted by ColorGraph.
const (
	AlgoDSatur      = "dsatur"
	AlgoGreedy      = "greedy"
	AlgoWelshPowell = "welsh-powell"
	AlgoBipartite   = "bipartite"
	AlgoExact       = "exact"
)

// ColorGraphRequest is ColorGraph's input.
type ColorGraphRequest struct {
	// Edges are conflicts: the two ends must get different colors.
	Edges [][2]string `json:"edges"`
	// Vertices adds vertices with no conflicts (others may be listed too).
	Vertices []string `json:"vertices,omitempty"`
	// Algorithm is one of dsatur (default), greedy, welsh-powell,
	// bipartite or exact.
	Algorithm string `json:"algorithm,omitempty"`
	// Order is the vertex order for greedy.
	Order []string `json:"order,omitempty"`
	// TimeoutMs bounds the exact search. If it runs out, the DSatur
	// coloring is returned with Optimal false instead of failing. 0: no
	// bound beyond the activity's own timeout.
	TimeoutMs int64 `json:"timeoutMs,omitempty"`
}

// ColorGraphResult is ColorGraph's output.
type ColorGraphResult struct {
	// Algorithm is the one that produced Colors.
	Algorithm string `json:"algorithm"`
	// Colors maps each vertex to its color, 0 .. NumColors-1.
	Colors map[string]int `json:"colors"`
	// NumColors is how many colors were used.
	NumColors int `json:"numColors"`
	// Classes lists the vertices of each color: Classes[i] can all
	// happen together.
	Classes [][]string `json:"classes"`
	// Optimal is true when NumColors is known to be the minimum.
	Optimal bool `json:"optimal"`
	// Bipartite is set by the bipartite algorithm: false means two
	// colors are not enough (and Colors then comes from DSatur).
	Bipartite *bool `json:"bipartite,omitempty"`
}

// ColorGraph colors a conflict graph. See ColorGraphRequest and
// ColorGraphResult for the JSON in and out.
func ColorGraph(ctx context.Context, in plan.Input) (string, error) {
	var req ColorGraphRequest
	if err := decode(in, &req); err != nil {
		return "", err
	}
	if req.TimeoutMs < 0 {
		return "", invalidInput("node %q: negative timeoutMs", in.NodeID)
	}
	g, err := graph.FromEdges(req.Edges, req.Vertices...)
	if err != nil {
		return "", invalidInput("node %q: %v", in.NodeID, err)
	}

	res := ColorGraphResult{Algorithm: req.Algorithm}
	var c graph.Coloring[string]
	switch req.Algorithm {
	case "", AlgoDSatur:
		res.Algorithm = AlgoDSatur
		c = graph.DSatur(g)
	case AlgoGreedy:
		c = graph.Greedy(g, req.Order)
	case AlgoWelshPowell:
		c = graph.WelshPowell(g)
	case AlgoBipartite:
		var ok bool
		c, ok = graph.Bipartite(g)
		res.Bipartite = &ok
		if ok {
			res.Optimal = true
		} else {
			res.Algorithm = AlgoDSatur
			c = graph.DSatur(g)
		}
	case AlgoExact:
		exactCtx := ctx
		if req.TimeoutMs > 0 {
			var cancel context.CancelFunc
			exactCtx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMs)*time.Millisecond)
			defer cancel()
		}
		c, err = graph.Exact(exactCtx, g)
		switch {
		case err == nil:
			res.Optimal = true
		case ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded):
			// Our own bound ran out, not the activity: fall back.
			res.Algorithm = AlgoDSatur
			c = graph.DSatur(g)
		default:
			return "", err
		}
	default:
		return "", invalidInput("node %q: unknown algorithm %q (want %s, %s, %s, %s or %s)", in.NodeID,
			req.Algorithm, AlgoDSatur, AlgoGreedy, AlgoWelshPowell, AlgoBipartite, AlgoExact)
	}

	res.Colors = c
	res.NumColors = c.NumColors()
	res.Classes = c.Classes()
	if res.NumColors <= 1 {
		res.Optimal = true // nothing beats zero or one color
	}
	return encode(res)
}

// === Knapsack ==============================================================

// KnapsackRequest is Knapsack's input: item i weighs Weights[i] and is
// worth Values[i].
type KnapsackRequest struct {
	Weights  []int     `json:"weights"`
	Values   []float64 `json:"values"`
	Capacity int       `json:"capacity"`
}

// KnapsackResult is Knapsack's output: the best total value and the chosen
// item indices, ascending.
type KnapsackResult struct {
	Best   float64 `json:"best"`
	Weight int     `json:"weight"`
	Chosen []int   `json:"chosen"`
}

// maxKnapsackCells bounds items × capacity so one request cannot exhaust a
// worker's memory.
const maxKnapsackCells = 50_000_000

// Knapsack solves 0/1 knapsack with dp.Knapsack.
func Knapsack(_ context.Context, in plan.Input) (string, error) {
	var req KnapsackRequest
	if err := decode(in, &req); err != nil {
		return "", err
	}
	if cells := int64(len(req.Weights)+1) * int64(req.Capacity+1); cells > maxKnapsackCells {
		return "", invalidInput("node %q: %d items × capacity %d is too large (limit %d cells)",
			in.NodeID, len(req.Weights), req.Capacity, maxKnapsackCells)
	}
	best, chosen, err := dp.Knapsack(req.Weights, req.Values, req.Capacity)
	if err != nil {
		return "", invalidInput("node %q: %v", in.NodeID, err)
	}
	res := KnapsackResult{Best: best, Chosen: chosen}
	if res.Chosen == nil {
		res.Chosen = []int{}
	}
	for _, i := range chosen {
		res.Weight += req.Weights[i]
	}
	return encode(res)
}

// === ScheduleIntervals =====================================================

// IntervalJob is one job for ScheduleIntervals: it occupies [Start, End)
// and is worth Weight. ID is echoed back; it defaults to the job's index.
type IntervalJob struct {
	ID     string  `json:"id,omitempty"`
	Start  int     `json:"start"`
	End    int     `json:"end"`
	Weight float64 `json:"weight"`
}

// ScheduleIntervalsRequest is ScheduleIntervals' input.
type ScheduleIntervalsRequest struct {
	Jobs []IntervalJob `json:"jobs"`
}

// ScheduleIntervalsResult is ScheduleIntervals' output: the best total
// weight and the chosen jobs' IDs, in order of start time.
type ScheduleIntervalsResult struct {
	Best   float64  `json:"best"`
	Chosen []string `json:"chosen"`
}

// ScheduleIntervals picks the most valuable set of non-overlapping jobs
// with dp.WeightedIntervals.
func ScheduleIntervals(_ context.Context, in plan.Input) (string, error) {
	var req ScheduleIntervalsRequest
	if err := decode(in, &req); err != nil {
		return "", err
	}
	ivs := make([]dp.Interval[float64], len(req.Jobs))
	for i, j := range req.Jobs {
		ivs[i] = dp.Interval[float64]{Start: j.Start, End: j.End, Weight: j.Weight}
	}
	best, chosen, err := dp.WeightedIntervals(ivs)
	if err != nil {
		return "", invalidInput("node %q: %v", in.NodeID, err)
	}
	sort.SliceStable(chosen, func(a, b int) bool { return req.Jobs[chosen[a]].Start < req.Jobs[chosen[b]].Start })
	res := ScheduleIntervalsResult{Best: best, Chosen: make([]string, len(chosen))}
	for k, i := range chosen {
		res.Chosen[k] = req.Jobs[i].ID
		if res.Chosen[k] == "" {
			res.Chosen[k] = fmt.Sprint(i)
		}
	}
	return encode(res)
}

// === EditDistance ==========================================================

// EditDistanceRequest is EditDistance's input: two texts, compared rune
// by rune, or line by line if Lines is set.
type EditDistanceRequest struct {
	A     string `json:"a"`
	B     string `json:"b"`
	Lines bool   `json:"lines,omitempty"`
}

// EditDistanceResult is EditDistance's output.
type EditDistanceResult struct {
	// Distance is the fewest insertions, deletions and substitutions
	// turning A into B.
	Distance int `json:"distance"`
	// Similarity is 1 - Distance/max(len A, len B), in [0, 1]; 1 for two
	// empty texts.
	Similarity float64 `json:"similarity"`
	// Ops is one shortest edit script: keep, substitute, insert, delete.
	Ops []string `json:"ops"`
	// Common is a longest common subsequence of A and B, joined back
	// into text.
	Common string `json:"common"`
}

// maxEditCells bounds len(A) × len(B).
const maxEditCells = 25_000_000

// EditDistance compares two texts with dp.EditDistance and dp.LCS.
func EditDistance(_ context.Context, in plan.Input) (string, error) {
	var req EditDistanceRequest
	if err := decode(in, &req); err != nil {
		return "", err
	}
	var a, b []string
	join := ""
	if req.Lines {
		a, b, join = splitLines(req.A), splitLines(req.B), "\n"
	} else {
		a, b = runes(req.A), runes(req.B)
	}
	if cells := int64(len(a)+1) * int64(len(b)+1); cells > maxEditCells {
		return "", invalidInput("node %q: texts too long to compare (%d × %d)", in.NodeID, len(a), len(b))
	}

	d, ops := dp.EditDistance(a, b)
	res := EditDistanceResult{Distance: d, Similarity: 1, Ops: make([]string, len(ops))}
	if longest := max(len(a), len(b)); longest > 0 {
		res.Similarity = 1 - float64(d)/float64(longest)
	}
	for i, op := range ops {
		res.Ops[i] = op.String()
	}
	common := dp.LCS(a, b)
	res.Common = strings.Join(common, join)
	return encode(res)
}

func runes(s string) []string {
	out := make([]string, 0, len(s))
	for _, r := range s {
		out = append(out, string(r))
	}
	return out
}

func splitLines(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}
