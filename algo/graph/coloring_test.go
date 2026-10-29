package graph_test

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/vinodhalaharvi/sibyl/algo/graph"
)

// --- fixtures ---------------------------------------------------------------

func mustEdges[V int | string](t *testing.T, edges [][2]V, vertices ...V) *graph.Graph[V] {
	t.Helper()
	g, err := graph.FromEdges(edges, vertices...)
	require.NoError(t, err)
	return g
}

func complete(t *testing.T, n int) *graph.Graph[int] {
	var e [][2]int
	for i := 0; i < n; i++ {
		for j := i + 1; j < n; j++ {
			e = append(e, [2]int{i, j})
		}
	}
	return mustEdges(t, e, 0)
}

func cycle(t *testing.T, n int) *graph.Graph[int] {
	var e [][2]int
	for i := 0; i < n; i++ {
		e = append(e, [2]int{i, (i + 1) % n})
	}
	return mustEdges(t, e)
}

func petersen(t *testing.T) *graph.Graph[int] {
	var e [][2]int
	for i := 0; i < 5; i++ {
		e = append(e, [2]int{i, (i + 1) % 5}, [2]int{i, i + 5}, [2]int{5 + i, 5 + (i+2)%5})
	}
	return mustEdges(t, e)
}

// grotzsch is the Grötzsch graph: triangle-free (largest clique 2) yet
// needs 4 colors, so the clique lower bound is far from tight.
func grotzsch(t *testing.T) *graph.Graph[int] {
	var e [][2]int
	for i := 0; i < 5; i++ {
		e = append(e,
			[2]int{i, (i + 1) % 5},     // outer 5-cycle
			[2]int{5 + i, (i + 1) % 5}, // inner vertex i ~ outer neighbors
			[2]int{5 + i, (i + 4) % 5}, //
			[2]int{5 + i, 10},          // hub
		)
	}
	return mustEdges(t, e)
}

// crown is K_{n,n} minus a perfect matching. Bipartite, but Greedy in the
// order a0 b0 a1 b1 ... uses n colors.
func crown(t *testing.T, n int) (*graph.Graph[string], []string) {
	g := graph.New[string]()
	var order []string
	for i := 0; i < n; i++ {
		order = append(order, fmt.Sprintf("a%02d", i), fmt.Sprintf("b%02d", i))
		for j := 0; j < n; j++ {
			if i != j {
				require.NoError(t, g.AddEdge(fmt.Sprintf("a%02d", i), fmt.Sprintf("b%02d", j)))
			}
		}
	}
	return g, order
}

func random(rng *rand.Rand, n int, p float64) *graph.Graph[int] {
	g := graph.New[int]()
	for i := 0; i < n; i++ {
		g.AddVertex(i)
		for j := 0; j < i; j++ {
			if rng.Float64() < p {
				_ = g.AddEdge(i, j)
			}
		}
	}
	return g
}

// bruteChromatic tries every assignment of k colors for k = 1, 2, ...
func bruteChromatic(g *graph.Graph[int]) int {
	vs := g.Vertices()
	n := len(vs)
	if n == 0 {
		return 0
	}
	edges := g.Edges()
	for k := 1; ; k++ {
		colors := make([]int, n)
		for {
			ok := true
			for _, e := range edges {
				if colors[e[0]] == colors[e[1]] {
					ok = false
					break
				}
			}
			if ok {
				return k
			}
			i := 0
			for i < n && colors[i] == k-1 {
				colors[i] = 0
				i++
			}
			if i == n {
				break
			}
			colors[i]++
		}
	}
}

// --- graph type -------------------------------------------------------------

func TestGraph_Basics(t *testing.T) {
	g := graph.New[string]()
	require.NoError(t, g.AddEdge("b", "a"))
	require.NoError(t, g.AddEdge("a", "b"), "duplicate edge is a no-op")
	require.NoError(t, g.AddEdge("b", "c"))
	g.AddVertex("z")

	require.Equal(t, 4, g.Len())
	require.Equal(t, 2, g.EdgeCount())
	require.Equal(t, []string{"a", "b", "c", "z"}, g.Vertices())
	require.Equal(t, []string{"a", "c"}, g.Neighbors("b"))
	require.Equal(t, [][2]string{{"a", "b"}, {"b", "c"}}, g.Edges())
	require.True(t, g.HasEdge("a", "b"))
	require.True(t, g.HasEdge("b", "a"))
	require.False(t, g.HasEdge("a", "c"))
	require.Equal(t, 0, g.Degree("z"))
	require.Equal(t, 0, g.Degree("missing"))

	require.Error(t, g.AddEdge("q", "q"))
	_, err := graph.FromEdges([][2]int{{1, 1}})
	require.Error(t, err)
}

// --- coloring ---------------------------------------------------------------

func TestColoring_KnownGraphs(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name      string
		g         *graph.Graph[int]
		chromatic int
	}{
		{"empty", graph.New[int](), 0},
		{"single vertex", mustEdges(t, nil, 7), 1},
		{"K5", complete(t, 5), 5},
		{"C6", cycle(t, 6), 2},
		{"C7", cycle(t, 7), 3},
		{"Petersen", petersen(t), 3},
		{"Grötzsch", grotzsch(t), 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for name, c := range map[string]graph.Coloring[int]{
				"greedy":      graph.Greedy(tc.g, nil),
				"welshPowell": graph.WelshPowell(tc.g),
				"dsatur":      graph.DSatur(tc.g),
			} {
				require.NoError(t, graph.Validate(tc.g, c), name)
				require.GreaterOrEqual(t, c.NumColors(), tc.chromatic, name)
			}
			exact, err := graph.Exact(ctx, tc.g)
			require.NoError(t, err)
			require.NoError(t, graph.Validate(tc.g, exact))
			require.Equal(t, tc.chromatic, exact.NumColors())

			n, err := graph.ChromaticNumber(ctx, tc.g)
			require.NoError(t, err)
			require.Equal(t, tc.chromatic, n)
		})
	}
}

func TestGreedy_OrderMatters(t *testing.T) {
	g, badOrder := crown(t, 6)
	bad := graph.Greedy(g, badOrder)
	require.NoError(t, graph.Validate(g, bad))
	require.Equal(t, 6, bad.NumColors(), "the classic worst case for greedy")

	require.Equal(t, 2, graph.DSatur(g).NumColors())
	c, ok := graph.Bipartite(g)
	require.True(t, ok)
	require.Equal(t, 2, c.NumColors())
}

func TestGreedy_PartialAndBogusOrder(t *testing.T) {
	g := mustEdges(t, [][2]int{{1, 2}, {2, 3}})
	c := graph.Greedy(g, []int{2, 99, 2})
	require.NoError(t, graph.Validate(g, c))
	require.Equal(t, 0, c[2], "first in order gets color 0")
	require.Equal(t, 1, c[1])
	require.Equal(t, 1, c[3])
}

func TestBipartite(t *testing.T) {
	c, ok := graph.Bipartite(cycle(t, 8))
	require.True(t, ok)
	require.NoError(t, graph.Validate(cycle(t, 8), c))
	require.Equal(t, 0, c[0])

	_, ok = graph.Bipartite(cycle(t, 5))
	require.False(t, ok)

	g := mustEdges(t, [][2]int{{0, 1}, {5, 6}}, 9)
	c, ok = graph.Bipartite(g)
	require.True(t, ok)
	require.Equal(t, graph.Coloring[int]{0: 0, 1: 1, 5: 0, 6: 1, 9: 0}, c)
}

func TestClassesAndValidate(t *testing.T) {
	g := mustEdges(t, [][2]string{{"build", "deploy"}, {"build", "test"}, {"lint", "build"}}, "docs")
	c := graph.DSatur(g)
	require.NoError(t, graph.Validate(g, c))
	require.Equal(t, [][]string{{"build", "docs"}, {"deploy", "lint", "test"}}, c.Classes())

	require.Error(t, graph.Validate(g, graph.Coloring[string]{"build": 0}), "uncolored vertices")
	bad := graph.Coloring[string]{"build": 0, "deploy": 0, "test": 1, "lint": 1, "docs": 0}
	require.ErrorContains(t, graph.Validate(g, bad), "build–deploy")
	neg := graph.Coloring[string]{"build": -1, "deploy": 0, "test": 0, "lint": 0, "docs": 0}
	require.Error(t, graph.Validate(g, neg))
	extra := graph.Coloring[string]{"build": 0, "deploy": 1, "test": 1, "lint": 1, "docs": 1, "ghost": 2}
	require.ErrorContains(t, graph.Validate(g, extra), "ghost")
}

func TestColoring_Deterministic(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	g := random(rng, 40, 0.3)
	first := graph.DSatur(g)
	for i := 0; i < 20; i++ {
		require.Equal(t, first, graph.DSatur(g))
	}
	ex1, err := graph.Exact(context.Background(), g)
	require.NoError(t, err)
	ex2, err := graph.Exact(context.Background(), g)
	require.NoError(t, err)
	require.Equal(t, ex1, ex2)
}

func TestExact_MatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	for trial := 0; trial < 400; trial++ {
		g := random(rng, 1+rng.Intn(8), rng.Float64())
		want := bruteChromatic(g)
		c, err := graph.Exact(context.Background(), g)
		require.NoError(t, err)
		require.NoError(t, graph.Validate(g, c))
		require.Equal(t, want, c.NumColors(), "trial %d: %v", trial, g.Edges())

		for name, h := range map[string]graph.Coloring[int]{
			"greedy": graph.Greedy(g, nil), "welshPowell": graph.WelshPowell(g), "dsatur": graph.DSatur(g),
		} {
			require.NoError(t, graph.Validate(g, h), name)
			require.GreaterOrEqual(t, h.NumColors(), want, name)
		}
	}
}

func TestDSatur_OptimalOnBipartite(t *testing.T) {
	rng := rand.New(rand.NewSource(13))
	for trial := 0; trial < 200; trial++ {
		g := graph.New[int]()
		left, right := 1+rng.Intn(12), 1+rng.Intn(12)
		for i := 0; i < left; i++ {
			for j := 0; j < right; j++ {
				if rng.Float64() < 0.4 {
					require.NoError(t, g.AddEdge(i, 100+j))
				}
			}
		}
		if g.EdgeCount() == 0 {
			continue
		}
		require.Equal(t, 2, graph.DSatur(g).NumColors(), "trial %d", trial)
	}
}

func TestExact_MediumRandomGraphs(t *testing.T) {
	rng := rand.New(rand.NewSource(17))
	for trial := 0; trial < 20; trial++ {
		g := random(rng, 30, 0.3)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		c, err := graph.Exact(ctx, g)
		cancel()
		require.NoError(t, err)
		require.NoError(t, graph.Validate(g, c))
		require.LessOrEqual(t, c.NumColors(), graph.DSatur(g).NumColors())
	}
}

func TestExact_HonorsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := graph.Exact(ctx, grotzsch(t))
	require.ErrorIs(t, err, context.Canceled)

	// A hard instance with a tiny deadline stops promptly.
	g := random(rand.New(rand.NewSource(19)), 120, 0.5)
	ctx, cancel = context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = graph.Exact(ctx, g)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), 5*time.Second)
}
