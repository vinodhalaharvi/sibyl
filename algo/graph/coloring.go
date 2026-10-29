package graph

import (
	"cmp"
	"context"
	"fmt"
	"slices"
)

// Coloring maps each vertex to its color. Colors are 0, 1, ..., k-1 for a
// coloring that uses k colors.
type Coloring[V cmp.Ordered] map[V]int

// NumColors is the number of distinct colors c uses.
func (c Coloring[V]) NumColors() int {
	seen := make(map[int]struct{})
	for _, col := range c {
		seen[col] = struct{}{}
	}
	return len(seen)
}

// Classes groups vertices by color: Classes()[i] holds the vertices of
// color i in ascending order. Each class is an independent set, so for a
// conflict graph each class is a batch of things that can happen together.
func (c Coloring[V]) Classes() [][]V {
	maxColor := -1
	for _, col := range c {
		maxColor = max(maxColor, col)
	}
	out := make([][]V, maxColor+1)
	for v, col := range c {
		out[col] = append(out[col], v)
	}
	for _, class := range out {
		slices.Sort(class)
	}
	return out
}

// Validate checks that c is a proper coloring of g: every vertex of g has
// a non-negative color, c colors nothing outside g, and no edge joins two
// vertices of the same color.
func Validate[V cmp.Ordered](g *Graph[V], c Coloring[V]) error {
	for _, v := range g.Vertices() {
		col, ok := c[v]
		if !ok {
			return fmt.Errorf("graph: vertex %v is not colored", v)
		}
		if col < 0 {
			return fmt.Errorf("graph: vertex %v has negative color %d", v, col)
		}
	}
	if len(c) != g.Len() {
		for v := range c {
			if !g.HasVertex(v) {
				return fmt.Errorf("graph: coloring names %v, which is not in the graph", v)
			}
		}
	}
	for _, e := range g.Edges() {
		if c[e[0]] == c[e[1]] {
			return fmt.Errorf("graph: edge %v–%v joins two vertices of color %d", e[0], e[1], c[e[0]])
		}
	}
	return nil
}

// fromIndexed turns per-index colors back into a Coloring.
func fromIndexed[V cmp.Ordered](ix indexed[V], colors []int) Coloring[V] {
	out := make(Coloring[V], len(colors))
	for i, col := range colors {
		out[ix.verts[i]] = col
	}
	return out
}

// smallestFree is the least color not used by any colored neighbor of i.
// used is scratch space of length at least len(adj[i])+1.
func smallestFree(adj []int, colors []int, used []bool) int {
	clear(used)
	for _, u := range adj {
		if c := colors[u]; c >= 0 && c < len(used) {
			used[c] = true
		}
	}
	for c, taken := range used {
		if !taken {
			return c
		}
	}
	return len(used) // unreachable: len(adj)+1 slots, at most len(adj) taken
}

// Greedy colors vertices one at a time in the given order, giving each the
// smallest color none of its already-colored neighbors has. Vertices of g
// missing from order are colored afterwards in ascending order; entries of
// order not in g, and repeats, are ignored.
//
// Greedy never uses more than (maximum degree + 1) colors, and some order
// always yields a minimum coloring, but a poor order can do much worse
// than the minimum.
func Greedy[V cmp.Ordered](g *Graph[V], order []V) Coloring[V] {
	ix := g.indexed()
	pos := make(map[V]int, len(ix.verts))
	for i, v := range ix.verts {
		pos[v] = i
	}
	seq := make([]int, 0, len(ix.verts))
	queued := make([]bool, len(ix.verts))
	for _, v := range order {
		if i, ok := pos[v]; ok && !queued[i] {
			queued[i] = true
			seq = append(seq, i)
		}
	}
	for i := range ix.verts {
		if !queued[i] {
			seq = append(seq, i)
		}
	}
	return fromIndexed(ix, greedyIndexed(ix, seq))
}

func greedyIndexed[V cmp.Ordered](ix indexed[V], seq []int) []int {
	colors := make([]int, len(ix.verts))
	for i := range colors {
		colors[i] = -1
	}
	maxDeg := 0
	for _, a := range ix.adj {
		maxDeg = max(maxDeg, len(a))
	}
	used := make([]bool, maxDeg+1)
	for _, i := range seq {
		colors[i] = smallestFree(ix.adj[i], colors, used[:len(ix.adj[i])+1])
	}
	return colors
}

// WelshPowell is Greedy in order of decreasing degree (ties by ascending
// vertex). It uses at most max over i of min(d_i + 1, i) colors, where
// d_1 >= d_2 >= ... are the degrees.
func WelshPowell[V cmp.Ordered](g *Graph[V]) Coloring[V] {
	ix := g.indexed()
	seq := make([]int, len(ix.verts))
	for i := range seq {
		seq[i] = i
	}
	slices.SortStableFunc(seq, func(a, b int) int {
		return cmp.Compare(len(ix.adj[b]), len(ix.adj[a]))
	})
	return fromIndexed(ix, greedyIndexed(ix, seq))
}

// DSatur colors, at each step, the uncolored vertex whose neighbors
// already show the most distinct colors (its saturation), breaking ties by
// most uncolored neighbors and then by ascending vertex, and gives it the
// smallest free color (Brélaz, 1979). It is the strongest of the
// heuristics here and finds an optimal coloring of every bipartite graph,
// cycle and wheel. Time is O(n²) plus the edges.
func DSatur[V cmp.Ordered](g *Graph[V]) Coloring[V] {
	ix := g.indexed()
	return fromIndexed(ix, dsaturIndexed(ix))
}

func dsaturIndexed[V cmp.Ordered](ix indexed[V]) []int {
	n := len(ix.verts)
	colors := make([]int, n)
	for i := range colors {
		colors[i] = -1
	}
	// neighborColors[i] counts, per color, the colored neighbors of i;
	// saturation[i] is how many of those counts are non-zero.
	neighborColors := make([]map[int]int, n)
	saturation := make([]int, n)
	uncoloredDeg := make([]int, n)
	for i := range ix.verts {
		neighborColors[i] = make(map[int]int)
		uncoloredDeg[i] = len(ix.adj[i])
	}
	maxDeg := 0
	for _, a := range ix.adj {
		maxDeg = max(maxDeg, len(a))
	}
	used := make([]bool, maxDeg+1)

	for step := 0; step < n; step++ {
		pick := -1
		for i := 0; i < n; i++ {
			if colors[i] >= 0 {
				continue
			}
			if pick < 0 || saturation[i] > saturation[pick] ||
				(saturation[i] == saturation[pick] && uncoloredDeg[i] > uncoloredDeg[pick]) {
				pick = i
			}
		}
		c := smallestFree(ix.adj[pick], colors, used[:len(ix.adj[pick])+1])
		colors[pick] = c
		for _, u := range ix.adj[pick] {
			uncoloredDeg[u]--
			if colors[u] < 0 {
				if neighborColors[u][c] == 0 {
					saturation[u]++
				}
				neighborColors[u][c]++
			}
		}
	}
	return colors
}

// Bipartite reports whether g can be colored with two colors and, if so,
// returns such a coloring, found by breadth-first search in linear time.
// In each connected component the least vertex gets color 0. A graph with
// no edges is bipartite; its coloring uses only color 0.
func Bipartite[V cmp.Ordered](g *Graph[V]) (Coloring[V], bool) {
	ix := g.indexed()
	colors := make([]int, len(ix.verts))
	for i := range colors {
		colors[i] = -1
	}
	queue := make([]int, 0, len(ix.verts))
	for s := range ix.verts {
		if colors[s] >= 0 {
			continue
		}
		colors[s] = 0
		queue = append(queue[:0], s)
		for len(queue) > 0 {
			i := queue[0]
			queue = queue[1:]
			for _, u := range ix.adj[i] {
				switch colors[u] {
				case -1:
					colors[u] = 1 - colors[i]
					queue = append(queue, u)
				case colors[i]:
					return nil, false
				}
			}
		}
	}
	return fromIndexed(ix, colors), true
}

// ChromaticNumber is the number of colors in an Exact coloring of g.
func ChromaticNumber[V cmp.Ordered](ctx context.Context, g *Graph[V]) (int, error) {
	c, err := Exact(ctx, g)
	if err != nil {
		return 0, err
	}
	return c.NumColors(), nil
}

// ctxCheckEvery is how many search nodes Exact visits between checks of
// its context.
const ctxCheckEvery = 1024

// Exact returns a coloring of g with the fewest possible colors.
//
// It starts from the DSatur coloring (k colors) and a greedily found
// clique (a lower bound: a clique of size q needs q colors), then searches
// for a (k-1)-coloring, a (k-2)-coloring, and so on, until a search fails
// or the clique bound is met. Each search is depth-first, always branching
// on the most saturated vertex, and opens at most one new color per step
// so that colorings differing only by renaming colors are explored once.
//
// The worst case is exponential. Graphs of a few dozen vertices are
// usually instant; for anything larger, pass a context with a deadline.
// If ctx ends first, Exact returns ctx's error and no coloring; DSatur's
// coloring is always a valid fallback.
func Exact[V cmp.Ordered](ctx context.Context, g *Graph[V]) (Coloring[V], error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ix := g.indexed()
	best := dsaturIndexed(ix)
	k := 0
	for _, c := range best {
		k = max(k, c+1)
	}
	lower := greedyCliqueSize(ix)

	s := &search[V]{ctx: ctx, ix: ix}
	for target := k - 1; target >= lower && target >= 1; target-- {
		colors, ok, err := s.colorWith(target)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		best = colors
	}
	return fromIndexed(ix, best), nil
}

// greedyCliqueSize grows a clique from every vertex, adding candidates in
// order of decreasing degree, and returns the largest found.
func greedyCliqueSize[V cmp.Ordered](ix indexed[V]) int {
	n := len(ix.verts)
	if n == 0 {
		return 0
	}
	byDegree := make([]int, n)
	for i := range byDegree {
		byDegree[i] = i
	}
	slices.SortStableFunc(byDegree, func(a, b int) int {
		return cmp.Compare(len(ix.adj[b]), len(ix.adj[a]))
	})
	adjacent := func(a, b int) bool {
		_, found := slices.BinarySearch(ix.adj[a], b)
		return found
	}

	best := 1
	for _, start := range byDegree {
		if len(ix.adj[start])+1 <= best {
			continue // cannot beat best from here
		}
		clique := []int{start}
		for _, cand := range byDegree {
			if cand == start {
				continue
			}
			all := true
			for _, m := range clique {
				if !adjacent(cand, m) {
					all = false
					break
				}
			}
			if all {
				clique = append(clique, cand)
			}
		}
		best = max(best, len(clique))
	}
	return best
}

// search is one Exact run's state.
type search[V cmp.Ordered] struct {
	ctx   context.Context
	ix    indexed[V]
	steps int
}

// colorWith looks for a coloring with at most k colors.
func (s *search[V]) colorWith(k int) ([]int, bool, error) {
	n := len(s.ix.verts)
	colors := make([]int, n)
	for i := range colors {
		colors[i] = -1
	}
	// count[i][c]: colored neighbors of i with color c.
	count := make([][]int, n)
	for i := range count {
		count[i] = make([]int, k)
	}
	saturation := make([]int, n)

	assign := func(i, c int, delta int) {
		colors[i] = c
		if delta < 0 {
			colors[i] = -1
		}
		for _, u := range s.ix.adj[i] {
			before := count[u][c]
			count[u][c] += delta
			switch {
			case before == 0 && delta > 0:
				saturation[u]++
			case before == 1 && delta < 0:
				saturation[u]--
			}
		}
	}

	var dfs func(colored, used int) (bool, error)
	dfs = func(colored, used int) (bool, error) {
		if colored == n {
			return true, nil
		}
		s.steps++
		if s.steps%ctxCheckEvery == 0 {
			if err := s.ctx.Err(); err != nil {
				return false, err
			}
		}
		// Branch on the most saturated uncolored vertex; ties by degree,
		// then by index.
		pick := -1
		for i := 0; i < n; i++ {
			if colors[i] >= 0 {
				continue
			}
			if pick < 0 || saturation[i] > saturation[pick] ||
				(saturation[i] == saturation[pick] && len(s.ix.adj[i]) > len(s.ix.adj[pick])) {
				pick = i
			}
		}
		if saturation[pick] >= k {
			return false, nil // every color is blocked
		}
		// Colors beyond used are interchangeable; trying one of them is
		// enough.
		for c := 0; c < min(used+1, k); c++ {
			if count[pick][c] > 0 {
				continue
			}
			assign(pick, c, +1)
			ok, err := dfs(colored+1, max(used, c+1))
			if ok || err != nil {
				return ok, err
			}
			assign(pick, c, -1)
		}
		return false, nil
	}

	if err := s.ctx.Err(); err != nil {
		return nil, false, err
	}
	ok, err := dfs(0, 0)
	if err != nil || !ok {
		return nil, false, err
	}
	return colors, true, nil
}
