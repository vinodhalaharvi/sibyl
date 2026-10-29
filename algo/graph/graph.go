// Package graph is an undirected graph type and vertex-coloring algorithms
// on it.
//
// A vertex coloring gives every vertex a color (a small integer) so that
// no edge joins two vertices of the same color. Read an edge as "these two
// conflict" and the color classes become groups of mutually compatible
// things: jobs that can run in the same time slot, exams that can share a
// period, variables that can share a register, plan nodes that can share a
// machine. The fewer colors, the fewer slots.
//
// Finding the fewest colors (the chromatic number) is NP-hard, so the
// package offers a ladder of algorithms:
//
//   - Greedy colors vertices in a given order: fast, quality depends on
//     the order.
//   - WelshPowell is Greedy in order of decreasing degree.
//   - DSatur colors the most constrained vertex next; usually the best
//     heuristic, and exact on bipartite graphs, cycles and wheels.
//   - Bipartite reports whether two colors suffice and finds them in
//     linear time.
//   - Exact finds a minimum coloring by branch and bound. Exponential in
//     the worst case; it takes a context so a caller can bound its time.
//
// Everything is deterministic: vertices are visited in sorted order and
// ties are broken by vertex order, never by map iteration. The same graph
// always gets the same coloring, which is what Temporal workflow replay
// requires. The package depends on the standard library only.
package graph

import (
	"cmp"
	"fmt"
	"slices"
)

// Graph is a simple undirected graph: no self-loops, no parallel edges.
// Vertices are any ordered type (ints, strings, ...) so that iteration can
// be sorted and results reproducible. The zero value is not usable; call
// New.
type Graph[V cmp.Ordered] struct {
	adj   map[V]map[V]struct{}
	edges int
}

// New returns an empty graph.
func New[V cmp.Ordered]() *Graph[V] {
	return &Graph[V]{adj: make(map[V]map[V]struct{})}
}

// FromEdges returns a graph with the given edges and, additionally, the
// given isolated vertices (vertices already on an edge may be repeated).
func FromEdges[V cmp.Ordered](edges [][2]V, vertices ...V) (*Graph[V], error) {
	g := New[V]()
	for _, v := range vertices {
		g.AddVertex(v)
	}
	for _, e := range edges {
		if err := g.AddEdge(e[0], e[1]); err != nil {
			return nil, err
		}
	}
	return g, nil
}

// AddVertex adds v if it is not already present.
func (g *Graph[V]) AddVertex(v V) {
	if _, ok := g.adj[v]; !ok {
		g.adj[v] = make(map[V]struct{})
	}
}

// AddEdge adds the undirected edge u–v, adding either vertex if needed.
// Adding an existing edge is a no-op. A self-loop is an error: a vertex
// that conflicts with itself cannot be colored.
func (g *Graph[V]) AddEdge(u, v V) error {
	if u == v {
		return fmt.Errorf("graph: self-loop on %v", u)
	}
	g.AddVertex(u)
	g.AddVertex(v)
	if _, ok := g.adj[u][v]; ok {
		return nil
	}
	g.adj[u][v] = struct{}{}
	g.adj[v][u] = struct{}{}
	g.edges++
	return nil
}

// HasVertex reports whether v is in the graph.
func (g *Graph[V]) HasVertex(v V) bool {
	_, ok := g.adj[v]
	return ok
}

// HasEdge reports whether u–v is an edge.
func (g *Graph[V]) HasEdge(u, v V) bool {
	_, ok := g.adj[u][v]
	return ok
}

// Len is the number of vertices.
func (g *Graph[V]) Len() int { return len(g.adj) }

// EdgeCount is the number of edges.
func (g *Graph[V]) EdgeCount() int { return g.edges }

// Degree is the number of neighbors of v (0 if v is absent).
func (g *Graph[V]) Degree(v V) int { return len(g.adj[v]) }

// Vertices returns every vertex in ascending order.
func (g *Graph[V]) Vertices() []V {
	out := make([]V, 0, len(g.adj))
	for v := range g.adj {
		out = append(out, v)
	}
	slices.Sort(out)
	return out
}

// Neighbors returns the neighbors of v in ascending order.
func (g *Graph[V]) Neighbors(v V) []V {
	out := make([]V, 0, len(g.adj[v]))
	for u := range g.adj[v] {
		out = append(out, u)
	}
	slices.Sort(out)
	return out
}

// Edges returns every edge once, as [lesser, greater], in ascending order.
func (g *Graph[V]) Edges() [][2]V {
	out := make([][2]V, 0, g.edges)
	for _, u := range g.Vertices() {
		for _, v := range g.Neighbors(u) {
			if u < v {
				out = append(out, [2]V{u, v})
			}
		}
	}
	return out
}

// indexed is a dense copy of a graph: vertex i of verts has neighbors
// adj[i], both sorted. The coloring algorithms work on it so their inner
// loops index slices instead of hashing.
type indexed[V cmp.Ordered] struct {
	verts []V
	adj   [][]int
}

func (g *Graph[V]) indexed() indexed[V] {
	verts := g.Vertices()
	pos := make(map[V]int, len(verts))
	for i, v := range verts {
		pos[v] = i
	}
	adj := make([][]int, len(verts))
	for i, v := range verts {
		adj[i] = make([]int, 0, len(g.adj[v]))
		for u := range g.adj[v] {
			adj[i] = append(adj[i], pos[u])
		}
		slices.Sort(adj[i])
	}
	return indexed[V]{verts: verts, adj: adj}
}
