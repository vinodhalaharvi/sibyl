// Package dp is a small library of dynamic-programming algorithms: a
// memoization helper for writing your own recurrences, and the classic
// problems applications keep rediscovering (knapsack, coin change, longest
// common subsequence, edit distance, longest increasing subsequence,
// weighted interval scheduling, maximum subarray).
//
// Every function is pure and deterministic: same input, same output, no
// goroutines, no clocks, no map-iteration order leaking into results. That
// makes them safe to call from Temporal workflow code as well as from
// activities, and it is why ties are always broken the same documented way.
//
// The package depends on the standard library only.
package dp

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"sort"
)

// Number is any built-in integer or floating-point type.
type Number interface {
	~int | ~int8 | ~int16 | ~int32 | ~int64 |
		~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 |
		~float32 | ~float64
}

// ErrInvalidInput is wrapped by every error this package returns for
// malformed arguments (negative capacities, mismatched lengths, ...).
var ErrInvalidInput = errors.New("dp: invalid input")

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidInput, fmt.Sprintf(format, args...))
}

// === Memoization ===========================================================

// Memo turns a recurrence into a memoized function. The recurrence receives
// rec, which it calls for subproblems instead of calling itself, so every
// subproblem is computed at most once:
//
//	fib := dp.Memo(func(rec func(int) int, n int) int {
//		if n < 2 {
//			return n
//		}
//		return rec(n-1) + rec(n-2)
//	})
//	fib(90) // 2880067194370816120, in 91 evaluations
//
// The cache lives as long as the returned function. It is not safe for
// concurrent use; build one per goroutine. Recursion depth equals the
// longest chain of subproblem calls, so very deep recurrences are better
// written bottom-up.
func Memo[K comparable, V any](f func(rec func(K) V, k K) V) func(K) V {
	cache := make(map[K]V)
	var rec func(K) V
	rec = func(k K) V {
		if v, ok := cache[k]; ok {
			return v
		}
		v := f(rec, k)
		cache[k] = v
		return v
	}
	return rec
}

// === Knapsack ==============================================================

// Knapsack solves 0/1 knapsack: choose a subset of items, each used at most
// once, whose total weight is at most capacity and whose total value is as
// large as possible. It returns that value and the chosen item indices in
// ascending order.
//
// Weights are non-negative integers; time and memory are
// O(len(items) * capacity). Items with non-positive value are never chosen.
// Among equally valuable subsets, the one found by preferring to skip
// higher-indexed items is returned.
func Knapsack[V Number](weights []int, values []V, capacity int) (V, []int, error) {
	var zero V
	if len(weights) != len(values) {
		return zero, nil, invalid("knapsack: %d weights but %d values", len(weights), len(values))
	}
	if capacity < 0 {
		return zero, nil, invalid("knapsack: negative capacity %d", capacity)
	}
	for i, w := range weights {
		if w < 0 {
			return zero, nil, invalid("knapsack: item %d has negative weight %d", i, w)
		}
	}

	n := len(weights)
	// best[i][c]: best value using items [0, i) with capacity c.
	best := make([][]V, n+1)
	for i := range best {
		best[i] = make([]V, capacity+1)
	}
	for i := 1; i <= n; i++ {
		w, v := weights[i-1], values[i-1]
		for c := 0; c <= capacity; c++ {
			best[i][c] = best[i-1][c]
			if w <= c && best[i-1][c-w]+v > best[i][c] {
				best[i][c] = best[i-1][c-w] + v
			}
		}
	}

	var chosen []int
	c := capacity
	for i := n; i > 0; i-- {
		if best[i][c] != best[i-1][c] {
			chosen = append(chosen, i-1)
			c -= weights[i-1]
		}
	}
	slices.Reverse(chosen)
	return best[n][capacity], chosen, nil
}

// === Coin change ===========================================================

// MinCoins returns the fewest coins from the given denominations (each
// usable any number of times) that sum to amount, and one such multiset of
// coins in ascending order. ok is false if amount cannot be made.
// MinCoins(coins, 0) is (0, nil, true).
//
// Denominations must be positive. Time is O(len(coins) * amount).
func MinCoins(coins []int, amount int) (count int, used []int, ok bool, err error) {
	if amount < 0 {
		return 0, nil, false, invalid("coins: negative amount %d", amount)
	}
	for i, c := range coins {
		if c <= 0 {
			return 0, nil, false, invalid("coins: denomination %d is %d, must be positive", i, c)
		}
	}

	const unreachable = -1
	fewest := make([]int, amount+1) // fewest[a]: coins to make a, or unreachable
	last := make([]int, amount+1)   // last[a]: a coin used in an optimal way to make a
	for a := 1; a <= amount; a++ {
		fewest[a] = unreachable
		for _, c := range coins {
			if c <= a && fewest[a-c] != unreachable &&
				(fewest[a] == unreachable || fewest[a-c]+1 < fewest[a]) {
				fewest[a] = fewest[a-c] + 1
				last[a] = c
			}
		}
	}
	if fewest[amount] == unreachable {
		return 0, nil, false, nil
	}
	for a := amount; a > 0; a -= last[a] {
		used = append(used, last[a])
	}
	slices.Sort(used)
	return fewest[amount], used, true, nil
}

// CoinWays returns the number of distinct multisets of coins (order does
// not matter, each denomination usable any number of times) that sum to
// amount. CoinWays(coins, 0) is 1. Repeated denominations are counted once.
//
// The count grows quickly; it is returned as uint64 and wraps on overflow.
func CoinWays(coins []int, amount int) (uint64, error) {
	if amount < 0 {
		return 0, invalid("coins: negative amount %d", amount)
	}
	seen := make(map[int]bool, len(coins))
	ways := make([]uint64, amount+1)
	ways[0] = 1
	for i, c := range coins {
		if c <= 0 {
			return 0, invalid("coins: denomination %d is %d, must be positive", i, c)
		}
		if seen[c] {
			continue
		}
		seen[c] = true
		for a := c; a <= amount; a++ {
			ways[a] += ways[a-c]
		}
	}
	return ways[amount], nil
}

// === Sequences =============================================================

// LCS returns a longest common subsequence of a and b: the longest sequence
// whose elements appear in both, in order but not necessarily contiguously.
// Time and memory are O(len(a) * len(b)).
func LCS[T comparable](a, b []T) []T {
	n, m := len(a), len(b)
	// length[i][j]: LCS length of a[i:] and b[j:].
	length := make([][]int, n+1)
	for i := range length {
		length[i] = make([]int, m+1)
	}
	for i := n - 1; i >= 0; i-- {
		for j := m - 1; j >= 0; j-- {
			if a[i] == b[j] {
				length[i][j] = length[i+1][j+1] + 1
			} else {
				length[i][j] = max(length[i+1][j], length[i][j+1])
			}
		}
	}
	out := make([]T, 0, length[0][0])
	for i, j := 0, 0; i < n && j < m; {
		switch {
		case a[i] == b[j]:
			out = append(out, a[i])
			i++
			j++
		case length[i+1][j] >= length[i][j+1]:
			i++
		default:
			j++
		}
	}
	return out
}

// EditOp is one step of an edit script.
type EditOp int

const (
	// Keep leaves an element unchanged.
	Keep EditOp = iota
	// Substitute replaces an element of a with one of b.
	Substitute
	// Insert adds an element of b.
	Insert
	// Delete removes an element of a.
	Delete
)

func (op EditOp) String() string {
	switch op {
	case Keep:
		return "keep"
	case Substitute:
		return "substitute"
	case Insert:
		return "insert"
	case Delete:
		return "delete"
	}
	return fmt.Sprintf("EditOp(%d)", int(op))
}

// EditDistance returns the Levenshtein distance between a and b (the fewest
// single-element insertions, deletions and substitutions that turn a into
// b) and one shortest edit script. The script has one entry per step,
// Keep included, so applying it walks both sequences from the start.
// Time and memory are O(len(a) * len(b)).
func EditDistance[T comparable](a, b []T) (int, []EditOp) {
	n, m := len(a), len(b)
	// d[i][j]: distance between a[i:] and b[j:].
	d := make([][]int, n+1)
	for i := range d {
		d[i] = make([]int, m+1)
		d[i][m] = n - i
	}
	for j := 0; j <= m; j++ {
		d[n][j] = m - j
	}
	for i := n - 1; i >= 0; i-- {
		for j := m - 1; j >= 0; j-- {
			if a[i] == b[j] {
				d[i][j] = d[i+1][j+1]
			} else {
				d[i][j] = 1 + min(d[i+1][j+1], d[i+1][j], d[i][j+1])
			}
		}
	}

	ops := make([]EditOp, 0, max(n, m))
	i, j := 0, 0
	for i < n || j < m {
		switch {
		case i < n && j < m && a[i] == b[j]:
			ops = append(ops, Keep)
			i++
			j++
		case i < n && j < m && d[i][j] == d[i+1][j+1]+1:
			ops = append(ops, Substitute)
			i++
			j++
		case i < n && d[i][j] == d[i+1][j]+1:
			ops = append(ops, Delete)
			i++
		default:
			ops = append(ops, Insert)
			j++
		}
	}
	return d[0][0], ops
}

// Levenshtein is EditDistance over the runes of two strings, distance only.
func Levenshtein(a, b string) int {
	d, _ := EditDistance([]rune(a), []rune(b))
	return d
}

// LIS returns the indices of a longest strictly increasing subsequence of
// xs, in ascending order. Among longest subsequences, it returns the one
// ending with the smallest possible values. Time is O(n log n).
func LIS[T cmp.Ordered](xs []T) []int {
	// tails[k]: index of the smallest tail of an increasing run of length k+1.
	var tails []int
	prev := make([]int, len(xs))
	for i, x := range xs {
		k, _ := slices.BinarySearchFunc(tails, x, func(idx int, target T) int {
			return cmp.Compare(xs[idx], target)
		})
		if k > 0 {
			prev[i] = tails[k-1]
		} else {
			prev[i] = -1
		}
		if k == len(tails) {
			tails = append(tails, i)
		} else {
			tails[k] = i
		}
	}
	out := make([]int, len(tails))
	if len(tails) == 0 {
		return out
	}
	for k, i := len(tails)-1, tails[len(tails)-1]; k >= 0; k, i = k-1, prev[i] {
		out[k] = i
	}
	return out
}

// MaxSubarray returns the largest sum of a non-empty contiguous run of xs
// and its bounds as a half-open range xs[lo:hi] (Kadane's algorithm). Among
// equal sums, the earliest and then shortest run wins. For an empty slice
// it returns (0, 0, 0).
func MaxSubarray[V Number](xs []V) (sum V, lo, hi int) {
	if len(xs) == 0 {
		return 0, 0, 0
	}
	sum, lo, hi = xs[0], 0, 1
	run, runLo := xs[0], 0
	for i := 1; i < len(xs); i++ {
		if run <= 0 {
			run, runLo = xs[i], i
		} else {
			run += xs[i]
		}
		if run > sum {
			sum, lo, hi = run, runLo, i+1
		}
	}
	return sum, lo, hi
}

// === Scheduling ============================================================

// Interval is a job occupying the half-open time range [Start, End) and
// worth Weight if scheduled.
type Interval[V Number] struct {
	Start, End int
	Weight     V
}

// WeightedIntervals chooses a set of pairwise non-overlapping intervals
// with the greatest total weight (weighted interval scheduling). Two
// intervals overlap when each starts before the other ends, so intervals
// that merely touch, one ending where the next starts, do not; an empty
// interval [t, t) overlaps only the intervals with t strictly inside. It
// returns the total and the chosen indices into intervals, in ascending
// order of index. Time is O(n log n).
func WeightedIntervals[V Number](intervals []Interval[V]) (V, []int, error) {
	var zero V
	for i, iv := range intervals {
		if iv.End < iv.Start {
			return zero, nil, invalid("intervals: interval %d ends (%d) before it starts (%d)", i, iv.End, iv.Start)
		}
	}
	n := len(intervals)
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	// Order by end, then start. The start tie-break puts an empty
	// interval [e, e) after the others ending at e, so that every interval
	// compatible with interval k ends no later than k starts and the
	// compatible ones form a prefix of this order.
	slices.SortStableFunc(order, func(x, y int) int {
		return cmp.Or(
			cmp.Compare(intervals[x].End, intervals[y].End),
			cmp.Compare(intervals[x].Start, intervals[y].Start),
		)
	})

	// best[k]: best total using the first k intervals in end order.
	best := make([]V, n+1)
	// compat[k]: how many of the first k-1 (by end) end at or before
	// interval k-1 starts.
	compat := make([]int, n+1)
	for k := 1; k <= n; k++ {
		iv := intervals[order[k-1]]
		compat[k] = sort.Search(k-1, func(p int) bool { return intervals[order[p]].End > iv.Start })
		best[k] = best[k-1]
		if take := best[compat[k]] + iv.Weight; take > best[k] {
			best[k] = take
		}
	}

	var chosen []int
	for k := n; k > 0; {
		if best[k] == best[k-1] {
			k--
			continue
		}
		chosen = append(chosen, order[k-1])
		k = compat[k]
	}
	slices.Sort(chosen)
	return best[n], chosen, nil
}
