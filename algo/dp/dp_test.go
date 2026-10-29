package dp_test

import (
	"errors"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vinodhalaharvi/sibyl/algo/dp"
)

func TestMemo_Fibonacci(t *testing.T) {
	calls := 0
	fib := dp.Memo(func(rec func(int) int, n int) int {
		calls++
		if n < 2 {
			return n
		}
		return rec(n-1) + rec(n-2)
	})
	require.Equal(t, 2880067194370816120, fib(90))
	require.Equal(t, 91, calls, "each subproblem evaluated once")
	fib(90)
	require.Equal(t, 91, calls, "second call is a cache hit")
}

func TestMemo_GridPaths(t *testing.T) {
	type cell struct{ r, c int }
	paths := dp.Memo(func(rec func(cell) int, k cell) int {
		if k.r == 0 || k.c == 0 {
			return 1
		}
		return rec(cell{k.r - 1, k.c}) + rec(cell{k.r, k.c - 1})
	})
	require.Equal(t, 184756, paths(cell{10, 10})) // C(20,10)
}

func TestKnapsack_Classic(t *testing.T) {
	best, chosen, err := dp.Knapsack([]int{1, 3, 4, 5}, []int{1, 4, 5, 7}, 7)
	require.NoError(t, err)
	require.Equal(t, 9, best)
	require.Equal(t, []int{1, 2}, chosen)
}

func TestKnapsack_Float(t *testing.T) {
	best, chosen, err := dp.Knapsack([]int{2, 2, 3}, []float64{1.5, 2.5, 3.25}, 4)
	require.NoError(t, err)
	require.InDelta(t, 4.0, best, 1e-9)
	require.Equal(t, []int{0, 1}, chosen)
}

func TestKnapsack_Edges(t *testing.T) {
	best, chosen, err := dp.Knapsack[int](nil, nil, 10)
	require.NoError(t, err)
	require.Zero(t, best)
	require.Empty(t, chosen)

	best, chosen, err = dp.Knapsack([]int{0, 5}, []int{3, 10}, 0)
	require.NoError(t, err)
	require.Equal(t, 3, best, "zero-weight item fits in zero capacity")
	require.Equal(t, []int{0}, chosen)

	_, chosen, err = dp.Knapsack([]int{1}, []int{-5}, 3)
	require.NoError(t, err)
	require.Empty(t, chosen, "negative-value items are never chosen")
}

func TestKnapsack_Invalid(t *testing.T) {
	for name, fn := range map[string]func() error{
		"mismatch":     func() error { _, _, err := dp.Knapsack([]int{1}, []int{}, 1); return err },
		"neg capacity": func() error { _, _, err := dp.Knapsack([]int{1}, []int{1}, -1); return err },
		"neg weight":   func() error { _, _, err := dp.Knapsack([]int{-1}, []int{1}, 1); return err },
	} {
		require.ErrorIs(t, fn(), dp.ErrInvalidInput, name)
	}
}

func TestKnapsack_MatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for trial := 0; trial < 300; trial++ {
		n := rng.Intn(10)
		w, v := make([]int, n), make([]int, n)
		for i := range w {
			w[i], v[i] = rng.Intn(10), rng.Intn(20)-3
		}
		capacity := rng.Intn(25)

		want := 0
		for mask := 0; mask < 1<<n; mask++ {
			tw, tv := 0, 0
			for i := 0; i < n; i++ {
				if mask&(1<<i) != 0 {
					tw += w[i]
					tv += v[i]
				}
			}
			if tw <= capacity && tv > want {
				want = tv
			}
		}

		got, chosen, err := dp.Knapsack(w, v, capacity)
		require.NoError(t, err)
		require.Equal(t, want, got, "trial %d", trial)
		tw, tv := 0, 0
		for _, i := range chosen {
			tw += w[i]
			tv += v[i]
		}
		require.LessOrEqual(t, tw, capacity)
		require.Equal(t, got, tv, "chosen items add up to the reported value")
		require.True(t, slices.IsSorted(chosen))
	}
}

func TestMinCoins(t *testing.T) {
	n, used, ok, err := dp.MinCoins([]int{1, 5, 10, 25}, 63)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 6, n)
	require.Equal(t, []int{1, 1, 1, 10, 25, 25}, used)

	// Greedy fails here (4+1+1), DP finds 3+3.
	n, used, ok, err = dp.MinCoins([]int{1, 3, 4}, 6)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 2, n)
	require.Equal(t, []int{3, 3}, used)

	_, _, ok, err = dp.MinCoins([]int{2}, 3)
	require.NoError(t, err)
	require.False(t, ok)

	n, used, ok, err = dp.MinCoins(nil, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.Zero(t, n)
	require.Empty(t, used)

	_, _, _, err = dp.MinCoins([]int{0}, 3)
	require.ErrorIs(t, err, dp.ErrInvalidInput)
	_, _, _, err = dp.MinCoins([]int{1}, -3)
	require.ErrorIs(t, err, dp.ErrInvalidInput)
}

func TestCoinWays(t *testing.T) {
	w, err := dp.CoinWays([]int{1, 2, 5}, 5)
	require.NoError(t, err)
	require.Equal(t, uint64(4), w)

	w, err = dp.CoinWays([]int{1, 5, 10, 25, 50, 100}, 100)
	require.NoError(t, err)
	require.Equal(t, uint64(293), w)

	w, err = dp.CoinWays([]int{2, 2}, 4)
	require.NoError(t, err)
	require.Equal(t, uint64(1), w, "duplicate denominations count once")

	w, err = dp.CoinWays(nil, 0)
	require.NoError(t, err)
	require.Equal(t, uint64(1), w)

	_, err = dp.CoinWays([]int{-1}, 4)
	require.True(t, errors.Is(err, dp.ErrInvalidInput))
}

func isSubsequence[T comparable](sub, of []T) bool {
	i := 0
	for _, x := range of {
		if i < len(sub) && sub[i] == x {
			i++
		}
	}
	return i == len(sub)
}

func TestLCS(t *testing.T) {
	got := string(dp.LCS([]byte("ABCBDAB"), []byte("BDCABA")))
	require.Len(t, got, 4)
	require.True(t, isSubsequence([]byte(got), []byte("ABCBDAB")))
	require.True(t, isSubsequence([]byte(got), []byte("BDCABA")))

	require.Empty(t, dp.LCS([]int{}, []int{1, 2}))
	require.Equal(t, []string{"b", "d"}, dp.LCS([]string{"a", "b", "c", "d"}, []string{"b", "x", "d"}))
}

func TestEditDistance(t *testing.T) {
	require.Equal(t, 3, dp.Levenshtein("kitten", "sitting"))
	require.Equal(t, 0, dp.Levenshtein("same", "same"))
	require.Equal(t, 4, dp.Levenshtein("", "four"))
	require.Equal(t, 1, dp.Levenshtein("héllo", "hello"), "operates on runes, not bytes")

	d, ops := dp.EditDistance([]byte("kitten"), []byte("sitting"))
	require.Equal(t, 3, d)
	require.Equal(t, []dp.EditOp{dp.Substitute, dp.Keep, dp.Keep, dp.Keep, dp.Substitute, dp.Keep, dp.Insert}, ops)
	require.Equal(t, "substitute", dp.Substitute.String())
}

// applyScript replays an edit script and checks it turns a into b at the
// claimed cost.
func applyScript(t *testing.T, a, b []byte, ops []dp.EditOp) int {
	t.Helper()
	var out []byte
	cost, i, j := 0, 0, 0
	for _, op := range ops {
		switch op {
		case dp.Keep:
			require.Equal(t, a[i], b[j])
			out = append(out, a[i])
			i++
			j++
		case dp.Substitute:
			out = append(out, b[j])
			i++
			j++
			cost++
		case dp.Insert:
			out = append(out, b[j])
			j++
			cost++
		case dp.Delete:
			i++
			cost++
		}
	}
	require.Equal(t, len(a), i)
	require.Equal(t, string(b), string(out))
	return cost
}

func TestEditDistance_ScriptsAreValid(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	randStr := func() []byte {
		s := make([]byte, rng.Intn(9))
		for i := range s {
			s[i] = "abc"[rng.Intn(3)]
		}
		return s
	}
	for trial := 0; trial < 500; trial++ {
		a, b := randStr(), randStr()
		d, ops := dp.EditDistance(a, b)
		require.Equal(t, d, applyScript(t, a, b, ops), "%q -> %q", a, b)
		// LCS bounds: max(n,m) - lcs <= d <= n + m - 2*lcs.
		l := len(dp.LCS(a, b))
		require.GreaterOrEqual(t, d, max(len(a), len(b))-l)
		require.LessOrEqual(t, d, len(a)+len(b)-2*l)
	}
}

func TestLIS(t *testing.T) {
	xs := []int{10, 9, 2, 5, 3, 7, 101, 18}
	idx := dp.LIS(xs)
	require.Len(t, idx, 4)
	vals := make([]int, len(idx))
	for k, i := range idx {
		vals[k] = xs[i]
	}
	require.Equal(t, []int{2, 3, 7, 18}, vals, "smallest-valued longest run")

	require.Empty(t, dp.LIS([]int{}))
	require.Len(t, dp.LIS([]int{5, 5, 5}), 1, "strictly increasing")
	require.Len(t, dp.LIS([]string{"a", "c", "b", "d"}), 3)
}

func TestLIS_MatchesQuadratic(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for trial := 0; trial < 300; trial++ {
		xs := make([]int, rng.Intn(30))
		for i := range xs {
			xs[i] = rng.Intn(15)
		}
		want := 0
		length := make([]int, len(xs))
		for i := range xs {
			length[i] = 1
			for j := 0; j < i; j++ {
				if xs[j] < xs[i] {
					length[i] = max(length[i], length[j]+1)
				}
			}
			want = max(want, length[i])
		}
		idx := dp.LIS(xs)
		require.Len(t, idx, want)
		for k := 1; k < len(idx); k++ {
			require.Less(t, idx[k-1], idx[k])
			require.Less(t, xs[idx[k-1]], xs[idx[k]])
		}
	}
}

func TestMaxSubarray(t *testing.T) {
	sum, lo, hi := dp.MaxSubarray([]int{-2, 1, -3, 4, -1, 2, 1, -5, 4})
	require.Equal(t, 6, sum)
	require.Equal(t, 3, lo)
	require.Equal(t, 7, hi)

	sum, lo, hi = dp.MaxSubarray([]int{-3, -1, -2})
	require.Equal(t, -1, sum)
	require.Equal(t, []int{1, 2}, []int{lo, hi})

	fsum, lo, hi := dp.MaxSubarray([]float64{})
	require.Zero(t, fsum)
	require.Zero(t, lo)
	require.Zero(t, hi)
}

func TestMaxSubarray_MatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(4))
	for trial := 0; trial < 300; trial++ {
		xs := make([]int, 1+rng.Intn(20))
		for i := range xs {
			xs[i] = rng.Intn(21) - 10
		}
		want := xs[0]
		for i := range xs {
			s := 0
			for j := i; j < len(xs); j++ {
				s += xs[j]
				want = max(want, s)
			}
		}
		sum, lo, hi := dp.MaxSubarray(xs)
		require.Equal(t, want, sum)
		s := 0
		for _, x := range xs[lo:hi] {
			s += x
		}
		require.Equal(t, sum, s)
	}
}

func TestWeightedIntervals(t *testing.T) {
	iv := []dp.Interval[int]{
		{Start: 1, End: 4, Weight: 5},
		{Start: 3, End: 5, Weight: 1},
		{Start: 0, End: 6, Weight: 8},
		{Start: 4, End: 7, Weight: 4},
		{Start: 3, End: 9, Weight: 6},
		{Start: 5, End: 9, Weight: 3},
		{Start: 6, End: 10, Weight: 2},
		{Start: 8, End: 11, Weight: 4},
	}
	best, chosen, err := dp.WeightedIntervals(iv)
	require.NoError(t, err)
	require.Equal(t, 13, best)
	require.Equal(t, []int{0, 3, 7}, chosen, "touching intervals [1,4) and [4,7) are compatible")

	_, _, err = dp.WeightedIntervals([]dp.Interval[int]{{Start: 5, End: 1}})
	require.ErrorIs(t, err, dp.ErrInvalidInput)
}

func TestWeightedIntervals_MatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(5))
	for trial := 0; trial < 300; trial++ {
		n := rng.Intn(10)
		iv := make([]dp.Interval[int], n)
		for i := range iv {
			s := rng.Intn(15)
			iv[i] = dp.Interval[int]{Start: s, End: s + rng.Intn(6), Weight: rng.Intn(10)}
		}
		overlap := func(a, b dp.Interval[int]) bool { return a.Start < b.End && b.Start < a.End }
		want := 0
		for mask := 0; mask < 1<<n; mask++ {
			ok, tot := true, 0
			for i := 0; i < n && ok; i++ {
				if mask&(1<<i) == 0 {
					continue
				}
				tot += iv[i].Weight
				for j := i + 1; j < n; j++ {
					if mask&(1<<j) != 0 && overlap(iv[i], iv[j]) {
						ok = false
						break
					}
				}
			}
			if ok && tot > want {
				want = tot
			}
		}
		best, chosen, err := dp.WeightedIntervals(iv)
		require.NoError(t, err)
		require.Equal(t, want, best, "trial %d: %+v", trial, iv)
		tot := 0
		for a := range chosen {
			tot += iv[chosen[a]].Weight
			for b := a + 1; b < len(chosen); b++ {
				require.False(t, overlap(iv[chosen[a]], iv[chosen[b]]))
			}
		}
		require.Equal(t, best, tot)
	}
}
