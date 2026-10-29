# Sibyl

A small, principled multi-agent convergence framework built on
[Temporal](https://temporal.io) and Go.

Two cooperating agents — a **Researcher** and a **Critic** — iterate over a
question until the Critic approves the answer or `MaxRounds` is reached. The
loop itself is a Temporal Workflow (durable, replay-safe), and every LLM call
is a Temporal Activity (retried automatically on transient failures).

## Why this exists

The agent loop — *"call the model, run a tool, reason about the result, call
the model again"* — has the same shape as a long-running orchestration: many
steps, each can fail, each is expensive, and the whole thing must survive
crashes, restarts, and timeouts. Temporal is purpose-built for that shape.
Sibyl is a small reference implementation of an agent convergence pattern on
top of it.

## Project layout

```
sibyl/
├── agent/                    package agent — workflows, activities, types
│   ├── types.go              Question, Answer, Verdict, Round
│   ├── llm.go                CompleteFunc seam + Middleware + ScriptedLLM
│   ├── lift.go               bridge between weft Arrows and Temporal activities
│   ├── activities.go         Researcher and Critic — composed weft pipelines
│   ├── workflow.go           ConvergeWorkflow — the single-question convergence loop
│   ├── decompose.go          deterministic decompose + synthesize pipelines
│   ├── supervisor.go         SupervisorWorkflow — fan-out coordinator
│   ├── anthropic.go          Anthropic API client (CompleteFunc)
│   ├── claudecode.go         Local Claude Code CLI client (CompleteFunc)
│   └── *_test.go             unit tests (60 tests, in-process Temporal)
├── plan/                     package plan — a serializable DAG of named activities
│   ├── plan.go               Plan, Node, Options, Validate, Layers
│   └── workflow.go           Workflow (runs any Plan), Echo, Register, Submit
├── algo/                     algorithms for applications; dp and graph are stdlib-only
│   ├── dp/                   dynamic programming: Memo, Knapsack, MinCoins, CoinWays,
│   │                         LCS, EditDistance, LIS, MaxSubarray, WeightedIntervals
│   ├── graph/                Graph type + coloring: Greedy, WelshPowell, DSatur,
│   │                         Bipartite, Exact (branch and bound), Validate, Classes
│   └── activities/           the above as plan activities (ColorGraph, Knapsack, ...)
├── worker/
│   └── worker.go             Register() helper to wire Sibyl onto a Temporal worker
├── cmd/
│   ├── worker/main.go        runnable worker (-llm scripted | anthropic | claude-code)
│   ├── ask/main.go           submit a single ConvergeWorkflow
│   └── ask-supervisor/main.go  submit a SupervisorWorkflow (multi-agent fan-out)
├── go.mod / go.sum
├── Makefile
└── README.md
```

## Quick start

You need Go 1.24+ and the Temporal CLI (for the local dev server).

```bash
# 1. Resolve deps and run tests
go mod tidy
go test -race ./...

# 2. In one terminal, start the Temporal dev server
temporal server start-dev --db-filename temporal.db --ui-port 8080

# 3. In a second terminal, start the Sibyl worker
go run ./cmd/worker

# 4. In a third terminal, ask a question
go run ./cmd/ask -q "What is the capital of France?" -rounds 3

# Open http://localhost:8080 to watch the workflow execute live.
```

The bundled `cmd/worker` uses a **ScriptedLLM** by default — a deterministic,
in-memory "model" that returns canned responses. This lets you run the whole
stack end-to-end without API keys. To use a real LLM, pass `-llm`:

```bash
# Use the Anthropic API (requires ANTHROPIC_API_KEY)
go run ./cmd/worker -llm anthropic

# Use your local Claude Code CLI (uses your Pro/Max subscription auth)
go run ./cmd/worker -llm claude-code

# Default: scripted, no network, no auth
go run ./cmd/worker -llm scripted
```

## The CompleteFunc seam

The LLM boundary is a **function type**, not an interface:

```go
type CompleteFunc func(ctx context.Context, systemPrompt, userMessage string) (string, error)
```

A function type is the right tool for a single-method seam in Go: any
compatible method becomes a `CompleteFunc` via a method value, test doubles
can be plain closures, and middleware composes as ordinary function wrapping.

Three backends ship in the box:

| Type | Use it for | How |
|---|---|---|
| `ScriptedLLM` | unit tests / offline demos | canned responses, records calls |
| `AnthropicClient` | production / billed API | direct HTTP to `api.anthropic.com` |
| `ClaudeCodeClient` | running on your machine | shells out to `claude -p` |

Each exposes a `Complete` method that satisfies `CompleteFunc`:

```go
c, _ := agent.NewAnthropicClient(agent.AnthropicConfig{})
sibylworker.Register(w, c.Complete)   // method value -> CompleteFunc
```

### Middleware

Because `CompleteFunc` is a function type, wrapping it is trivial:

```go
func WithLogging(log *slog.Logger) agent.Middleware {
    return func(next agent.CompleteFunc) agent.CompleteFunc {
        return func(ctx context.Context, sys, user string) (string, error) {
            start := time.Now()
            out, err := next(ctx, sys, user)
            log.Info("llm call", "took", time.Since(start), "err", err)
            return out, err
        }
    }
}

complete := agent.Chain(rawClient.Complete, WithLogging(logger), WithRateLimit(...))
sibylworker.Register(w, complete)
```

## Composing arrows with weft

Sibyl uses [weft](https://github.com/vinodhalaharvi/weft) as its compositional
layer. Every step inside an activity — prompt building, LLM call, response
parsing — is a `weft.Arrow[A, B]`. The activity body is just `Pipe3` over
three of them:

```go
// agent/activities.go
researcher := weft.Pipe3(
    buildResearchRequest,        // weft.Arrow[ResearchInput, CompletionRequest]
    agent.CompleteAsArrow(c),    // weft.Arrow[CompletionRequest, string]
    weft.Pure(trimResponse),     // weft.Arrow[string, string]
)
```

Why this matters: as we move toward multi-agent systems, the unit of
composition is no longer the activity — it's the Arrow. You can add a
caching layer, swap parsers, or fan out to multiple LLMs in parallel
(`weft.Par`) without rewriting the activity surface. The activity wrapper
just dispatches to whichever arrow you've composed.

The `agent` package exposes two adapters (in `lift.go`):

| Adapter              | Direction              | Use it when                                  |
|----------------------|------------------------|----------------------------------------------|
| `CompleteAsArrow`    | `CompleteFunc` → Arrow | Lifting an LLM client into a weft pipeline   |
| `ArrowAsActivity`    | Arrow → activity func  | Registering a composed arrow with Temporal   |

The convergence loop itself remains a Temporal workflow (must be deterministic
for replay), but the work *inside* each round is now expressible in the
broader weft algebra. This is the seam you'd build a multi-agent supervisor
on top of.

## Multi-agent supervision

`SupervisorWorkflow` decomposes a question into subquestions, spawns a child
`ConvergeWorkflow` per subquestion in parallel, waits for all of them, and
synthesizes a final answer.

```
┌──────────────────────────────────────────────────────────────┐
│ SupervisorWorkflow                                           │
│                                                              │
│  1. Decompose activity        question -> []SubQuestion      │
│  2. for each SubQuestion:                                    │
│       ExecuteChildWorkflow(ConvergeWorkflow, ...)            │
│  3. Wait for all children (swallow individual failures)      │
│  4. Synthesize activity       []SubAnswer -> final string    │
└──────────────────────────────────────────────────────────────┘
         │                  │                  │
         ▼                  ▼                  ▼
   ConvergeWorkflow   ConvergeWorkflow   ConvergeWorkflow
   (subquestion 1)    (subquestion 2)    (subquestion N)
```

Run it:

```bash
make ask-supervisor Q="What is Go and how does it compare to Rust"
```

Or directly:

```bash
go run ./cmd/ask-supervisor -q "Postgres vs SQLite vs MySQL for a side project" -rounds 3
```

Each child workflow appears in the Web UI as a separate execution with a
deterministic ID (`<supervisor-id>-sub-<index>`), so you can drill into any
child's event history independently.

**Failure handling.** Individual child failures are recorded in the output
(`SubAnswer.Error`) but don't fail the supervisor. The supervisor only fails
if every child failed, or if decomposition or synthesis itself failed.

**Decomposer.** Sibyl ships a deterministic heuristic decomposer that splits
on `?`, `and`, `vs`, `versus`, `compared to`, `;`. It's pure code, no LLM call,
no flakiness. Swap it for an LLM-backed decomposer by replacing
`decomposeArrow` in `agent/decompose.go` — it's a single `weft.Arrow`.

**Synthesizer.** Same story: the default synthesizer concatenates child
answers with markdown headings. Replace `synthesizeArrow` for LLM-backed
summarization.

## How the convergence loop works

```
┌──────────────────────────────────────────────────────────┐
│ ConvergeWorkflow (deterministic Go code)                 │
│                                                          │
│   for round := 1; round <= MaxRounds; round++ {          │
│       candidate := ExecuteActivity(Research, ...)        │
│       verdict   := ExecuteActivity(Critique, candidate)  │
│       if verdict.Approved {                              │
│           return candidate                               │
│       }                                                  │
│       // carry feedback forward to the next round        │
│   }                                                      │
└──────────────────────────────────────────────────────────┘
```

Both `Research` and `Critique` are activities. Their results are recorded in
the workflow's event history, so on a worker crash the workflow resumes
without re-running them.

The Critic returns structured JSON:

```json
{"approved": true, "confidence": 0.92, "feedback": ""}
```

If the model returns malformed JSON, the activity returns a non-retryable
error (`InvalidLLMResponse`) — retrying won't help if it's a prompt/model
problem, and we want to fail fast.

## Plans: durable pipelines as data

Package `plan` is a DAG whose nodes name registered activities, and the one
workflow that runs any such DAG. It imports the Temporal SDK and nothing
else (no LLM clients, Slack, metrics or cgo), so a program that needs
durable, auditable pipelines and not agents can import it alone:

```go
import "github.com/vinodhalaharvi/sibyl/plan"

p := plan.Plan{
    Defaults: plan.Options{TaskQueue: "build"},
    Nodes: []plan.Node{
        {ID: "fetch", Activity: "Fetch", Args: []string{"bases/pi3"}},
        {ID: "make", Activity: "Assemble", Requires: []plan.NodeID{"fetch"},
            Options: plan.Options{Timeout: 10 * time.Minute, Heartbeat: 30 * time.Second}},
        {ID: "boot", Activity: "BootTest", Requires: []plan.NodeID{"make"},
            Options: plan.Options{TaskQueue: "lab", MaxAttempts: 1}},
    },
}

plan.Register(w)                     // Workflow and Echo; your activities are yours to register
run, err := plan.Submit(ctx, c, p, client.StartWorkflowOptions{
    ID:                       requestHash,   // the same work...
    WorkflowIDConflictPolicy: enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING, // ...runs once
    TaskQueue:                "build",
})
```

- **Options per node.** `TaskQueue` sends a node to the workers on that
  queue (a build host, a lab bench); `Timeout`, `Heartbeat`, `MaxAttempts`
  and `NonRetryable` set its retry policy. A node's options override the
  plan's `Defaults`, which override `plan.DefaultOptions` (3 minutes, 3
  attempts). `NonRetryable` is added to at each level, never replaced.
- **Outputs stay small.** Every input and output is kept in the workflow's
  history, so a node that makes something large stores it elsewhere and
  returns where it put it.
- The agent package's `Plan`, `PlanWorkflow`, `SubmitPlan`, `Echo` and
  friends are aliases of these, so existing callers keep working.

## Algorithms: dynamic programming and graph coloring

Package `algo` is a foundation for applications built on Sibyl. `algo/dp`
and `algo/graph` import only the standard library, so any program can use
them. They are pure and deterministic: ties are broken by documented rules,
never by map order. That makes them safe inside workflow code as well as in
activities.

**Dynamic programming** (`algo/dp`, generic over element and number types):

| Function | Solves | Time |
|---|---|---|
| `Memo` | memoizes any recurrence you write | per subproblem |
| `Knapsack` | 0/1 knapsack, returns chosen items | O(n·capacity) |
| `MinCoins`, `CoinWays` | fewest coins / number of ways to make an amount | O(coins·amount) |
| `LCS` | longest common subsequence | O(n·m) |
| `EditDistance`, `Levenshtein` | edit distance + a shortest edit script | O(n·m) |
| `LIS` | longest strictly increasing subsequence | O(n log n) |
| `MaxSubarray` | maximum-sum contiguous run (Kadane) | O(n) |
| `WeightedIntervals` | most valuable set of non-overlapping jobs | O(n log n) |

```go
fib := dp.Memo(func(rec func(int) int, n int) int {
    if n < 2 { return n }
    return rec(n-1) + rec(n-2)
})
best, items, _ := dp.Knapsack([]int{1, 3, 4, 5}, []int{1, 4, 5, 7}, 7) // 9, [1 2]
```

**Graph coloring** (`algo/graph`). An edge means "these two conflict", so
each color class is a batch of things that can happen together: jobs in
one time slot, exams in one period, plan nodes sharing one machine.
Finding the fewest colors is NP-hard, so the package offers a range of
algorithms:

| Algorithm | Guarantee |
|---|---|
| `Greedy(g, order)` | at most max-degree + 1 colors; quality depends on order |
| `WelshPowell(g)` | greedy by decreasing degree |
| `DSatur(g)` | best heuristic; optimal on bipartite graphs, cycles and wheels |
| `Bipartite(g)` | two colors, or proof that two are not enough, in linear time |
| `Exact(ctx, g)` | minimum coloring by branch and bound; honors ctx deadlines |

```go
g, _ := graph.FromEdges([][2]string{{"build", "test"}, {"build", "lint"}, {"deploy", "test"}}, "docs")
c, _ := graph.Exact(ctx, g)
c.NumColors() // 2
c.Classes()   // [[build deploy docs] [lint test]]
```

**As plan nodes** (`algo/activities`). `ColorGraph`, `Knapsack`,
`ScheduleIntervals` and `EditDistance` take a JSON request (the node's
first arg, or its single upstream output) and return a JSON result. The
bundled worker registers them, so a plan can name them directly:

```go
plan.Node{ID: "slots", Activity: "ColorGraph",
    Args: []string{`{"edges":[["build","test"],["build","lint"]],"algorithm":"exact","timeoutMs":2000}`}}
// -> {"algorithm":"exact","colors":{...},"numColors":2,"classes":[["build"],["lint","test"]],"optimal":true}
```

A malformed request fails with the non-retryable `InvalidInput` error type.
`exact` with `timeoutMs` falls back to DSatur (`"optimal": false`) rather
than failing when the search runs long.

## Testing strategy

Temporal ships an in-process test environment (`testsuite.WorkflowTestSuite`)
that runs workflows and activities without a real server. All Sibyl tests use
it — no Docker, no network, no API keys:

```bash
go test -race -count=1 ./...
```

The `ScriptedLLM` test double lets each test specify the exact sequence of
LLM responses the workflow will see. Tests cover:

- happy path: converges on round 1
- revision path: converges on round 2 after critic feedback
- max-rounds path: terminates with `Converged: false`
- input validation: empty question, zero MaxRounds
- non-retryable errors: malformed critic JSON fails fast (one call, not five)
- the LLM-call parsing logic in each activity

## Production notes

- **Real LLM client.** Implement `LLMClient` against your provider. Keep
  retries inside the provider client minimal; let Temporal's activity retry
  policy handle it.
- **Cost control.** Set `MaxRounds` conservatively. Every round is two LLM
  calls. The Temporal Web UI shows exactly how many calls have happened so far.
- **Long human-in-the-loop.** Add a signal handler (`workflow.GetSignalChannel`)
  to inject human guidance mid-loop. The workflow can block on a signal for
  hours or days without consuming worker resources.
- **Multi-agent fan-out.** For more than two agents, spawn child workflows
  with `workflow.ExecuteChildWorkflow` — each child has its own event history
  and can crash/recover independently.

## Naming

A Sibyl, in Greek myth, was an oracle who deliberated before speaking. That's
what a convergence loop is: a structured deliberation before an answer is
returned. The library name is intentionally lowercase: `sibyl`.

## License

MIT (or your choice — edit before publishing).
