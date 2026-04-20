# Temporal Go Sandbox

Runnable Temporal workflow examples in Go, going from the simplest shape to the most composed:

| Example         | Concepts shown                                                                         |
| --------------- | -------------------------------------------------------------------------------------- |
| `OnboardingWorkflow` | **Sequential** — 4 activities in a row, each with automatic retries               |
| `TripWorkflow`       | Sequential + **parallel fan-out**, **retry on transient errors**, **signal**, **query**, **timer** |
| `CheckoutWorkflow`   | **Parent + child workflow** composition (own history, own retry policy per side) |

## Prerequisites

- Go 1.24+
- [Temporal CLI](https://github.com/temporalio/cli):

  ```bash
  curl -sSf https://temporal.download/cli.sh | sh
  ```

## Run it

You need three terminals.

**T1 — dev server** (Temporal's in-memory server, plus web UI):

```bash
temporal server start-dev --ui-port 8233
```

**T2 — worker** (polls the task queue, runs workflow + activity code):

```bash
go run ./cmd/worker
```

**T3 — pick an example and fire it off**:

```bash
go run ./cmd/onboarding         # pure sequential
go run ./cmd/trip               # full feature tour
go run ./cmd/checkout           # parent + child
```

Web UI: **http://localhost:8233**. Open your workflow and watch its **Event History** — every scheduled activity, every retry attempt, every timer and signal is recorded. This is the single best thing about Temporal.

## Tests

```bash
go test ./...
```

Uses `go.temporal.io/sdk/testsuite`. Activities are mocked, timers are auto-fast-forwarded — no Temporal server needed.

## What each workflow shows

### `OnboardingWorkflow` — pure sequential

`CreateAccount → SendWelcome → ProvisionDashboard → MarkOnboarded`. Each step retries up to 3× on failure. The file `onboarding.go` is the smallest meaningful Temporal example — read this first.

### `TripWorkflow` — the feature tour

- `BookFlight` occasionally fails on the first attempt → you watch retries happen.
- `BookHotel` and `SendSMS` run **in parallel** by launching both futures and then calling `.Get()` on each.
- A 60-second `workflow.NewTimer` is raced against a **`cancel` signal** via `workflow.NewSelector` — whichever fires first wins.
- A `status` **query** exposes the current `TripResult` to the outside world while the workflow is mid-flight.

Try it:

```bash
# T3a
go run ./cmd/trip user-123
# prints: id = trip-user-123-<timestamp>

# T3b — query while the 60s hold is running
temporal workflow query --workflow-id <id> --type status

# T3c — cancel it before the timer fires
go run ./cmd/trip-cancel <id> "changed my mind"
```

### `CheckoutWorkflow` — parent + child

`CheckoutWorkflow` validates the cart, then starts `PaymentWorkflow` as a **child workflow** (separate workflow id `payment-<order>`, its own event history, its own retry policy), then sends the receipt when the child returns. Demonstrates when to pull a logical sub-operation into its own workflow for isolation — in real life this is useful when the child might outlive the parent, when it needs different retry/timeout semantics, or when its history would blow up the parent's.

## Layout

```
.
├── common.go              shared constants (TaskQueue)
├── onboarding.go          OnboardingWorkflow + its activities
├── trip.go                TripWorkflow + its activities
├── checkout.go            CheckoutWorkflow (parent) + PaymentWorkflow (child) + activities
├── *_test.go              testsuite-based unit tests
└── cmd/
    ├── worker/            worker process — registers every workflow + activity
    ├── onboarding/        starts OnboardingWorkflow
    ├── trip/              starts TripWorkflow
    ├── trip-cancel/       sends the cancel signal to a running TripWorkflow
    └── checkout/          starts CheckoutWorkflow
```

All workflows share one task queue (`demo-task-queue`) — fine for a sandbox, but in production you'd typically partition by workload profile.
