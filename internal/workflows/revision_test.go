package workflows

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"

	"flightbooking/internal/domain"
)

// The order's view carries a revision so the browser can put answers that
// arrive out of order back in order. These tests check the rule it relies on:
// along the order's life, the revision never goes down, it goes up whenever
// anything the user sees changes, and it stays the same when nothing did.

// timeline records every view the outside world could have received, in the
// order the workflow produced them: query answers, update answers, the result.
type timeline struct {
	t     *testing.T
	views []domain.OrderView
	from  []string
}

func (tl *timeline) add(from string, v domain.OrderView) {
	tl.views = append(tl.views, v)
	tl.from = append(tl.from, from)
}

func (tl *timeline) query(env *testsuite.TestWorkflowEnvironment, at time.Duration) {
	env.RegisterDelayedCallback(func() { tl.add(fmt.Sprintf("query at %v", at), orderStatus(tl.t, env)) }, at)
}

func (tl *timeline) update(env *testsuite.TestWorkflowEnvironment, at time.Duration, name, id string, args ...any) {
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(name, id, &testsuite.TestUpdateCallback{
			OnReject: func(err error) { tl.t.Errorf("%s rejected: %v", id, err) },
			OnComplete: func(v any, err error) {
				require.NoError(tl.t, err)
				tl.add("update "+id, v.(domain.OrderView)) // recorded when the answer is sent
			},
		}, args...)
	}, at)
}

// sameContent: equal apart from the revision (and ServerNow, set by the API).
func sameContent(a, b domain.OrderView) bool {
	a.Revision, b.Revision = 0, 0
	a.ServerNow, b.ServerNow = time.Time{}, time.Time{}
	return fmt.Sprint(a) == fmt.Sprint(b)
}

func (tl *timeline) check() {
	tl.t.Helper()
	require.NotEmpty(tl.t, tl.views)
	require.Positive(tl.t, tl.views[0].Revision)
	for i := 1; i < len(tl.views); i++ {
		prev, cur := tl.views[i-1], tl.views[i]
		where := fmt.Sprintf("%s (%s, rev %d) after %s (%s, rev %d)", tl.from[i], cur.Status, cur.Revision, tl.from[i-1], prev.Status, prev.Revision)
		if sameContent(prev, cur) {
			require.Equal(tl.t, prev.Revision, cur.Revision, "nothing changed, so the same revision: %s", where)
		} else {
			require.Greater(tl.t, cur.Revision, prev.Revision, "a change gets a higher revision: %s", where)
		}
	}
}

// A whole booking: hold, change seats, pay, a slow charge (its notice is set
// by the payment goroutine, not by a handler or the main loop), confirmation.
func TestRevision_GoesUpWithEveryVisibleChange(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env, "ChargePayment")
	env.OnActivity(a.ValidatePayment, mock.Anything, mock.Anything).Return(nil).After(5 * time.Second)
	env.OnActivity(a.ChargePayment, mock.Anything, mock.Anything).Return(domain.ChargeResult{ChargeID: "ch_1"}, nil).After(25 * time.Second)
	tl := &timeline{t: t}
	tl.query(env, 500*time.Millisecond) // CREATED
	tl.update(env, time.Second, UpdateSeats, "s1", seatsReq("1A"))
	tl.query(env, 2*time.Second)
	tl.query(env, 3*time.Second) // nothing changed in between
	tl.update(env, 30*time.Second, UpdateSeats, "s2", seatsReq("1A", "2B"))
	tl.query(env, 31*time.Second)
	tl.update(env, time.Minute, SubmitPayment, "p1", payReq("12345"))
	tl.query(env, time.Minute+2*time.Second)  // validating
	tl.query(env, time.Minute+10*time.Second) // charging, no notice yet
	tl.query(env, time.Minute+25*time.Second) // the slow-charge notice
	env.ExecuteWorkflow(OrderWorkflow, orderInput())
	tl.add("result", finalOrder(t, env))

	tl.check()
	statuses := map[domain.OrderStatus]bool{}
	for _, v := range tl.views {
		statuses[v.Status] = true
	}
	require.True(t, statuses[domain.StatusCreated] && statuses[domain.StatusSeatsHeld] && statuses[domain.StatusPaying] && statuses[domain.StatusConfirmed])
	require.Equal(t, msgChargeSlowBooked, tl.views[len(tl.views)-2].Message, "the notice from the payment goroutine was seen")
}

// Repeating an update with the same ID is answered from the first result, with
// the revision it had then. That is lower than what the order shows now, so a
// browser that already shows the newer state keeps it.
func TestRevision_RepeatedAnswerHasTheOlderRevision(t *testing.T) {
	env := newOrderEnv()
	mockSeatsAndMoney(env)
	var first, second, repeat *updateResult
	var now domain.OrderView
	env.RegisterDelayedCallback(func() { first = sendUpdate(env, UpdateSeats, "k1", seatsReq("1A")) }, time.Second)
	env.RegisterDelayedCallback(func() { second = sendUpdate(env, UpdateSeats, "k2", seatsReq("2A")) }, 2*time.Second)
	env.RegisterDelayedCallback(func() {
		repeat = sendUpdate(env, UpdateSeats, "k1", seatsReq("1A"))
		now = orderStatus(t, env)
	}, 3*time.Second)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, time.Minute)
	env.ExecuteWorkflow(OrderWorkflow, orderInput())

	require.NoError(t, repeat.err)
	require.Equal(t, first.value.(domain.OrderView).Revision, repeat.value.(domain.OrderView).Revision, "the repeat is the first answer")
	require.Equal(t, []string{"2A"}, now.Legs[0].Seats, "the repeat did not run again")
	require.Equal(t, second.value.(domain.OrderView).Revision, now.Revision)
	require.Less(t, repeat.value.(domain.OrderView).Revision, now.Revision)
}
