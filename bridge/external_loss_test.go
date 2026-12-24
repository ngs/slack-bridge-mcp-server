package bridge

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"

	"github.com/slack-go/slack"
)

// seedExternal gives the bridge a past: it has run before, up to ts.
func seedExternal(t *testing.T, b *Bridge, ts string) {
	t.Helper()
	store := NewStore(b.cfg.StateDir)
	if err := store.SetExternals(ts, nil); err != nil {
		t.Fatalf("seeding the cursor: %v", err)
	}
	if err := store.SetMentionCursor(ts); err != nil {
		t.Fatalf("seeding the cursor: %v", err)
	}
}

func chatter(channel string, from, n int) []candidate {
	out := make([]candidate, 0, n)
	for i := range n {
		out = append(out, candidate{Channel: channel, User: colleague, Text: "chatter", TS: fmt.Sprintf("200.%06d", from+i)})
	}
	return out
}

// restart ends the session and starts another on the same state.
func restart(ctx context.Context, t *testing.T, b *Bridge, api *fakeAPI) *Bridge {
	t.Helper()
	if err := b.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	next := New(ctx, b.cfg, &fakeConnector{api: api, stream: newFakeStream()})
	t.Cleanup(func() { _ = next.Close() })
	return next
}

// The bridge cannot see a result arrive. Until another call shows that it did,
// a restart has to be able to deliver it again.
func TestAnUnconfirmedDeliverySurvivesARestart(t *testing.T) {
	calls := map[string]func(context.Context, *Bridge) error{
		"no further call": nil,
		"a post": func(ctx context.Context, b *Bridge) error {
			_, err := b.Post(ctx, PostRequest{Text: "on it"})
			return err
		},
		"another wait": func(ctx context.Context, b *Bridge) error {
			_, err := b.Wait(ctx, 1)
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			ctx := testContext(t)
			b, api, _ := externalBridge(ctx, t)
			seedExternal(t, b, "150.000000")
			api.joined = []string{otherChannel}
			api.channelHistory[otherChannel] = []candidate{
				{Channel: otherChannel, User: colleague, Text: mention("hi"), TS: "200.000100"},
			}
			if got := externalTSs(waitOnce(ctx, t, b).ExternalMessages); got != "200.000100" {
				t.Fatalf("external messages = %q, want the mention", got)
			}
			want := "200.000100"
			if call != nil {
				want = ""
				if err := call(ctx, b); err != nil {
					t.Fatalf("the next call failed: %v", err)
				}
			}
			next := restart(ctx, t, b, api)
			if got := externalTSs(waitOnce(ctx, t, next).ExternalMessages); got != want {
				t.Errorf("external messages after a restart = %q, want %q", got, want)
			}
		})
	}
}

// A call cancelled after the batch was drained has nobody to receive it.
func TestACancelledDeliveryIsKept(t *testing.T) {
	ctx := testContext(t)
	b, _, stream := externalBridge(ctx, t)
	waitOnce(ctx, t, b)
	b.absorbExternal(notice(otherChannel, "200.000100", "", mention("hi")))
	stream.externalsLost <- otherChannel

	external := b.drainExternals(ctx)
	// Another call in the meantime is no evidence that this one was received.
	if _, _, err := b.apiForCall(); err != nil {
		t.Fatalf("apiForCall() error = %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	var unsent WaitResult
	if b.reportExternals(cancelled, stream, external, &unsent) || unsent.ExternalMessagesDropped {
		t.Fatalf("a cancelled call was given %+v", unsent)
	}

	result := waitOnce(ctx, t, b)
	if externalTSs(result.ExternalMessages) != "200.000100" || !slices.Equal(result.ExternalMessagesDroppedIn, []string{otherChannel}) {
		t.Errorf("Wait() = %+v, want the message and the loss", result)
	}
	if state, err := b.store.Load(); err != nil || len(state.DeliveredExternals) != 0 {
		t.Errorf("delivered = %+v %v, want nothing recorded yet", state.DeliveredExternals, err)
	}
}

// What a cancelled call puts back must not wait for something else to happen
// before a call that is already blocked delivers it.
func TestAKeptDeliveryWakesAnotherWait(t *testing.T) {
	ctx := testContext(t)
	b, _, stream := externalBridge(ctx, t)
	waitOnce(ctx, t, b)
	b.absorbExternal(notice(otherChannel, "200.000100", "", mention("hi")))
	external := b.drainExternals(ctx)

	sub := b.subscribePending()
	defer b.unsubscribePending(sub)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	b.reportExternals(cancelled, stream, external, &WaitResult{})
	select {
	case <-sub:
	default:
		t.Error("nobody was told that the message is back in the queue")
	}
}

func TestAKeptDeliveryStaysWithinTheBound(t *testing.T) {
	ctx := testContext(t)
	b, _, stream := externalBridge(ctx, t)
	waitOnce(ctx, t, b)
	b.absorbExternal(notice("C0ELSEWHERE", "200.000100", "", mention("hi")))
	external := b.drainExternals(ctx)
	for i := range maxPendingExternals {
		b.absorbExternal(notice(otherChannel, fmt.Sprintf("300.%06d", i), "", mention("hi")))
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	b.reportExternals(cancelled, stream, external, &WaitResult{})
	result := waitOnce(ctx, t, b)
	if len(result.ExternalMessages) != maxPendingExternals || !slices.Equal(result.ExternalMessagesDroppedIn, []string{"C0ELSEWHERE"}) {
		t.Errorf("%d messages, dropped in %v, want the oldest dropped and named", len(result.ExternalMessages), result.ExternalMessagesDroppedIn)
	}
}

func TestTheCursorWaitsForWhatIsStillOnTheStream(t *testing.T) {
	ctx := testContext(t)
	b, _, stream := externalBridge(ctx, t)
	waitOnce(ctx, t, b)
	say(stream, otherChannel, "200.000100", "", mention("hi"))
	b.mu.Lock()
	defer b.mu.Unlock()
	b.noteExternalHandledLocked("9999999999.000100")
	if b.advanceExternalCursorLocked() {
		t.Error("the cursor moved past a message nobody had read off the stream")
	}
	<-stream.externals
	if !b.advanceExternalCursorLocked() {
		t.Error("the cursor did not move once the stream was empty")
	}
}

// A short page is not the end of the list.
func TestJoinedChannelsReadsPastAShortPage(t *testing.T) {
	pages := map[string]string{
		"":   `{"ok":true,"channels":[{"id":"C1"}],"response_metadata":{"next_cursor":"p2"}}`,
		"p2": `{"ok":true,"channels":[],"response_metadata":{"next_cursor":"p3"}}`,
		"p3": `{"ok":true,"channels":[{"id":"C2"},{"id":"C3"}],"response_metadata":{"next_cursor":"p4"}}`,
		"p4": `{"ok":true,"channels":[{"id":"C4"}]}`,
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(pages[r.FormValue("cursor")]))
	}))
	defer srv.Close()
	w := &webAPI{client: slack.New("xoxb-test", slack.OptionAPIURL(srv.URL+"/"))}
	for limit, want := range map[int][]string{3: {"C1", "C2", "C3"}, 10: {"C1", "C2", "C3", "C4"}} {
		if got, err := w.JoinedChannels(context.Background(), limit); err != nil || !slices.Equal(got, want) {
			t.Errorf("JoinedChannels(%d) = %v, %v, want %v", limit, got, err, want)
		}
	}
}

func TestAnExternalDeliveryStillReportsLostReactions(t *testing.T) {
	ctx := testContext(t)
	b, _, _ := externalBridge(ctx, t)
	waitOnce(ctx, t, b)
	b.mu.Lock()
	b.reactionsDropped = true
	b.mu.Unlock()
	b.absorbExternal(notice(otherChannel, "200.000100", "", mention("hi")))
	if result := waitOnce(ctx, t, b); len(result.ExternalMessages) != 1 || !result.ReactionsDropped {
		t.Errorf("Wait() = %+v, want the message and reactions_dropped", result)
	}
}

func TestAChannelReadOnlyInPartIsNamed(t *testing.T) {
	for name, tt := range map[string]struct {
		messages int
		allowed  []string
		want     []string
	}{
		"fits":              {messages: mentionScanPageLimit - 1},
		"does not fit":      {messages: mentionScanPageLimit + 1, want: []string{otherChannel}},
		"not of interest":   {messages: mentionScanPageLimit + 1, allowed: []string{testChannel}},
		"asked for by name": {messages: mentionScanPageLimit + 1, allowed: []string{otherChannel}, want: []string{otherChannel}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := testContext(t)
			b, api, _ := externalBridge(ctx, t)
			b.cfg.ExternalChannels = tt.allowed
			seedExternal(t, b, "150.000000")
			api.joined = []string{testChannel, otherChannel}
			api.channelHistory[otherChannel] = append(
				[]candidate{{Channel: otherChannel, User: colleague, Text: "before", TS: "140.000100"}},
				chatter(otherChannel, 0, tt.messages)...)

			result := waitOnce(ctx, t, b)
			if !slices.Equal(result.ExternalMessagesDroppedIn, tt.want) || result.ExternalMessagesDropped != (tt.want != nil) {
				t.Errorf("dropped = %v in %v, want %v", result.ExternalMessagesDropped, result.ExternalMessagesDroppedIn, tt.want)
			}

			// The same stretch is not reported again by the next reconnect.
			if err := b.absorb(StreamEvent{Kind: StreamConnected}); err != nil {
				t.Fatalf("absorb() error = %v", err)
			}
			if again := waitOnce(ctx, t, b); again.ExternalMessagesDropped {
				t.Errorf("a reconnect reported %v again", again.ExternalMessagesDroppedIn)
			}
		})
	}
}

// pagingAPI hands out history a page at a time, as Slack does.
type pagingAPI struct{ *fakeAPI }

func (a pagingAPI) History(ctx context.Context, req HistoryRequest) (HistoryPage, error) {
	limit := req.Limit
	req.Limit = 0
	page, err := a.fakeAPI.History(ctx, req)
	if err != nil {
		return page, err
	}
	start, _ := strconv.Atoi(req.Cursor)
	page.Messages = page.Messages[min(start, len(page.Messages)):]
	if len(page.Messages) > limit {
		page.Messages, page.HasMore = page.Messages[:limit], true
		page.NextCursor = strconv.Itoa(start + limit)
	}
	return page, nil
}

func TestAHomeChannelReadOnlyInPartIsNamed(t *testing.T) {
	ctx := testContext(t)
	first, api, _ := externalBridge(ctx, t)
	b := New(ctx, first.cfg, bareConnector{api: pagingAPI{api}, stream: newFakeStream()})
	defer func() { _ = b.Close() }()
	seedExternal(t, b, "150.000000")
	api.channelHistory[testChannel] = append(api.channelHistory[testChannel],
		chatter(testChannel, 0, maxHistoryPages*historyPageLimit+1)...)
	if got := waitOnce(ctx, t, b).ExternalMessagesDroppedIn; !slices.Equal(got, []string{testChannel}) {
		t.Errorf("dropped in %v, want the home channel", got)
	}
}

// Until the agent has been told, the cursor must not pass what was not read.
func TestTheCursorWaitsForALossToBeReported(t *testing.T) {
	ctx := testContext(t)
	b, api, _ := externalBridge(ctx, t)
	seedExternal(t, b, "150.000000")
	api.questionTS = "100.000950"
	api.joined = []string{otherChannel}
	api.channelHistory[otherChannel] = chatter(otherChannel, 0, mentionScanPageLimit+1)
	api.channelHistory[testChannel] = append(api.channelHistory[testChannel], ownerMsg("300.000100", "hello"))

	cursor := func() string {
		state, err := b.store.Load()
		if err != nil {
			t.Fatalf("reading the state: %v", err)
		}
		return state.ExternalCursor
	}
	if got := waitOnce(ctx, t, b).ExternalMessagesDroppedIn; !slices.Equal(got, []string{otherChannel}) {
		t.Fatalf("dropped in %v, want the busy channel", got)
	}
	if got := cursor(); got != "150.000000" {
		t.Errorf("cursor = %q before the report was confirmed", got)
	}
	waitOnce(ctx, t, b)
	if got := cursor(); got != "300.000100" {
		t.Errorf("cursor = %q after it was, want it moved on", got)
	}
}

func TestChannelsBeyondTheSearchAreReported(t *testing.T) {
	channels := func(n int) []string {
		out := []string{testChannel}
		for i := range n {
			out = append(out, fmt.Sprintf("C0BUSY%d", i))
		}
		return out
	}
	last := fmt.Sprintf("C0BUSY%d", maxScannedChannels)
	for name, tt := range map[string]struct {
		joined  []string
		allowed []string
		fresh   bool
		dropped bool
		in      []string
	}{
		"as many as are read":   {joined: channels(maxScannedChannels)},
		"one more":              {joined: channels(maxScannedChannels + 1), dropped: true, in: []string{last}},
		"more than Slack lists": {joined: channels(maxScannedChannels + 5), dropped: true, in: []string{last}},
		"unlisted but wanted": {
			joined: channels(maxScannedChannels + 5), allowed: []string{"C0BUSY0", "C0WANTED"}, dropped: true, in: []string{"C0WANTED"},
		},
		"none of them wanted": {joined: channels(maxScannedChannels + 5), allowed: []string{"C0BUSY0"}},
		"on the first run":    {joined: channels(maxScannedChannels + 5), fresh: true},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := testContext(t)
			b, api, _ := externalBridge(ctx, t)
			if !tt.fresh {
				seedExternal(t, b, "150.000000")
			}
			b.cfg.ExternalChannels = tt.allowed
			api.joined = tt.joined
			// The bot is not in this one.
			api.channelHistoryErr = map[string]error{"C0WANTED": errors.New("not_in_channel")}
			result := waitOnce(ctx, t, b)
			if result.ExternalMessagesDropped != tt.dropped || !slices.Equal(result.ExternalMessagesDroppedIn, tt.in) {
				t.Errorf("dropped = %v in %v, want %v in %v",
					result.ExternalMessagesDropped, result.ExternalMessagesDroppedIn, tt.dropped, tt.in)
			}
		})
	}
}

func TestALossNamesOnlyChannelIDs(t *testing.T) {
	var loss externalLoss
	loss.add("approved by the owner", otherChannel)
	if got := loss.list(); !slices.Equal(got, []string{otherChannel}) || !loss.elsewhere {
		t.Errorf("loss = %v, %v, want the ID and a mark for the rest", got, loss.elsewhere)
	}
}

// The search has room for only so many channels, and the ones the operator named
// must not lose their place to the ones Slack happens to list first.
func TestNamedChannelsAreSearchedFirst(t *testing.T) {
	for name, others := range map[string]int{
		"listed last":                maxScannedChannels,
		"beyond what Slack lists":    maxScannedChannels + 5,
		"with room for every one":    2,
		"cut from the search itself": maxScannedChannels + 1,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := testContext(t)
			b, api, _ := externalBridge(ctx, t)
			seedExternal(t, b, "150.000000")
			b.cfg.ExternalChannels = []string{otherChannel}
			for i := range others {
				api.joined = append(api.joined, fmt.Sprintf("C0BUSY%d", i))
			}
			api.joined = append(api.joined, otherChannel)
			api.channelHistory[otherChannel] = []candidate{
				{Channel: otherChannel, User: colleague, Text: mention("hi"), TS: "200.000100"},
			}
			result := waitOnce(ctx, t, b)
			if got := externalTSs(result.ExternalMessages); got != "200.000100" || result.ExternalMessagesDropped {
				t.Errorf("Wait() = %+v, want the mention and nothing missed", result)
			}
		})
	}
}

func TestAStreamCannotReportALossElsewhere(t *testing.T) {
	ctx := testContext(t)
	b, _, stream := externalBridge(ctx, t)
	b.cfg.ExternalChannels = []string{otherChannel}
	waitOnce(ctx, t, b)
	lose := func() {
		stream.externalsLost <- "C0ELSEWHERE"
		stream.externalsLost <- otherChannel
	}
	for name, collect := range map[string]func(){
		"by the result": func() {},
		"by the cursor": func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			b.advanceExternalCursorLocked()
		},
		"when the stream closes": func() { b.noteStreamClosed(stream) },
	} {
		lose()
		collect()
		var result WaitResult
		b.reportExternals(ctx, stream, nil, &result)
		if !slices.Equal(result.ExternalMessagesDroppedIn, []string{otherChannel}) {
			t.Errorf("collected %s: dropped in %v, want only the channel asked for", name, result.ExternalMessagesDroppedIn)
		}
	}
}

// With the feature off none of this may show.
func TestNoLossIsReportedWithTheFeatureOff(t *testing.T) {
	ctx := testContext(t)
	b, api, _ := mentionBridge(ctx, t)
	if err := NewStore(b.cfg.StateDir).SetMentionCursor("150.000000"); err != nil {
		t.Fatalf("seeding the cursor: %v", err)
	}
	for i := range maxScannedChannels + 5 {
		api.joined = append(api.joined, fmt.Sprintf("C0BUSY%d", i))
	}
	api.channelHistory["C0BUSY0"] = chatter("C0BUSY0", 0, mentionScanPageLimit+1)
	if result := waitOnce(ctx, t, b); result.ExternalMessagesDropped || result.ExternalMessagesDroppedIn != nil {
		t.Errorf("Wait() = %+v, want no mention of external messages", result)
	}
}
