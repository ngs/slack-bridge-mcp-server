package bridge

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack/socketmode"
)

// externalBridge is mentionBridge with other people's messages turned on.
func externalBridge(ctx context.Context, t *testing.T) (*Bridge, *fakeAPI, *fakeStream) {
	t.Helper()
	b, api, stream := mentionBridge(ctx, t)
	b.cfg.ExternalMessages = true
	return b, api, stream
}

// notice is what the socket makes of a colleague's message.
func notice(channel, ts, threadTS, text string) ExternalMessage {
	m := ExternalMessage{
		Trust: TrustExternal, Kind: ExternalThreadReply, TS: ts, ThreadTS: threadTS, Channel: channel, User: colleague,
	}
	if mentionsUser(text, testBotUser) {
		m.Kind = ExternalMention
	}
	return m
}

// say puts a colleague's message on the live stream.
func say(stream *fakeStream, channel, ts, threadTS, text string) {
	stream.externals <- notice(channel, ts, threadTS, text)
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return ctx
}

// externalTSs names a batch by the messages it points to.
func externalTSs(msgs []ExternalMessage) string {
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, m.TS)
	}
	return strings.Join(out, "|")
}

func TestExternalMessagesAreNotDeliveredByDefault(t *testing.T) {
	ctx := testContext(t)
	b, api, stream := mentionBridge(ctx, t)

	if _, err := b.Post(ctx, PostRequest{Text: "hello", Channel: otherChannel}); err != nil {
		t.Fatalf("Post() error = %v", err)
	}
	say(stream, otherChannel, "200.000100", "", mention("hi"))
	say(stream, otherChannel, "200.000200", api.postTS, "a reply")

	result := waitOnce(ctx, t, b)
	if !result.TimedOut || len(result.ExternalMessages) != 0 {
		t.Fatalf("Wait() = %+v, want nothing with the feature off", result)
	}
	state, err := b.store.Load()
	if err != nil || len(state.PostedThreads) != 0 || state.ExternalCursor != "" {
		t.Errorf("state = %+v %v, want nothing recorded with the feature off", state, err)
	}
}

func TestAnExternalMentionEndsAWaitApartFromTheOwnersMessages(t *testing.T) {
	ctx := testContext(t)
	b, api, stream := externalBridge(ctx, t)
	b.cfg.AutoAckDisabled = false
	b.cfg.IndicatorDisabled = false

	go func() {
		time.Sleep(20 * time.Millisecond)
		say(stream, otherChannel, "200.000100", "", mention("can you look?"))
	}()
	start := time.Now()
	result, err := b.Wait(ctx, 30*time.Second)
	if err != nil {
		t.Fatalf("Wait() error = %v", err)
	}
	if time.Since(start) > 10*time.Second || result.TimedOut {
		t.Fatal("the mention did not end the wait")
	}
	if result.Messages == nil || len(result.Messages) != 0 {
		t.Errorf("messages = %v, want an empty array", result.Messages)
	}
	if len(result.ExternalMessages) != 1 {
		t.Fatalf("external messages = %+v, want one", result.ExternalMessages)
	}
	m := result.ExternalMessages[0]
	if m.Kind != ExternalMention || m.User != colleague || m.Trust != TrustExternal ||
		m.Channel != otherChannel {
		t.Errorf("external message = %+v", m)
	}

	time.Sleep(50 * time.Millisecond)
	api.mu.Lock()
	receipts := len(api.reactions)
	api.mu.Unlock()
	if receipts != 0 {
		t.Errorf("%d receipt reactions, want none on somebody else's message", receipts)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.indicator != nil {
		t.Error("somebody else's message started the progress indicator")
	}
	if b.threads[threadKey{otherChannel, "200.000100"}] {
		t.Error("somebody else's mention opened an owner conversation")
	}
}

func TestExternalRepliesAreDeliveredOnlyInThreadsTheBotPostedIn(t *testing.T) {
	ctx := testContext(t)
	b, api, stream := externalBridge(ctx, t)

	// On the surface, which makes the post itself the thread; and in a thread.
	if _, err := b.Post(ctx, PostRequest{Text: "hello", Channel: otherChannel}); err != nil {
		t.Fatalf("Post() error = %v", err)
	}
	if _, err := b.Post(ctx, PostRequest{Text: "hello", Channel: otherChannel, ThreadTS: "150.000100"}); err != nil {
		t.Fatalf("Post() error = %v", err)
	}

	say(stream, otherChannel, "200.000100", api.postTS, "under the post")
	say(stream, otherChannel, "200.000200", "150.000100", "in the thread")
	say(stream, otherChannel, "200.000300", "160.000100", "another thread")
	say(stream, otherChannel, "200.000400", "", "surface chatter")
	say(stream, testChannel, "200.000500", "150.000100", "same ts, another channel")
	say(stream, otherChannel, "150.000100", "150.000100", "the parent")

	result := waitOnce(ctx, t, b)
	if got, want := externalTSs(result.ExternalMessages), "200.000100|200.000200"; got != want {
		t.Fatalf("external messages = %q, want %q", got, want)
	}
	for _, m := range result.ExternalMessages {
		if m.Kind != ExternalThreadReply {
			t.Errorf("kind = %q, want %q", m.Kind, ExternalThreadReply)
		}
	}
}

func TestPostedThreadsSurviveARestart(t *testing.T) {
	ctx := testContext(t)
	b, _, _ := externalBridge(ctx, t)
	if _, err := b.Post(ctx, PostRequest{Text: "hello", Channel: otherChannel, ThreadTS: "150.000100"}); err != nil {
		t.Fatalf("Post() error = %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	stream := newFakeStream()
	next := New(ctx, b.cfg, &fakeConnector{api: &fakeAPI{botUserID: testBotUser}, stream: stream})
	defer func() { _ = next.Close() }()
	say(stream, otherChannel, "200.000100", "150.000100", "still there?")
	if got := externalTSs(waitOnce(ctx, t, next).ExternalMessages); got != "200.000100" {
		t.Errorf("external messages = %q, want the reply in the remembered thread", got)
	}
}

func TestAnExternalMessageIsDeliveredOnce(t *testing.T) {
	ctx := testContext(t)
	b, _, stream := externalBridge(ctx, t)

	say(stream, otherChannel, "200.000100", "", mention("once"))
	say(stream, otherChannel, "200.000100", "", mention("once"))
	if got := waitOnce(ctx, t, b).ExternalMessages; len(got) != 1 {
		t.Fatalf("external messages = %+v, want one", got)
	}
	say(stream, otherChannel, "200.000100", "", mention("once"))
	if got := waitOnce(ctx, t, b).ExternalMessages; len(got) != 0 {
		t.Errorf("external messages = %+v, want nothing the second time", got)
	}
}

func TestAQuestionIsNotInterruptedByAnExternalMessage(t *testing.T) {
	ctx := testContext(t)
	b, api, stream := externalBridge(ctx, t)
	api.questionTS = "100.000950"

	say(stream, otherChannel, "200.000100", "", mention("me too"))
	// Queued already, too, as a concurrent wait would leave it.
	if err := func() error { b.mu.Lock(); defer b.mu.Unlock(); return b.ensure() }(); err != nil {
		t.Fatalf("connecting: %v", err)
	}
	time.AfterFunc(20*time.Millisecond, func() {
		b.absorbExternal(notice(otherChannel, "200.000200", "", mention("and me")))
	})

	result, err := b.Ask(ctx, AskRequest{Question: "Ship?", Options: []string{"yes", "no"}, Timeout: 100 * time.Millisecond})
	if err != nil {
		t.Fatalf("Ask() error = %v", err)
	}
	if !result.TimedOut || result.Interrupted || len(result.Messages) != 0 {
		t.Fatalf("Ask() = %+v, want an undisturbed timeout", result)
	}

	// Both are waiting for the next slack_wait, and so are replies to the
	// question, which the bot posted.
	say(stream, testChannel, "200.000300", "100.000950", "yes from me")
	want := "200.000100|200.000200|200.000300"
	if got := externalTSs(waitOnce(ctx, t, b).ExternalMessages); got != want {
		t.Errorf("external messages = %q, want %q", got, want)
	}
}

func TestTheExternalQueueIsBoundedAndSaysSo(t *testing.T) {
	ctx := testContext(t)
	b, _, stream := externalBridge(ctx, t)
	waitOnce(ctx, t, b)

	for i := 0; i < maxPendingExternals+1; i++ {
		b.absorbExternal(notice(otherChannel, fmt.Sprintf("200.%06d", i), "", mention("x")))
	}
	result := waitOnce(ctx, t, b)
	if len(result.ExternalMessages) != maxPendingExternals || result.ExternalMessages[0].TS != "200.000001" {
		t.Errorf("got %d messages, want the newest %d", len(result.ExternalMessages), maxPendingExternals)
	}
	if !result.ExternalMessagesDropped || !slices.Equal(result.ExternalMessagesDroppedIn, []string{otherChannel}) {
		t.Error("the loss was not reported")
	}
	if result := waitOnce(ctx, t, b); result.ExternalMessagesDropped {
		t.Error("the loss was reported twice")
	}

	// A loss on the socket is reported even with nothing else to deliver.
	stream.externalsLost <- "C0ELSEWHERE"
	if result := waitOnce(ctx, t, b); !result.TimedOut || !result.ExternalMessagesDropped ||
		!slices.Equal(result.ExternalMessagesDroppedIn, []string{"C0ELSEWHERE"}) {
		t.Errorf("Wait() = %+v, want a timeout that reports the loss", result)
	}
}

func TestPostedThreadsAreBounded(t *testing.T) {
	var s threadSet
	first := threadKey{otherChannel, "0"}
	s.add(first)
	for i := 1; i < maxPostedThreads; i++ {
		s.add(threadKey{otherChannel, fmt.Sprint(i)})
	}
	// Posting again keeps a thread; the least recently used one goes.
	s.add(first)
	s.add(threadKey{otherChannel, "new"})
	if !s.has(first.channel, first.threadTS) || s.has(otherChannel, "1") {
		t.Error("the wrong thread was forgotten")
	}
	if len(s.order) != maxPostedThreads || len(s.known) != maxPostedThreads {
		t.Errorf("remembering %d/%d threads, want %d", len(s.order), len(s.known), maxPostedThreads)
	}
}

// What catch-up can recover: mentions on the surface of the channels it reads
// anyway, home channel included. What was already delivered stays delivered.
func TestExternalMentionsMissedWhileDownAreRecovered(t *testing.T) {
	ctx := testContext(t)
	b, api, _ := externalBridge(ctx, t)
	store := NewStore(b.cfg.StateDir)
	if err := store.SetExternals("150.000000", nil); err != nil {
		t.Fatalf("seeding the cursor: %v", err)
	}
	if err := store.SetMentionCursor("150.000000"); err != nil {
		t.Fatalf("seeding the cursor: %v", err)
	}
	api.joined = []string{testChannel, otherChannel}
	other := func(channel, ts, user, text string) candidate {
		return candidate{Channel: channel, User: user, Text: text, TS: ts}
	}
	api.channelHistory[testChannel] = append(api.channelHistory[testChannel],
		other(testChannel, "200.000100", colleague, mention("home")))
	api.channelHistory[otherChannel] = []candidate{
		other(otherChannel, "140.000100", colleague, mention("already delivered")),
		other(otherChannel, "200.000200", colleague, mention("elsewhere")),
		other(otherChannel, "200.000300", colleague, "chatter"),
	}

	result := waitOnce(ctx, t, b)
	if got, want := externalTSs(result.ExternalMessages), "200.000100|200.000200"; got != want {
		t.Fatalf("external messages = %q, want %q", got, want)
	}
	if len(result.Messages) != 0 {
		t.Errorf("messages = %+v, want none", result.Messages)
	}
	waitOnce(ctx, t, b)
	if err := b.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	next := New(ctx, b.cfg, &fakeConnector{api: api, stream: newFakeStream()})
	defer func() { _ = next.Close() }()
	if result := waitOnce(ctx, t, next); len(result.ExternalMessages) != 0 {
		t.Errorf("external messages after a restart = %+v, want none repeated", result.ExternalMessages)
	}
}

// A message delivered between a reconnect and its catch-up is newer than the
// ones missed in the gap, and must not move the cursor past them.
func TestTheExternalCursorWaitsForCatchUp(t *testing.T) {
	ctx := testContext(t)
	b, _, stream := externalBridge(ctx, t)
	waitOnce(ctx, t, b)
	before := b.externalCursor

	if err := b.absorb(StreamEvent{Kind: StreamConnected}); err != nil {
		t.Fatalf("absorb() error = %v", err)
	}
	b.absorbExternal(notice(otherChannel, "9999999999.000100", "", mention("x")))
	var result WaitResult
	b.reportExternals(ctx, stream, b.drainExternals(ctx), &result)
	if b.externalCursor != before {
		t.Errorf("cursor = %q before catch-up ran, want %q", b.externalCursor, before)
	}
	waitOnce(ctx, t, b)
	if b.externalCursor != "9999999999.000100" {
		t.Errorf("cursor = %q after catch-up, want the delivered message", b.externalCursor)
	}
}

func TestTurningExternalMessagesOnDoesNotReplay(t *testing.T) {
	ctx := testContext(t)
	b, api, _ := externalBridge(ctx, t)
	if err := NewStore(b.cfg.StateDir).SetMentionCursor("150.000000"); err != nil {
		t.Fatalf("seeding the cursor: %v", err)
	}
	api.joined = []string{otherChannel}
	api.channelHistory[otherChannel] = []candidate{
		{Channel: otherChannel, User: colleague, Text: mention("before anybody asked"), TS: "200.000100"},
	}
	if result := waitOnce(ctx, t, b); len(result.ExternalMessages) != 0 {
		t.Errorf("external messages = %+v, want none from before the feature was on", result.ExternalMessages)
	}
}

// A message Slack sends again to the next session is recognised, and an older
// one it never got through is not mistaken for it.
func TestARedeliveryAfterARestartIsRecognised(t *testing.T) {
	ctx := testContext(t)
	b, api, stream := externalBridge(ctx, t)
	say(stream, otherChannel, "9999999999.000200", "", mention("delivered"))
	if got := waitOnce(ctx, t, b).ExternalMessages; len(got) != 1 {
		t.Fatalf("external messages = %+v, want one", got)
	}
	waitOnce(ctx, t, b)
	if err := b.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	stream = newFakeStream()
	next := New(ctx, b.cfg, &fakeConnector{api: api, stream: stream})
	defer func() { _ = next.Close() }()
	say(stream, otherChannel, "9999999999.000200", "", mention("delivered"))
	say(stream, otherChannel, "9999999999.000100", "", mention("late"))
	if got, want := externalTSs(waitOnce(ctx, t, next).ExternalMessages), "9999999999.000100"; got != want {
		t.Errorf("external messages = %q, want %q", got, want)
	}
}

// slack_ask runs catch-up but does not hand these over. A session that ends
// before the next slack_wait must leave them to be found again.
func TestAMentionRecoveredDuringAQuestionSurvivesARestart(t *testing.T) {
	ctx := testContext(t)
	b, api, _ := externalBridge(ctx, t)
	api.questionTS = "100.000950"
	store := NewStore(b.cfg.StateDir)
	if err := store.SetExternals("150.000000", nil); err != nil {
		t.Fatalf("seeding the cursor: %v", err)
	}
	if err := store.SetMentionCursor("150.000000"); err != nil {
		t.Fatalf("seeding the cursor: %v", err)
	}
	api.joined = []string{otherChannel}
	api.channelHistory[otherChannel] = []candidate{
		{Channel: otherChannel, User: colleague, Text: mention("missed"), TS: "200.000100"},
	}
	// In the home channel the owner's own message, which the question does hand
	// over, moves the home cursor past the mention.
	api.channelHistory[testChannel] = append(api.channelHistory[testChannel],
		candidate{Channel: testChannel, User: colleague, Text: mention("at home"), TS: "200.000200"},
		ownerMsg("200.000300", "from the owner"))

	if _, err := b.Ask(ctx, AskRequest{Question: "Ship?", Options: []string{"yes", "no"}, Timeout: 20 * time.Millisecond}); err != nil {
		t.Fatalf("Ask() error = %v", err)
	}
	b.mu.Lock()
	queued := len(b.pendingExternals)
	// As if something newer had been delivered while catch-up was still due.
	b.noteExternalHandledLocked("300.000100")
	b.settleExternalCursorLocked()
	b.mu.Unlock()
	if queued != 2 {
		t.Fatalf("%d messages queued by the question's catch-up, want 2", queued)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	next := New(ctx, b.cfg, &fakeConnector{api: api, stream: newFakeStream()})
	defer func() { _ = next.Close() }()
	result := waitOnce(ctx, t, next)
	if got, want := externalTSs(result.ExternalMessages), "200.000100|200.000200"; got != want {
		t.Errorf("external messages = %q, want %q", got, want)
	}
	if len(result.Messages) != 0 {
		t.Errorf("messages = %+v, want the owner's not repeated", result.Messages)
	}
}

func TestTurningExternalMessagesOffForgetsTheCursor(t *testing.T) {
	ctx := testContext(t)
	b, api, _ := mentionBridge(ctx, t)
	// Catch-up has something to read, which must not bring the cursor back.
	api.channelHistory[testChannel] = append(api.channelHistory[testChannel], ownerMsg("200.000100", "hello"))
	store := NewStore(b.cfg.StateDir)
	if err := store.SetExternals("150.000000", []messageKey{{otherChannel, "150.000000"}}); err != nil {
		t.Fatalf("seeding the cursor: %v", err)
	}
	waitOnce(ctx, t, b)
	if state, err := store.Load(); err != nil || state.ExternalCursor != "" || len(state.DeliveredExternals) != 0 {
		t.Errorf("state = %+v %v, want the cursor gone so turning it back on replays nothing", state, err)
	}
}

// History arrives newest first, so the queue has to look for its oldest message
// rather than assume it is at the front.
func TestAnOverflowKeepsTheNewestWhateverTheOrder(t *testing.T) {
	ctx := testContext(t)
	b, _, _ := externalBridge(ctx, t)
	waitOnce(ctx, t, b)
	for i := maxPendingExternals; i >= 0; i-- {
		b.absorbExternal(notice(otherChannel, fmt.Sprintf("200.%06d", i), "", mention("x")))
	}
	got := waitOnce(ctx, t, b)
	if n := len(got.ExternalMessages); n != maxPendingExternals || !got.ExternalMessagesDropped ||
		got.ExternalMessages[0].TS != "200.000001" {
		t.Errorf("got %d messages from %+v, want all but the oldest", n, got.ExternalMessages[0])
	}
}

// replyingAPI answers in the thread while the post is still in flight.
type replyingAPI struct {
	*fakeAPI
	reply func()
}

func (a *replyingAPI) Post(ctx context.Context, channel, threadTS, text string) (string, error) {
	a.reply()
	return a.fakeAPI.Post(ctx, channel, threadTS, text)
}

func TestAReplyThatBeatsTheResponseIsDelivered(t *testing.T) {
	ctx := testContext(t)
	api := &replyingAPI{fakeAPI: &fakeAPI{botUserID: testBotUser}}
	b := newUploadBridge(t, api)
	b.cfg.ExternalMessages = true
	api.reply = func() {
		b.absorbExternal(notice(otherChannel, "200.000100", "150.000100", "quick"))
	}
	if _, err := b.Post(ctx, PostRequest{Text: "hello", Channel: otherChannel, ThreadTS: "150.000100"}); err != nil {
		t.Fatalf("Post() error = %v", err)
	}
	if got := externalTSs(waitOnce(ctx, t, b).ExternalMessages); got != "200.000100" {
		t.Errorf("external messages = %q, want the reply", got)
	}
}

// Catch-up starts at the external cursor, so the cursor has to follow what was
// read even when none of it was for the bot, or every reconnect would read the
// home channel again from the same old point.
func TestTheExternalCursorFollowsWhatCatchUpRead(t *testing.T) {
	ctx := testContext(t)
	b, api, _ := externalBridge(ctx, t)
	if err := NewStore(b.cfg.StateDir).SetExternals("50.000000", nil); err != nil {
		t.Fatalf("seeding the cursor: %v", err)
	}
	api.channelHistory[testChannel] = append(api.channelHistory[testChannel], ownerMsg("200.000100", "hello"))
	waitOnce(ctx, t, b)
	if state, err := b.store.Load(); err != nil || state.ExternalCursor != "200.000100" {
		t.Errorf("cursor = %q %v, want the newest message read", state.ExternalCursor, err)
	}
}

// Without the scopes to look in other channels, what was missed there is still
// unread, and has to be found once the app is reinstalled with them.
func TestMentionsUnreadForWantOfAScopeAreFoundLater(t *testing.T) {
	ctx := testContext(t)
	b, api, _ := externalBridge(ctx, t)
	store := NewStore(b.cfg.StateDir)
	if err := store.SetExternals("150.000000", nil); err != nil {
		t.Fatalf("seeding the cursor: %v", err)
	}
	if err := store.SetMentionCursor("150.000000"); err != nil {
		t.Fatalf("seeding the cursor: %v", err)
	}
	api.joinedErr = missingScope("users.conversations")
	api.joined = []string{otherChannel}
	api.channelHistory[otherChannel] = []candidate{
		{Channel: otherChannel, User: colleague, Text: mention("elsewhere"), TS: "200.000100"},
	}
	api.channelHistory[testChannel] = append(api.channelHistory[testChannel],
		candidate{Channel: testChannel, User: colleague, Text: mention("home"), TS: "200.000200"})
	if got, want := externalTSs(waitOnce(ctx, t, b).ExternalMessages), "200.000200"; got != want {
		t.Fatalf("external messages = %q, want %q", got, want)
	}
	waitOnce(ctx, t, b)
	if err := b.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	api.joinedErr = nil
	next := New(ctx, b.cfg, &fakeConnector{api: api, stream: newFakeStream()})
	defer func() { _ = next.Close() }()
	if got, want := externalTSs(waitOnce(ctx, t, next).ExternalMessages), "200.000100"; got != want {
		t.Errorf("external messages = %q, want %q", got, want)
	}
}

// externalEnvelope builds the Socket Mode envelope for a message event.
func externalEnvelope(t *testing.T, event map[string]any) socketmode.Event {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"type": "event_callback", "event": event})
	if err != nil {
		t.Fatalf("building the payload: %v", err)
	}
	return eventsAPIEnvelope(t, string(payload))
}

func TestTheSocketSortsMessagesByAuthor(t *testing.T) {
	event := func(extra map[string]any) map[string]any {
		e := map[string]any{
			"type": "message", "channel": otherChannel, "user": colleague,
			"text": mention("hi"), "ts": "200.000100",
		}
		for k, v := range extra {
			e[k] = v
		}
		return e
	}
	tests := []struct {
		name            string
		event           map[string]any
		owner, external int
	}{
		{"a colleague's message", event(nil), 0, 1},
		{"a colleague's app_mention", event(map[string]any{"type": "app_mention"}), 0, 1},
		{"a colleague's upload", event(map[string]any{"subtype": "file_share", "files": []map[string]any{{"id": "F0"}}}), 0, 1},
		{"the owner", event(map[string]any{"user": testOwner}), 1, 0},
		{"the bridge's own bot", event(map[string]any{"user": testBotUser}), 0, 0},
		{"another bot", event(map[string]any{"bot_id": "B0"}), 0, 0},
		{"slackbot", event(map[string]any{"user": slackbotUser}), 0, 0},
		{"a join", event(map[string]any{"subtype": "channel_join"}), 0, 0},
		{"an edit", event(map[string]any{"subtype": "message_changed"}), 0, 0},
		{"a deletion", event(map[string]any{"subtype": "message_deleted"}), 0, 0},
		{"a mention added by an edit", event(map[string]any{
			"type": "app_mention", "edited": map[string]any{"user": colleague, "ts": "200.000200"},
		}), 0, 0},
		{"chatter", event(map[string]any{"text": "lunch?"}), 0, 0},
	}

	scope := &externalScope{cfg: Config{Channel: testChannel, Owner: testOwner}, botUserID: testBotUser}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream := newTestStream(4)
			stream.botUserID = testBotUser
			stream.handle(func(socketmode.Request) {}, externalEnvelope(t, tt.event))
			if len(stream.events) != tt.owner {
				t.Errorf("off: owner events = %d, want %d", len(stream.events), tt.owner)
			}

			stream = newTestStream(4)
			stream.botUserID = testBotUser
			stream.externals = make(chan ExternalMessage, 4)
			stream.externalScope = scope
			stream.handle(func(socketmode.Request) {}, externalEnvelope(t, tt.event))
			if len(stream.events) != tt.owner || len(stream.externals) != tt.external {
				t.Errorf("on: owner events = %d, external = %d, want %d and %d",
					len(stream.events), len(stream.externals), tt.owner, tt.external)
			}
		})
	}
}

func TestAFullExternalSocketQueueIsReported(t *testing.T) {
	stream := newTestStream(1)
	stream.externals = make(chan ExternalMessage, 1)
	stream.externalScope = &externalScope{cfg: Config{Owner: testOwner}, botUserID: testBotUser}
	for _, ts := range []string{"200.000100", "200.000200"} {
		stream.emitExternal(candidate{Channel: otherChannel, User: colleague, Text: mention("hi"), TS: ts})
	}
	if first, second := stream.LostExternalMessages(), stream.LostExternalMessages(); !slices.Equal(first, []string{otherChannel}) || len(second) != 0 {
		t.Errorf("lost = %v then %v, want the channel exactly once", first, second)
	}
}

func TestAnUploadIntoAThreadIsPostingInIt(t *testing.T) {
	b := newUploadBridge(t, &uploadingAPI{fakeAPI: &fakeAPI{}})
	b.cfg.ExternalMessages = true
	_, err := b.Upload(testContext(t), UploadRequest{
		Path: writeTemp(t, "a.txt", "x"), Channel: otherChannel, ThreadTS: "150.000100",
	})
	if err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	if !b.postedThreads.has(otherChannel, "150.000100") {
		t.Error("the thread was not remembered")
	}
}
