package bridge

import (
	"context"
	"log"
	"regexp"
	"slices"
	"sort"
	"sync"
	"time"
)

// ExternalKind says why somebody else's message was delivered.
type ExternalKind string

const (
	// ExternalMention is a message that mentions the bot.
	ExternalMention ExternalKind = "mention"
	// ExternalThreadReply is a reply, without a mention, in a thread the bot
	// has posted in.
	ExternalThreadReply ExternalKind = "thread_reply"
)

// TrustExternal is the value of ExternalMessage.Trust, and the only one.
const TrustExternal = "external"

// ExternalMessage is the notice that somebody other than the owner wrote
// something addressed to the bot. It says where the message is, and nothing of
// what it says.
//
// Everything in it is an identifier Slack issued, checked for its form before
// it gets here, or a constant of this package. The text, the author's name and
// the names of attachments are all chosen by the author, so none of them are
// carried: a session blocked in slack_wait must not have a stranger's words put
// in front of it unasked. It can go and read them with slack_history.
//
// It is a type of its own, rather than a Message with a flag on it, so that no
// code path can put one where the owner's words are expected.
type ExternalMessage struct {
	// Trust is always TrustExternal.
	Trust string `json:"trust"`
	// Kind is why this was delivered: a mention, or a reply in a thread the
	// bot has posted in. A reply that also mentions the bot is a mention.
	Kind ExternalKind `json:"kind"`
	TS   string       `json:"ts"`
	// ThreadTS is the thread to answer in. As with Message, it is always set
	// outside the home channel: a mention made on a channel's surface carries
	// its own ts here, so an answer goes under it.
	ThreadTS string `json:"thread_ts,omitempty"`
	Channel  string `json:"channel"`
	// User is the author's Slack user ID. Never the configured owner.
	User string `json:"user"`
}

// The forms of the identifiers a notice carries. Slack issues them, so a
// mismatch is not expected; the check is what makes it certain that no field
// can hold prose.
var (
	channelIDForm = regexp.MustCompile(`^[CG][A-Z0-9]{1,30}$`)
	userIDForm    = regexp.MustCompile(`^[UW][A-Z0-9]{1,30}$`)
	timestampForm = regexp.MustCompile(`^[0-9]{1,16}\.[0-9]{1,9}$`)
)

const (
	// maxPendingExternals bounds the messages waiting to be handed over.
	maxPendingExternals = 256
	// externalDedupWindow is how many recent messages are remembered so one is
	// delivered once. Duplicates are routine rather than exceptional: Slack
	// sends a mention as both a message and an app_mention event.
	externalDedupWindow = 1024
	// maxDeliveredExternals is how many delivered messages the state file names,
	// so that a restart does not deliver one again. It covers a full batch.
	maxDeliveredExternals = maxPendingExternals
	// maxPostedThreads bounds the threads remembered as ones the bot has posted
	// in. The least recently posted in is forgotten first, after which a reply
	// there needs a mention to be delivered.
	maxPostedThreads = 500
	// memberVerdictTTL is how long an answer about an author is reused.
	// Somebody who leaves the workspace stops being delivered within it.
	memberVerdictTTL = 10 * time.Minute
	// maxMemberVerdicts bounds the answers kept.
	maxMemberVerdicts = 1000
	// memberCheckTimeout bounds the lookups of one delivery together. Authors
	// not confirmed within it are treated like any other failed lookup.
	memberCheckTimeout = 10 * time.Second
)

// slackbotUser is Slack's own bot, whose messages do not always carry a bot_id.
const slackbotUser = "USLACKBOT"

// messageKey identifies one message: a timestamp is unique only within its
// channel.
type messageKey struct {
	channel string
	ts      string
}

// externalScope decides which of other people's messages are addressed to the
// bot. It takes no bridge lock, because the socket's reader consults it for
// every message in every channel and must not wait on a tool call.
type externalScope struct {
	cfg       Config
	botUserID string
	// posted reports whether the bot has posted in a thread. Nil is no.
	posted func(channel, threadTS string) bool
}

// classify turns a message into a notice of it, and reports false for one that
// is not to be delivered. It is the only place that reads what somebody other
// than the owner wrote, and it reads it only to look for a mention.
//
// channel stands in for a message that does not name its own, as in accept.
func (s *externalScope) classify(c candidate, channel string) (ExternalMessage, bool) {
	if s.cfg.Owner == "" || c.EditEvent {
		return ExternalMessage{}, false
	}
	// Whether it is new text from a person, and says something, is the rule the
	// owner's messages go through. It is applied by the same function, with the
	// author as the one listened to.
	msg, ok := accept(c, channel, c.User)
	if !ok {
		return ExternalMessage{}, false
	}

	m := ExternalMessage{
		Trust: TrustExternal, Kind: ExternalThreadReply,
		TS: msg.TS, ThreadTS: msg.ThreadTS, Channel: msg.Channel, User: msg.User,
	}
	if mentionsUser(msg.Text, s.botUserID) {
		m.Kind = ExternalMention
		if m.ThreadTS == "" && m.Channel != s.cfg.Channel {
			m.ThreadTS = m.TS
		}
	}
	return m, s.admits(m)
}

// admits applies every rule that can be checked on the notice alone. The bridge
// asks again when it absorbs one, so that what a stream hands over is held to
// the same rules whoever wrote the stream.
func (s *externalScope) admits(m ExternalMessage) bool {
	if m.Trust != TrustExternal || !timestampForm.MatchString(m.TS) || !channelIDForm.MatchString(m.Channel) ||
		!userIDForm.MatchString(m.User) || (m.ThreadTS != "" && !timestampForm.MatchString(m.ThreadTS)) {
		return false
	}
	// Who the owner is rests on the user ID and nothing else.
	if m.User == s.cfg.Owner || m.User == s.botUserID || m.User == slackbotUser {
		return false
	}
	if !s.cfg.externalChannelAllowed(m.Channel) {
		return false
	}
	switch m.Kind {
	case ExternalMention:
		return true
	case ExternalThreadReply:
		// A thread's parent carries its own ts as thread_ts when it is read
		// back from history. It is what the bot replied to, not a reply.
		return m.ThreadTS != "" && m.ThreadTS != m.TS && s.posted != nil && s.posted(m.Channel, m.ThreadTS)
	default:
		return false
	}
}

// externalLoss is what the agent has to be told may be missing: the channels it
// happened in, and whether there may be others the bridge cannot name.
type externalLoss struct {
	channels  map[string]struct{}
	elsewhere bool
}

func (l *externalLoss) empty() bool { return len(l.channels) == 0 && !l.elsewhere }

// add records channels by ID. Anything else is not repeated to the agent, only
// counted as a place that cannot be named.
func (l *externalLoss) add(channels ...string) {
	for _, c := range channels {
		if !channelIDForm.MatchString(c) {
			l.elsewhere = true
			continue
		}
		if l.channels == nil {
			l.channels = make(map[string]struct{})
		}
		l.channels[c] = struct{}{}
	}
}

func (l *externalLoss) merge(other externalLoss) {
	l.add(other.list()...)
	l.elsewhere = l.elsewhere || other.elsewhere
}

// list returns the channels in a stable order.
func (l *externalLoss) list() []string {
	out := make([]string, 0, len(l.channels))
	for c := range l.channels {
		out = append(out, c)
	}
	sort.Strings(out)
	return out
}

// threadSet is a bounded set of threads, ordered by when each was last added.
// It has its own lock so the socket's reader can consult it. The zero value is
// an empty set.
type threadSet struct {
	mu    sync.Mutex
	known map[threadKey]struct{}
	// order is oldest first.
	order []threadKey
}

func (s *threadSet) has(channel, threadTS string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.known[threadKey{channel, threadTS}]
	return ok
}

// add records a thread as the most recent one, and reports whether that changed
// anything.
func (s *threadSet) add(key threadKey) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if n := len(s.order); n > 0 && s.order[n-1] == key {
		return false
	}
	if s.known == nil {
		s.known = make(map[threadKey]struct{})
	}
	if _, ok := s.known[key]; ok {
		for i, k := range s.order {
			if k == key {
				s.order = append(s.order[:i], s.order[i+1:]...)
				break
			}
		}
	}
	s.known[key] = struct{}{}
	s.order = append(s.order, key)
	if len(s.order) > maxPostedThreads {
		delete(s.known, s.order[0])
		s.order = s.order[1:]
	}
	return true
}

// list returns the threads, oldest first.
func (s *threadSet) list() []threadKey {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]threadKey(nil), s.order...)
}

// loadExternalsLocked restores the threads the bot has posted in and what has
// been delivered of other people's messages. The caller must hold b.mu.
//
// The first run with the feature on starts the cursor at this moment: turning
// it on should not deliver mentions from before anybody asked for them. A run
// with it off forgets the cursor, so that turning it back on is a first run too.
func (b *Bridge) loadExternalsLocked() error {
	state, err := b.store.Load()
	if err != nil {
		return err
	}
	if !b.cfg.ExternalMessages {
		if state.ExternalCursor == "" {
			return nil
		}
		if err := b.store.SetExternals("", nil); err != nil {
			log.Printf("could not clear the external message cursor: %v", err)
		}
		return nil
	}

	for _, t := range state.PostedThreads {
		if t.Channel != "" && t.ThreadTS != "" {
			b.postedThreads.add(threadKey{t.Channel, t.ThreadTS})
		}
	}
	for _, m := range state.DeliveredExternals {
		key := messageKey{m.Channel, m.TS}
		b.deliveredExternals = append(b.deliveredExternals, key)
		b.seenExternalLocked(key)
	}
	b.externalCursor = state.ExternalCursor
	if b.externalCursor == "" {
		b.externalFirstRun = true
		b.externalCursor = nowTS()
		b.saveExternalsLocked()
	}
	return nil
}

// saveExternalsLocked persists the cursor and what was delivered most recently.
// The caller must hold b.mu.
func (b *Bridge) saveExternalsLocked() {
	if b.store == nil {
		return
	}
	if err := b.store.SetExternals(b.externalCursor, b.deliveredExternals); err != nil {
		log.Printf("could not persist what was delivered of other people's messages: %v", err)
	}
}

// notePosted remembers a thread the bot posts in, so replies in it are
// delivered.
//
// A post into an existing thread is noted before it is sent, because somebody
// already reading that thread can answer before Slack's response is back. One
// that then fails leaves the thread noted: the failure may only mean that the
// response was lost. A post on a channel's surface is the root of the thread its
// replies will be in, and can be noted only once its ts is known.
func (b *Bridge) notePosted(channel, threadTS string) {
	if !b.cfg.ExternalMessages || channel == "" || threadTS == "" {
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if !b.postedThreads.add(threadKey{channel, threadTS}) || b.store == nil {
		return
	}
	if err := b.store.SetPostedThreads(b.postedThreads.list()); err != nil {
		log.Printf("could not persist a thread the bot posted in: %v", err)
	}
}

// absorbExternal queues one notice for the next slack_wait, if it is in scope
// and has not been queued before. Its author is checked when it is handed over.
func (b *Bridge) absorbExternal(m ExternalMessage) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.externalScope == nil {
		return
	}
	if !b.externalScope.admits(m) || b.seenExternalLocked(messageKey{m.Channel, m.TS}) {
		return
	}
	b.queueExternalsLocked(m)
}

// queueExternalsLocked puts messages in the queue and wakes a blocked call. Past
// the bound the oldest go, and the agent is told where they were. The caller
// must hold b.mu.
func (b *Bridge) queueExternalsLocked(msgs ...ExternalMessage) {
	if len(msgs) == 0 {
		return
	}
	b.pendingExternals = append(b.pendingExternals, msgs...)
	if over := len(b.pendingExternals) - maxPendingExternals; over > 0 {
		// Sorted first, since history arrives newest first.
		sort.SliceStable(b.pendingExternals, func(i, j int) bool {
			return tsLess(b.pendingExternals[i].TS, b.pendingExternals[j].TS)
		})
		for _, m := range b.pendingExternals[:over] {
			b.externalsLost.add(m.Channel)
		}
		b.pendingExternals = b.pendingExternals[over:]
	}
	b.notifyPendingLocked()
}

// seenExternalLocked reports whether this message has been queued before, and
// records it if not. The caller must hold b.mu.
func (b *Bridge) seenExternalLocked(key messageKey) bool {
	if _, ok := b.seenExternals[key]; ok {
		return true
	}
	if b.seenExternals == nil {
		b.seenExternals = make(map[messageKey]struct{})
	}
	b.seenExternals[key] = struct{}{}
	b.seenExternalOrder = append(b.seenExternalOrder, key)
	if len(b.seenExternalOrder) > externalDedupWindow {
		delete(b.seenExternals, b.seenExternalOrder[0])
		b.seenExternalOrder = b.seenExternalOrder[1:]
	}
	return false
}

// externalsOf returns the channel other people's messages arrive on, or nil
// when the feature is off or the stream has none. A nil channel never fires.
func (b *Bridge) externalsOf(stream Stream) <-chan ExternalMessage {
	es, ok := stream.(ExternalStream)
	if !ok || !b.cfg.ExternalMessages {
		return nil
	}
	return es.ExternalMessages()
}

// drainStreamExternals absorbs what is already queued on the stream, without
// waiting for more.
func (b *Bridge) drainStreamExternals(externals <-chan ExternalMessage) {
	for i := 0; i < maxSweep; i++ {
		select {
		case m, ok := <-externals:
			if !ok {
				return
			}
			b.absorbExternal(m)
		default:
			return
		}
	}
}

// drainExternals takes everything queued for the next delivery, oldest first,
// leaving out what was not written by a person in this workspace. Only
// slack_wait calls it: a question neither ends for one of these nor returns
// them.
//
// Checking an author can mean asking Slack, so it happens without the lock and
// the queue is left as it is meanwhile. A call cancelled there loses nothing,
// and a message that arrives during the check waits for the next round.
//
// What it returns belongs to the caller until reportExternals puts it in a
// result or back in the queue, which the caller must see to. No other call can
// confirm it before then.
func (b *Bridge) drainExternals(ctx context.Context) []ExternalMessage {
	b.mu.Lock()
	authors := make(map[string]bool)
	for _, m := range b.pendingExternals {
		authors[m.User] = false
	}
	b.mu.Unlock()
	if len(authors) == 0 {
		return nil
	}

	unanswered := b.confirmMembers(ctx, authors)
	if ctx.Err() != nil {
		return nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	var msgs, kept, unchecked []ExternalMessage
	for _, m := range b.pendingExternals {
		member, checked := authors[m.User]
		if !checked {
			unchecked = append(unchecked, m)
			continue
		}
		msgs = append(msgs, m)
		if member {
			kept = append(kept, m)
		}
	}
	b.pendingExternals = unchecked
	if len(msgs) == 0 {
		return nil
	}
	if withheld := len(msgs) - len(kept); withheld > 0 {
		b.externalsWithheld += withheld
		log.Printf("withheld %d messages addressed to the bot: their authors were not confirmed to be people in this workspace", withheld)
	}
	oldestFirst := func(s []ExternalMessage) {
		sort.SliceStable(s, func(i, j int) bool { return tsLess(s[i].TS, s[j].TS) })
	}
	oldestFirst(msgs)
	oldestFirst(kept)

	// Somebody known not to be a person in the workspace is finished with: a
	// restart must not find the message again. The others are not. The agent has
	// yet to receive the ones kept. And where the check itself failed, the
	// author may well be a colleague, so the channel is named as one to read,
	// and a restart before the agent hears of it checks again.
	b.noteExternalHandledLocked(msgs[len(msgs)-1].TS)
	for _, m := range msgs {
		switch {
		case unanswered[m.User]:
			b.externalsLost.add(m.Channel)
		case !authors[m.User]:
			b.noteExternalDeliveredLocked(m)
		}
	}
	b.externalsInFlight += len(kept)
	b.advanceExternalCursorLocked()
	b.saveExternalsLocked()
	return kept
}

// noteExternalDeliveredLocked remembers a message as one not to deliver again.
// The caller must hold b.mu, and save.
func (b *Bridge) noteExternalDeliveredLocked(m ExternalMessage) {
	b.deliveredExternals = append(b.deliveredExternals, messageKey{m.Channel, m.TS})
	if over := len(b.deliveredExternals) - maxDeliveredExternals; over > 0 {
		b.deliveredExternals = b.deliveredExternals[over:]
	}
}

// reportExternals completes a result with the external messages drained for it
// and with what the agent has to know is missing. It is the last thing a wait
// does, and reports false when the call has been cancelled meanwhile: nobody is
// there to receive the result, so everything is kept for the next one.
func (b *Bridge) reportExternals(ctx context.Context, stream Stream, external []ExternalMessage, result *WaitResult) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.externalsInFlight -= len(external)
	b.noteStreamLossLocked(streamLostExternals(stream))
	if ctx.Err() != nil {
		b.queueExternalsLocked(external...)
		return false
	}
	b.handedExternals = append(b.handedExternals, external...)

	result.ExternalMessages = external
	result.ExternalMessagesDropped = !b.externalsLost.empty()
	if len(b.externalsLost.channels) > 0 {
		result.ExternalMessagesDroppedIn = b.externalsLost.list()
	}
	result.ExternalMessagesWithheld = b.externalsWithheld
	b.handedLoss.merge(b.externalsLost)
	b.externalsLost = externalLoss{}
	b.externalsWithheld = 0
	return true
}

// confirmExternalsLocked records what the last result carried as delivered. The
// caller must hold b.mu.
//
// Every tool call does this first. The bridge cannot see whether a result
// reached the agent, and a process that dies while returning one would
// otherwise leave the message recorded and never seen. Another call is the
// evidence that it did arrive: an agent that acted on a notice had to make one.
// A session that ends without one is given the notice again by the next, if
// catch-up can find it, which is the lesser of the two mistakes.
func (b *Bridge) confirmExternalsLocked() {
	if len(b.handedExternals) == 0 && b.handedLoss.empty() {
		return
	}
	for _, m := range b.handedExternals {
		b.noteExternalDeliveredLocked(m)
	}
	b.handedExternals = nil
	b.handedLoss = externalLoss{}
	b.advanceExternalCursorLocked()
	b.saveExternalsLocked()
}

// memberVerdict is a remembered answer to whether an author may be heard.
type memberVerdict struct {
	member  bool
	expires time.Time
}

// confirmMembers sets each author's entry to whether they are a person in this
// workspace. Anything short of a clear yes is a no: a connection that cannot
// check, a missing scope, a Slack that does not answer. Failures are not
// remembered, so the next message from the same person is checked afresh.
//
// It returns the authors for whom the no is only the want of an answer.
func (b *Bridge) confirmMembers(ctx context.Context, authors map[string]bool) map[string]bool {
	now := time.Now()
	var unknown []string
	unanswered := make(map[string]bool)

	b.mu.Lock()
	checker, _ := b.api.(MemberChecker)
	for id := range authors {
		if v, ok := b.memberVerdicts[id]; ok && now.Before(v.expires) {
			authors[id] = v.member
		} else {
			unknown = append(unknown, id)
			unanswered[id] = true
		}
	}
	b.mu.Unlock()

	if checker == nil || len(unknown) == 0 {
		return unanswered
	}

	checkCtx, cancel := context.WithTimeout(ctx, memberCheckTimeout)
	defer cancel()

	// A few at a time, and none after the first failure, for the reasons
	// resolveNames gives.
	var (
		mu     sync.Mutex
		failed bool
		wg     sync.WaitGroup
		slots  = make(chan struct{}, maxParallelNameLookups)
	)
	for _, id := range unknown {
		slots <- struct{}{}
		mu.Lock()
		stop := failed
		mu.Unlock()
		if stop {
			break
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()

			member, err := checker.IsWorkspaceMember(checkCtx, id)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if !failed && ctx.Err() == nil {
					log.Printf("could not check who wrote a message addressed to the bot; this needs the users:read scope: %s",
						logSafe(err.Error(), maxLoggedError))
				}
				failed = true
				return
			}
			authors[id] = member
			delete(unanswered, id)
			b.rememberMember(id, member)
		}()
	}
	wg.Wait()
	return unanswered
}

// rememberMember keeps an answer for memberVerdictTTL.
func (b *Bridge) rememberMember(id string, member bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.memberVerdicts == nil || len(b.memberVerdicts) >= maxMemberVerdicts {
		b.memberVerdicts = make(map[string]memberVerdict)
	}
	b.memberVerdicts[id] = memberVerdict{member: member, expires: time.Now().Add(memberVerdictTTL)}
}

// noteExternalHandledLocked records that everything up to ts has been delivered,
// is queued, or was not addressed to the bot. The caller must hold b.mu.
func (b *Bridge) noteExternalHandledLocked(ts string) {
	if ts != "" && (b.externalHandled == "" || tsLess(b.externalHandled, ts)) {
		b.externalHandled = ts
	}
}

// settleExternalCursorLocked persists a cursor move that had to wait for
// catch-up to finish. The caller must hold b.mu.
func (b *Bridge) settleExternalCursorLocked() {
	if b.advanceExternalCursorLocked() {
		b.saveExternalsLocked()
	}
}

// advanceExternalCursorLocked moves the cursor up to what has been handled, and
// reports whether it moved. The caller must hold b.mu.
//
// It stays put while anything older may still be undelivered. A message
// delivered live just after a reconnect can be newer than one missed during the
// gap, which catch-up has yet to find, or has found and only queued because it
// ran inside a slack_ask. Moving past that one would lose it to a restart. The
// same goes for a connection that lacks the scopes to look outside the home
// channel: what is there stays unread until the app is reinstalled. And it goes
// for a result nobody is known to have received, and for a loss the agent has
// not been told of: a restart must be able to come across either again.
func (b *Bridge) advanceExternalCursorLocked() bool {
	unread := 0 // still on the stream, where a restart would lose them
	if es, ok := b.stream.(ExternalStream); ok {
		b.noteStreamLossLocked(es.LostExternalMessages())
		unread = len(es.ExternalMessages())
	}
	unconfirmed := unread+len(b.pendingExternals)+b.externalsInFlight+len(b.handedExternals) > 0 ||
		!b.externalsLost.empty() || !b.handedLoss.empty()
	ts := b.externalHandled
	degraded := b.degradedGeneration != 0 && b.degradedGeneration == b.connGeneration
	if !b.cfg.ExternalMessages || degraded || b.needCatchUp || unconfirmed || ts == "" ||
		(b.externalCursor != "" && !tsLess(b.externalCursor, ts)) {
		return false
	}
	b.externalCursor = ts
	return true
}

// externalFloorLocked is the point after which a message found in history is
// news, or "" when the feature is off. The caller must hold b.mu.
//
// The mention cursor would not do: it says how far the scan has looked, which
// is further than what has been handed over.
func (b *Bridge) externalFloorLocked() string {
	if !b.cfg.ExternalMessages {
		return ""
	}
	return b.externalCursor
}

// recoverExternal queues a message that catch-up came across in history, if it
// is newer than floor. It costs no request of its own: catch-up reads these
// pages for the owner's messages anyway.
func (b *Bridge) recoverExternal(c candidate, channel, floor string) {
	if floor == "" || !tsLess(floor, c.TS) {
		return
	}
	b.mu.Lock()
	scope := b.externalScope
	b.mu.Unlock()
	if scope == nil {
		return
	}
	if m, ok := scope.classify(c, channel); ok {
		b.absorbExternal(m)
	}
}

// noteStreamLossLocked records the channels a stream says it lost messages in,
// leaving out the ones the operator did not ask to hear from. Like a message
// from a stream, this is held to the rules here whoever wrote the stream. The
// caller must hold b.mu.
func (b *Bridge) noteStreamLossLocked(channels []string) {
	for _, c := range channels {
		if b.cfg.externalChannelAllowed(c) {
			b.externalsLost.add(c)
		}
	}
}

// noteHistoryRead records how much of a channel's surface catch-up has read,
// and reports the channel to the agent if that leaves a gap: messages newer than
// floor that are older than the oldest one read. more is whether Slack had older
// messages than those.
//
// What an earlier read covered, or reported, is not counted again, so a busy
// channel is not reported on every reconnect for the same stretch.
func (b *Bridge) noteHistoryRead(channel, floor, oldest, newest string, more bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if floor == "" || !b.cfg.externalChannelAllowed(channel) {
		return
	}
	if read := b.externalRead[channel]; tsLess(floor, read) {
		floor = read
	}
	if more && (oldest == "" || tsLess(floor, oldest)) {
		b.externalsLost.add(channel)
		log.Printf("catch-up did not read all of a channel; mentions there may have been missed, and the next result names it")
	}
	if newest != "" && tsLess(floor, newest) {
		if b.externalRead == nil {
			b.externalRead = make(map[string]string)
		}
		b.externalRead[channel] = newest
	}
}

// externalChannelsFirst puts the channels the operator named at the front of the
// search for missed mentions, which has room for only so many. When Slack's list
// was cut short, more, the named ones it does not show are added, and returned
// apart as well: the bot may turn out not to be in them.
func (b *Bridge) externalChannelsFirst(listed []string, more bool) ([]string, map[string]bool) {
	if !b.cfg.ExternalMessages || len(b.cfg.ExternalChannels) == 0 {
		return listed, nil
	}

	var first, rest []string
	for _, c := range listed {
		if b.cfg.externalChannelAllowed(c) {
			first = append(first, c)
		} else {
			rest = append(rest, c)
		}
	}
	unlisted := make(map[string]bool)
	if more {
		for _, c := range b.cfg.ExternalChannels {
			if c != b.cfg.Channel && !unlisted[c] && !slices.Contains(listed, c) {
				unlisted[c] = true
				first = append(first, c)
			}
		}
	}
	return append(first, rest...), unlisted
}

// noteChannelsUnread reports the channels the search for mentions had no room
// for. scanned are the ones it read or that are read elsewhere, skipped the ones
// it knew of and left, and more whether Slack may have others it did not list.
func (b *Bridge) noteChannelsUnread(scanned map[string]bool, skipped []string, more bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Before the first run there was nothing to miss.
	if !b.cfg.ExternalMessages || b.externalFirstRun {
		return
	}
	for _, c := range skipped {
		if b.cfg.externalChannelAllowed(c) {
			b.externalsLost.add(c)
		}
	}
	if !more {
		return
	}
	if b.cfg.ExternalChannels == nil {
		b.externalsLost.elsewhere = true
		return
	}
	for _, c := range b.cfg.ExternalChannels {
		if !scanned[c] {
			b.externalsLost.add(c)
		}
	}
}
