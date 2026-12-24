package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
)

// liveEventBuffer is how many live messages may queue up while no slack_wait
// is in flight. Overflow is not data loss: the stream reports StreamDropped
// and the bridge recovers the messages from conversations.history.
const liveEventBuffer = 64

// liveReactionBuffer is the emoji queue. Reactions get their own, away from the
// messages, because a message that does not fit is recovered from
// conversations.history and a reaction is in no history: a backlog of messages
// must not be able to swallow a vote. It is larger than the click queue because
// a decision post can collect a burst of them, and an overflow here is a
// reaction the agent never sees — recoverable with slack_reactions, but only if
// it thinks to ask.
const liveReactionBuffer = 256

// liveInteractionBuffer is the click queue. It is small because clicks are
// rare — at most one question is outstanding at a time — and separate because
// a click that does not fit is simply lost: unlike a message, there is no
// history to recover it from.
const liveInteractionBuffer = 16

// liveExternalBuffer is the queue for other people's messages. Only the ones
// addressed to the bot are queued, so this is a burst of mentions rather than a
// busy workspace.
const liveExternalBuffer = 256

// SocketModeConnector is the production Connector: a Web API client for
// history, posting and reactions, plus a Socket Mode WebSocket for live
// events.
type SocketModeConnector struct{}

// Connect authenticates, starts the Socket Mode client in a goroutine and
// returns the two halves of the connection. The goroutine runs until ctx is
// cancelled, which happens when the MCP server shuts down with the session.
func (SocketModeConnector) Connect(ctx context.Context, cfg Config) (API, Stream, error) {
	if err := cfg.Validate(); err != nil {
		return nil, nil, err
	}

	api := slack.New(cfg.BotToken, slack.OptionAppLevelToken(cfg.AppToken))

	// Fail here rather than on the first tool call, so a bad token is
	// reported as "cannot connect" instead of a confusing empty history.
	//
	// The answer is also where the bridge learns its own user ID, which is what
	// a mention looks like in message text and therefore what opens a
	// conversation outside the home channel.
	auth, err := api.AuthTestContext(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("authenticating with Slack: %w", err)
	}

	client := socketmode.New(api)
	stream := &socketModeStream{
		events:       make(chan StreamEvent, liveEventBuffer),
		interactions: make(chan Interaction, liveInteractionBuffer),
		reactions:    make(chan Reaction, liveReactionBuffer),
		owner:        cfg.Owner,
		botUserID:    auth.UserID,
	}
	if cfg.ExternalMessages {
		stream.externals = make(chan ExternalMessage, liveExternalBuffer)
		stream.externalScope = &externalScope{cfg: cfg, botUserID: auth.UserID}
	}

	go stream.consume(ctx, client)
	go func() {
		// RunContext reconnects on its own; it only returns when ctx is
		// cancelled or the connection fails unrecoverably. It never returns a
		// nil error, so only the "stopped without cancellation" case is worth
		// reporting.
		err := client.RunContext(ctx)
		if ctx.Err() == nil {
			log.Printf("socket mode client stopped: %v", err)
		}
	}()

	return &webAPI{client: api, botUserID: auth.UserID, teamID: auth.TeamID, token: cfg.BotToken}, stream, nil
}

// webAPI adapts *slack.Client to the API interface.
type webAPI struct {
	client *slack.Client
	// botUserID comes from the auth.test made when the connection was opened,
	// so recognising a mention costs no extra call.
	botUserID string
	// teamID is the workspace the bot is installed in, from the same call.
	teamID string
	// token and httpClient are for the one request slack-go does not make for
	// us: sending a file's bytes to the upload URL Slack issued (see sendFile).
	// A nil httpClient means http.DefaultClient.
	token      string
	httpClient *http.Client
}

func (w *webAPI) BotUserID() string { return w.botUserID }

// JoinedChannels lists the conversations the bot is a member of, up to limit of
// them. Public and private alike, since the owner can add the app to either,
// and archived ones left out: nobody is going to mention the bot in there.
//
// The limit is the whole story here on purpose. This feeds a best-effort scan
// for mentions the session slept through, and paging through a workspace with
// a thousand channels to find one would cost far more than the scan is worth.
// Slack may return a short page with more to come, though, so pages are read
// until the limit is reached: fewer than that means there are no others.
func (w *webAPI) JoinedChannels(ctx context.Context, limit int) ([]string, error) {
	ids := make([]string, 0, limit)
	cursor := ""
	for {
		channels, next, err := w.client.GetConversationsForUserContext(ctx, &slack.GetConversationsForUserParameters{
			Types:           []string{"public_channel", "private_channel"},
			ExcludeArchived: true,
			Cursor:          cursor,
			Limit:           limit - len(ids),
		})
		if err != nil {
			return nil, apiError("users.conversations", err)
		}
		for _, c := range channels {
			ids = append(ids, c.ID)
		}
		if next == "" || next == cursor || len(ids) >= limit {
			return ids, nil
		}
		cursor = next
	}
}

func (w *webAPI) History(ctx context.Context, req HistoryRequest) (HistoryPage, error) {
	resp, err := w.client.GetConversationHistoryContext(ctx, &slack.GetConversationHistoryParameters{
		ChannelID: req.Channel,
		Oldest:    req.Oldest,
		Latest:    req.Latest,
		Cursor:    req.Cursor,
		Limit:     req.Limit,
	})
	if err != nil {
		return HistoryPage{}, apiError("conversations.history", err)
	}

	page := HistoryPage{
		Messages:   make([]candidate, 0, len(resp.Messages)),
		NextCursor: resp.ResponseMetaData.NextCursor,
		HasMore:    resp.HasMore,
	}
	for _, m := range resp.Messages {
		page.Messages = append(page.Messages, toCandidate(req.Channel, m))
	}
	return page, nil
}

func (w *webAPI) Replies(ctx context.Context, req RepliesRequest) (HistoryPage, error) {
	msgs, hasMore, nextCursor, err := w.client.GetConversationRepliesContext(ctx, &slack.GetConversationRepliesParameters{
		ChannelID: req.Channel,
		Timestamp: req.ThreadTS,
		Oldest:    req.Oldest,
		Latest:    req.Latest,
		Cursor:    req.Cursor,
		Limit:     req.Limit,
	})
	if err != nil {
		// A thread that is not there to be read is a different kind of
		// problem from a thread Slack would not give us this time, and
		// catch-up has to tell them apart: one is skipped, the other is
		// retried.
		var slackErr slack.SlackErrorResponse
		if errors.As(err, &slackErr) && permanentThreadErrors[slackErr.Err] {
			return HistoryPage{}, fmt.Errorf("%w: %s", ErrThreadUnreadable, slackErr.Err)
		}
		return HistoryPage{}, apiError("conversations.replies", err)
	}

	page := HistoryPage{
		Messages:   make([]candidate, 0, len(msgs)),
		NextCursor: nextCursor,
		HasMore:    hasMore,
	}
	for _, m := range msgs {
		page.Messages = append(page.Messages, toCandidate(req.Channel, m))
	}
	return page, nil
}

// UserName prefers the name the person chose to show over their real name,
// and falls back to the ID so a caller always has something to print.
func (w *webAPI) UserName(ctx context.Context, userID string) (string, error) {
	user, err := w.client.GetUserInfoContext(ctx, userID)
	if err != nil {
		return "", fmt.Errorf("users.info: %w", err)
	}

	for _, name := range []string{user.Profile.DisplayName, user.Profile.RealName, user.RealName, user.Name} {
		if name != "" {
			return name, nil
		}
	}
	return userID, nil
}

// IsWorkspaceMember reads users.info for the author of a message.
func (w *webAPI) IsWorkspaceMember(ctx context.Context, userID string) (bool, error) {
	user, err := w.client.GetUserInfoContext(ctx, userID)
	if err != nil {
		return false, apiError("users.info", err)
	}
	return user.ID == userID && isWorkspaceMember(user, w.teamID), nil
}

// isWorkspaceMember is the rule. Without a team ID there is nothing to compare
// with, and nobody passes.
func isWorkspaceMember(u *slack.User, teamID string) bool {
	if teamID == "" || u.IsStranger || u.Deleted || u.IsBot || u.IsConnectorBot || u.IsWorkflowBot {
		return false
	}
	// An organization with several workspaces gives a person one home team and
	// lists the workspaces they belong to separately.
	return u.TeamID == teamID || slices.Contains(u.Enterprise.Teams, teamID)
}

// toCandidate normalises a Web API message. The channel is passed in because
// results are scoped to the channel that was asked for, and Slack does not
// echo it back on each message.
func toCandidate(channel string, m slack.Message) candidate {
	// An app post carries its display name in one of two places depending on
	// how it was sent: the top-level username for incoming webhooks and older
	// bot messages, the bot profile for apps posting as themselves. Without
	// the second, slack_history shows those posts as a raw bot ID.
	username := m.Username
	if username == "" && m.BotProfile != nil {
		username = m.BotProfile.Name
	}

	return candidate{
		Channel:     channel,
		User:        m.User,
		BotID:       m.BotID,
		SubType:     m.SubType,
		Text:        m.Text,
		TS:          m.Timestamp,
		ThreadTS:    m.ThreadTimestamp,
		Username:    username,
		ReplyCount:  m.ReplyCount,
		LatestReply: m.LatestReply,
		Files:       toFiles(m.Files),
	}
}

// toFiles narrows Slack's file objects to the handful of fields the bridge
// reports. Slack sends these on any message with an attachment whether or not
// the app has files:read: the scope governs fetching the bytes behind
// URLPrivate, not learning that a file is there.
func toFiles(files []slack.File) []File {
	if len(files) == 0 {
		return nil
	}

	out := make([]File, 0, len(files))
	for _, f := range files {
		out = append(out, File{
			ID:         f.ID,
			Name:       f.Name,
			Mimetype:   f.Mimetype,
			Size:       f.Size,
			URLPrivate: f.URLPrivate,
			Permalink:  f.Permalink,
		})
	}
	return out
}

func (w *webAPI) Post(ctx context.Context, channel, threadTS, text string) (string, error) {
	ts, err := w.postBody(ctx, channel, threadTS, markdownBody(text))
	if err != nil && fitsMarkdownBlock(text) && rejectedForSize(err, text) {
		// Slack measures the block's budget after expanding what it finds
		// inside — an emoji becomes its :shortcode: — so a message can be
		// within the character count and still be turned away. Sending it as
		// plain text is what the bridge did before markdown blocks existed:
		// the owner reads their answer with some markup showing, rather than
		// not reading it at all.
		return w.postBody(ctx, channel, threadTS, plainBody(text))
	}
	return ts, err
}

// PostPlain sends the text as the message body, with no blocks, so a later
// text-only chat.update fully replaces what the channel shows.
func (w *webAPI) PostPlain(ctx context.Context, channel, threadTS, text string) (string, error) {
	return w.postBody(ctx, channel, threadTS, plainBody(text))
}

func (w *webAPI) postBody(ctx context.Context, channel, threadTS string, body []slack.MsgOption) (string, error) {
	if threadTS != "" {
		body = append(body, slack.MsgOptionTS(threadTS))
	}

	_, ts, err := w.client.PostMessageContext(ctx, channel, body...)
	if err != nil {
		return "", fmt.Errorf("chat.postMessage: %w", err)
	}
	return ts, nil
}

func (w *webAPI) PostQuestion(ctx context.Context, channel, threadTS string, q Question) (string, error) {
	buttons := make([]slack.BlockElement, 0, len(q.Options))
	for _, opt := range q.Options {
		buttons = append(buttons, slack.NewButtonBlockElement(
			opt.ActionID,
			opt.Value,
			// Button labels are plain_text; Markdown is not rendered there.
			slack.NewTextBlockObject(slack.PlainTextType, opt.Label, false, false),
		))
	}

	ts, err := w.postBody(ctx, channel, threadTS, questionBody(q, buttons, true))
	if err != nil && rejectedForSize(err, q.Text) {
		// A question is capped at maxQuestionText, so this is not about the
		// character count: it is a question Slack grew past the budget when it
		// expanded what was inside. The section block renders less of the
		// Markdown, and what matters is that the question and its buttons
		// reach the owner at all — without them slack_ask has nothing to
		// return but an error.
		return w.postBody(ctx, channel, threadTS, questionBody(q, buttons, false))
	}
	return ts, err
}

// questionBody lays out a question: the text, then the buttons. The text is a
// markdown block when Slack will take one, and a section block when it will
// not.
func questionBody(q Question, buttons []slack.BlockElement, markdown bool) []slack.MsgOption {
	var question slack.Block = slack.NewMarkdownBlock("", q.Text)
	if !markdown {
		question = slack.NewSectionBlock(slack.NewTextBlockObject(slack.MarkdownType, q.Text, false, false), nil, nil)
	}
	return []slack.MsgOption{
		// The text is the notification fallback, which is what the owner's
		// phone shows on the lock screen; the blocks are the message.
		slack.MsgOptionText(q.Text, false),
		slack.MsgOptionBlocks(question, slack.NewActionBlock(q.BlockID, buttons...)),
	}
}

// ResolveQuestion rewrites the question as a message with no buttons left in
// it.
//
// Replacing the block list is the part that matters: chat.update leaves the
// existing blocks in place unless it is sent a new list, and blocks left
// behind are buttons the owner can still click. Sending the markdown block on
// its own both retires the buttons and keeps the retired question rendered the
// way the live one was.
//
// A question Slack will not render retires the same way it was posted: the
// section block is tried next, which is where such a question was living
// while it was live. Only if that is refused too does the block list go empty,
// leaving the text bare. Each step gives up rendering and none gives up
// retiring the buttons — an answered question the owner can answer again is
// the one outcome that must not happen.
func (w *webAPI) ResolveQuestion(ctx context.Context, channel, ts, text string) error {
	err := w.updateBlocks(ctx, channel, ts, text, slack.NewMarkdownBlock("", text))
	if err == nil || !rejectedForSize(err, text) {
		return err
	}

	// Skipped when the text would not fit a section either: a question is
	// capped at maxQuestionText, but the resolved text carries a marker and an
	// answer on top of it, and a step that cannot succeed is one more chance
	// to fail before the buttons come off.
	if fitsSectionBlock(text) {
		err = w.updateBlocks(ctx, channel, ts, text,
			slack.NewSectionBlock(slack.NewTextBlockObject(slack.MarkdownType, text, false, false), nil, nil))
		if err == nil || !rejectedForSize(err, text) {
			return err
		}
	}

	return w.updateBlocks(ctx, channel, ts, text)
}

func (w *webAPI) updateBlocks(ctx context.Context, channel, ts, text string, blocks ...slack.Block) error {
	if _, _, _, err := w.client.UpdateMessageContext(ctx, channel, ts,
		slack.MsgOptionText(text, false),
		slack.MsgOptionBlocks(blocks...),
	); err != nil {
		return fmt.Errorf("chat.update: %w", err)
	}
	return nil
}

// MessageReactions reads the emoji on one message. Full is asked for so the
// answer names everybody who reacted rather than the first few: the point of
// the call is counting who has answered.
func (w *webAPI) MessageReactions(ctx context.Context, channel, ts string) ([]ReactionSummary, error) {
	item, err := w.client.GetReactionsContext(ctx, slack.NewRefToMessage(channel, ts), slack.GetReactionsParameters{Full: true})
	if err != nil {
		return nil, apiError("reactions.get", err)
	}

	out := make([]ReactionSummary, 0, len(item.Reactions))
	for _, r := range item.Reactions {
		users := make([]ReactionUser, 0, len(r.Users))
		for _, id := range r.Users {
			users = append(users, ReactionUser{ID: id})
		}
		out = append(out, ReactionSummary{Name: r.Name, Count: r.Count, Users: users})
	}
	return out, nil
}

// UploadFile shares a local file the way Slack now requires, in three calls:
// files.getUploadURLExternal for a URL issued for the exact size, a POST of
// the bytes to that URL, and files.completeUploadExternal to put the file into
// the channel. The file is not shared anywhere until the last call succeeds.
func (w *webAPI) UploadFile(ctx context.Context, f FileUpload) (UploadedFile, error) {
	upload, err := w.client.GetUploadURLExternalContext(ctx, slack.GetUploadURLExternalParameters{
		FileName: f.Filename,
		FileSize: int(f.Size),
	})
	if err != nil {
		return UploadedFile{}, apiError("files.getUploadURLExternal", err)
	}

	file, err := os.Open(f.Path)
	if err != nil {
		return UploadedFile{}, fmt.Errorf("opening %s: %w", f.Path, err)
	}
	defer func() { _ = file.Close() }()

	if err := sendFile(ctx, w.httpClient, upload.UploadURL, w.token, f.Filename, file, f.Size); err != nil {
		return UploadedFile{}, fmt.Errorf("sending the file to the upload URL: %w", err)
	}

	// An empty title would be sent as one, so default it to the file name,
	// which is what Slack shows for a file uploaded without a title.
	title := f.Title
	if title == "" {
		title = f.Filename
	}
	done, err := w.client.CompleteUploadExternalContext(ctx, slack.CompleteUploadExternalParameters{
		Files:           []slack.FileSummary{{ID: upload.FileID, Title: title}},
		Channel:         f.Channel,
		ThreadTimestamp: f.ThreadTS,
		InitialComment:  f.InitialComment,
	})
	if err != nil {
		return UploadedFile{}, apiError("files.completeUploadExternal", err)
	}

	out := UploadedFile{ID: upload.FileID, Title: title}
	if len(done.Files) > 0 {
		out.ID, out.Title = done.Files[0].ID, done.Files[0].Title
	}
	return out, nil
}

// FileInfo looks a file up with files.info, which needs the files:read scope.
func (w *webAPI) FileInfo(ctx context.Context, fileID string) (File, error) {
	f, _, _, err := w.client.GetFileInfoContext(ctx, fileID, 0, 0)
	if err != nil {
		return File{}, apiError("files.info", err)
	}
	files := toFiles([]slack.File{*f})
	return files[0], nil
}

// DownloadFile fetches a url_private with the bot token. It checks the URL
// again here, beside the token, so no caller can hand it one that would send
// the token anywhere but files.slack.com.
func (w *webAPI) DownloadFile(ctx context.Context, rawURL string, dst io.Writer, limit int64) (FetchedFile, error) {
	if _, err := CheckDownloadURL(rawURL); err != nil {
		return FetchedFile{}, err
	}
	return fetchPrivateFile(ctx, w.httpClient, rawURL, w.token, dst, limit)
}

func (w *webAPI) Update(ctx context.Context, channel, ts, text string) error {
	if _, _, _, err := w.client.UpdateMessageContext(ctx, channel, ts, slack.MsgOptionText(text, false)); err != nil {
		return fmt.Errorf("chat.update: %w", err)
	}
	return nil
}

func (w *webAPI) Delete(ctx context.Context, channel, ts string) error {
	if _, _, err := w.client.DeleteMessageContext(ctx, channel, ts); err != nil {
		return fmt.Errorf("chat.delete: %w", err)
	}
	return nil
}

func (w *webAPI) React(ctx context.Context, channel, ts, emoji string) error {
	err := w.client.AddReactionContext(ctx, emoji, slack.NewRefToMessage(channel, ts))
	if err == nil {
		return nil
	}

	// The emoji already being on the message is the outcome the caller wanted,
	// and it is routine: the automatic receipt reaction and an explicit
	// slack_ack can easily pick the same emoji for the same message.
	var slackErr slack.SlackErrorResponse
	if errors.As(err, &slackErr) && slackErr.Err == "already_reacted" {
		return ErrAlreadyReacted
	}
	return fmt.Errorf("reactions.add: %w", err)
}

// apiError names the method that failed and marks the one failure a caller may
// want to answer with something other than an error: a scope the installation
// does not have. Slack reports that as `missing_scope`, and it stays true until
// somebody reinstalls the app, so the callers that can carry on without the
// call recognise it and do.
func apiError(method string, err error) error {
	var slackErr slack.SlackErrorResponse
	if errors.As(err, &slackErr) && slackErr.Err == "missing_scope" {
		return fmt.Errorf("%s: %w", method, ErrMissingScope)
	}
	return fmt.Errorf("%s: %w", method, err)
}

// permanentThreadErrors are the conversations.replies failures that will still
// be failures on the next attempt: the thread, its parent, or the channel is
// not there. Everything else — rate limits, timeouts, a Slack outage — is
// worth another go.
var permanentThreadErrors = map[string]bool{
	"thread_not_found":  true,
	"message_not_found": true,
	"channel_not_found": true,
	"not_in_channel":    true,
}

// socketModeStream translates socketmode events into StreamEvents.
//
// It applies the rules that hold everywhere — the owner wrote it, an app did
// not, it is plain text — and no others. Which conversations are open changes
// while the session runs, and the socket has no business knowing: the bridge
// decides what to do with each message, and drops what it has no use for.
type socketModeStream struct {
	events       chan StreamEvent
	interactions chan Interaction
	reactions    chan Reaction
	owner        string
	// reactionsDropped records that a reaction did not fit in the queue. It is
	// sticky and read by the wait, which passes it to the agent: a lost vote
	// that nobody is told about is a count quietly wrong, where one that is
	// reported is a slack_reactions call away from being right.
	reactionsDropped atomic.Bool
	// botUserID is this app's own user ID, learned when the connection opened.
	// It is here, rather than only on the bridge, so the receipt reactions the
	// bridge itself adds are discarded before they take space in the queue: a
	// catch-up can auto-ack hundreds of messages at once, and a colleague's
	// vote arriving behind that backlog would be the one that did not fit.
	botUserID string
	// dropped is set when an event could not be queued. It is sticky rather
	// than an event of its own because the queue being full is exactly when
	// a StreamDropped event would not fit either; the flag is converted into
	// one as soon as there is room.
	dropped atomic.Bool
	// externals is nil unless the operator asked for other people's messages.
	// What it carries are notices without text: no words but the owner's get
	// past the socket either way.
	externals     chan ExternalMessage
	externalScope *externalScope
	postedThreads atomic.Pointer[func(channel, threadTS string) bool]
	// externalsLost is where a message did not fit the queue.
	externalsLostMu sync.Mutex
	externalsLost   externalLoss
}

func (s *socketModeStream) Events() <-chan StreamEvent { return s.events }

func (s *socketModeStream) Interactions() <-chan Interaction { return s.interactions }

func (s *socketModeStream) Reactions() <-chan Reaction { return s.reactions }

// ReactionsDropped reports whether any reaction was lost since the last time it
// was asked, and clears the record. It is a question the wait asks on its way
// to handing a batch over.
func (s *socketModeStream) ReactionsDropped() bool { return s.reactionsDropped.Swap(false) }

func (s *socketModeStream) ExternalMessages() <-chan ExternalMessage { return s.externals }

func (s *socketModeStream) SetPostedThreads(posted func(channel, threadTS string) bool) {
	s.postedThreads.Store(&posted)
}

func (s *socketModeStream) LostExternalMessages() []string {
	s.externalsLostMu.Lock()
	defer s.externalsLostMu.Unlock()
	lost := s.externalsLost.list()
	s.externalsLost = externalLoss{}
	return lost
}

func (s *socketModeStream) consume(ctx context.Context, client *socketmode.Client) {
	// Deferred calls run in reverse, so events closes last. It is the channel
	// the bridge reports a disconnection from, and closing it last means the
	// others are already closed by the time anybody acts on it.
	defer close(s.events)
	defer close(s.interactions)
	defer close(s.reactions)
	if s.externals != nil {
		defer close(s.externals)
	}

	ack := func(req socketmode.Request) { _ = client.Ack(req) }

	for {
		s.flushDropped()

		select {
		case <-ctx.Done():
			return
		case evt, ok := <-client.Events:
			if !ok {
				return
			}
			s.handle(ack, evt)
		}
	}
}

// flushDropped turns a recorded overflow into a StreamDropped event once the
// consumer has made room, so the bridge still learns it needs to catch up.
func (s *socketModeStream) flushDropped() {
	if !s.dropped.Load() {
		return
	}
	select {
	case s.events <- StreamEvent{Kind: StreamDropped}:
		s.dropped.Store(false)
	default:
	}
}

// acker acknowledges one Socket Mode envelope. It is a function rather than
// the client itself so the translation below can be tested without a
// WebSocket, which is the whole of what handle needs the client for.
type acker func(req socketmode.Request)

func (s *socketModeStream) handle(ack acker, evt socketmode.Event) {
	switch evt.Type {
	case socketmode.EventTypeConnected:
		s.emit(StreamEvent{Kind: StreamConnected})

	case socketmode.EventTypeEventsAPI:
		api, ok := evt.Data.(slackevents.EventsAPIEvent)
		if !ok {
			return
		}
		// Slack retries anything it is not acknowledged for. Acknowledge
		// every events_api envelope, including those the owner filter
		// discards, so unrelated channel traffic is not redelivered.
		if evt.Request != nil {
			ack(*evt.Request)
		}

		if reaction, ok := toReaction(api.InnerEvent.Data); ok {
			// The bridge's own receipts are its own echo, and dropping them
			// here keeps them out of the queue entirely rather than only out
			// of the delivery.
			if reaction.User == "" || reaction.User != s.botUserID {
				s.emitReaction(reaction)
			}
			return
		}

		c, ok := toEventCandidate(api.InnerEvent.Data)
		if !ok {
			return
		}
		// The typed message event has no files field at all, so an upload
		// would otherwise arrive as a caption with nothing attached to it.
		if len(c.Files) == 0 && evt.Request != nil {
			c.Files = filesFromEnvelope(evt.Request.Payload)
		}
		// An empty channel accepts any: the bridge sorts out which conversation
		// this belongs to, and whether it belongs to one at all.
		msg, ok := accept(c, "", s.owner)
		if !ok {
			s.emitExternal(c)
			return
		}
		s.emit(StreamEvent{Kind: StreamMessage, Message: msg})

	case socketmode.EventTypeInteractive:
		// Acknowledge first and unconditionally, exactly as for events_api:
		// Slack redelivers anything it is not acknowledged for, and a click
		// this bridge has no use for would otherwise come back repeatedly.
		if evt.Request != nil {
			ack(*evt.Request)
		}

		cb, ok := evt.Data.(slack.InteractionCallback)
		if !ok || cb.Type != slack.InteractionTypeBlockActions {
			return
		}
		if len(cb.ActionCallback.BlockActions) == 0 {
			return
		}
		// A question has one button per option, so a click is one action.
		action := cb.ActionCallback.BlockActions[0]

		// Container carries the message the button lives on for block_actions;
		// Message is populated too, but only the container is guaranteed.
		channel := cb.Container.ChannelID
		if channel == "" {
			channel = cb.Channel.ID
		}
		messageTS := cb.Container.MessageTs
		if messageTS == "" {
			messageTS = cb.Message.Timestamp
		}

		s.emitInteraction(Interaction{
			User:      cb.User.ID,
			Channel:   channel,
			MessageTS: messageTS,
			BlockID:   action.BlockID,
			ActionID:  action.ActionID,
			Value:     action.Value,
		})

	case socketmode.EventTypeInvalidAuth:
		log.Printf("slack rejected the app-level token; check %s", EnvAppToken)

	default:
		// Slash commands, view submissions and the connection lifecycle
		// chatter are not part of the bridge.
		if evt.Request != nil && evt.Type != socketmode.EventTypeHello {
			ack(*evt.Request)
		}
	}
}

// toEventCandidate normalises the two events that can carry owner text.
//
// A message in a channel the app is in arrives as a message event; a message
// that mentions the app arrives as an app_mention as well, and in a channel
// subscribed to only for mentions it is the only one that arrives at all. Both
// are handled, and a message that produces both is deduplicated downstream by
// channel and timestamp like any other overlap.
//
// app_mention carries no subtype, which is correct: Slack only sends it for a
// real message, and the subtypes the relay rejects — edits, joins, bot posts —
// do not produce one.
func toEventCandidate(data any) (candidate, bool) {
	switch evt := data.(type) {
	case *slackevents.MessageEvent:
		return candidate{
			Channel:  evt.Channel,
			User:     evt.User,
			BotID:    evt.BotID,
			SubType:  evt.SubType,
			Text:     evt.Text,
			TS:       evt.TimeStamp,
			ThreadTS: evt.ThreadTimeStamp,
		}, true
	case *slackevents.AppMentionEvent:
		return candidate{
			Channel:  evt.Channel,
			User:     evt.User,
			BotID:    evt.BotID,
			Text:     evt.Text,
			TS:       evt.TimeStamp,
			ThreadTS: evt.ThreadTimeStamp,
			Files:    toFiles(evt.Files),
			// Slack also sends app_mention when an edit adds a mention.
			EditEvent: evt.Edited != nil,
		}, true
	default:
		return candidate{}, false
	}
}

// toReaction normalises the two reaction events into the bridge's own shape.
//
// No filtering happens here, for the same reason none happens for messages:
// which channels have a conversation open in them changes while the session
// runs, and the socket has no business knowing. It reports what Slack said and
// lets the bridge decide whether it is wanted.
//
// Only reactions on messages are translated. Slack puts emoji on files and
// file comments too, and those carry no channel and no message to answer, so
// there is nothing for an agent to do with one.
func toReaction(data any) (Reaction, bool) {
	switch evt := data.(type) {
	case *slackevents.ReactionAddedEvent:
		return reactionFromItem(evt.User, evt.Reaction, evt.EventTimestamp, evt.Item, true)
	case *slackevents.ReactionRemovedEvent:
		return reactionFromItem(evt.User, evt.Reaction, evt.EventTimestamp, evt.Item, false)
	default:
		return Reaction{}, false
	}
}

func reactionFromItem(user, emoji, eventTS string, item slackevents.Item, added bool) (Reaction, bool) {
	// All three matter. The type is what says this is a message rather than a
	// file or a file comment; the timestamp and the channel together are what
	// make it addressable, since a timestamp identifies a message only within
	// its channel. An item missing either is not something the agent can answer —
	// and one missing only the channel would be taken for the home channel,
	// which is a reaction reported in the wrong place.
	if item.Type != "message" || item.Timestamp == "" || item.Channel == "" {
		return Reaction{}, false
	}
	return Reaction{
		TS:       item.Timestamp,
		Channel:  item.Channel,
		User:     user,
		Reaction: emoji,
		Added:    added,
		EventTS:  eventTS,
	}, true
}

// filesFromEnvelope recovers a message's attachments from the raw Socket Mode
// envelope.
//
// It exists because slackevents.MessageEvent does not model the files array —
// app_mention does, but the message event a plain upload arrives as does not —
// so the typed event is the one place the bridge cannot see an attachment. The
// envelope carries the event JSON verbatim, files included, which is where the
// history path reads them from as well.
//
// Anything that is not a message envelope simply has no files to find: the
// payload of another envelope type may not even be an object, so a decode
// failure is an answer rather than an error.
func filesFromEnvelope(payload json.RawMessage) []File {
	if len(payload) == 0 {
		return nil
	}

	var envelope struct {
		Event struct {
			Files []slack.File `json:"files"`
		} `json:"event"`
	}
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return nil
	}
	return toFiles(envelope.Event.Files)
}

// emitInteraction queues a click on its own channel. There is no fallback if
// it does not fit: a click exists nowhere but this connection, so the loss is
// logged plainly rather than dressed up as a catch-up.
func (s *socketModeStream) emitInteraction(in Interaction) {
	select {
	case s.interactions <- in:
	default:
		log.Printf("dropped a button click because nothing was reading them; the question it answered will time out")
	}
}

// emitReaction queues an emoji on its own channel. Like a click it has no
// history to be recovered from, so an overflow is logged plainly — and unlike a
// click it can still be recovered deliberately, by asking reactions.get for the
// tally, which is what the message says to do.
func (s *socketModeStream) emitReaction(r Reaction) {
	select {
	case s.reactions <- r:
	default:
		// Once per outstanding marker, not once per lost reaction: the queue
		// fills under a burst, and a line of synchronous stderr for every event
		// in it would slow the socket down at exactly the wrong moment. Swap
		// reports whether this is the first loss since the agent was last told.
		if !s.reactionsDropped.Swap(true) {
			log.Printf("dropped a reaction because nothing was reading them; read the tally with slack_reactions if you are counting")
		}
	}
}

// emitExternal queues the notice of a message from somebody other than the
// owner, if the operator asked for those and it is addressed to the bot. An
// overflow is recorded for the wait to report, as it is for reactions.
func (s *socketModeStream) emitExternal(c candidate) {
	if s.externals == nil {
		return
	}
	scope := *s.externalScope
	if posted := s.postedThreads.Load(); posted != nil {
		scope.posted = *posted
	}
	m, ok := scope.classify(c, "")
	if !ok {
		return
	}
	select {
	case s.externals <- m:
	default:
		s.externalsLostMu.Lock()
		first := s.externalsLost.empty()
		s.externalsLost.add(m.Channel)
		s.externalsLostMu.Unlock()
		if first {
			log.Printf("dropped a message addressed to the bot because nothing was reading them; read the channel with slack_history")
		}
	}
}

// emit queues an event, recording an overflow rather than blocking the
// socketmode reader when nothing is consuming. A blocked reader would stall
// acknowledgements and make Slack redeliver, which is worse than a catch-up.
//
// Nothing is lost either way: the recorded overflow becomes a StreamDropped
// event as soon as the queue drains, and the bridge answers that by re-reading
// the window from conversations.history.
func (s *socketModeStream) emit(evt StreamEvent) {
	select {
	case s.events <- evt:
	default:
		log.Printf("live event buffer is full; falling back to history catch-up")
		s.dropped.Store(true)
	}
}
