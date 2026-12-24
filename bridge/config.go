package bridge

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Environment variable names. These are the only configuration surface in v1;
// there is no config file and no command-line flags beyond --version.
const (
	EnvBotToken = "SLACK_BOT_TOKEN"
	EnvAppToken = "SLACK_APP_TOKEN"
	EnvChannel  = "SLACK_BRIDGE_CHANNEL"
	EnvOwner    = "SLACK_BRIDGE_OWNER"

	EnvIndicator         = "SLACK_BRIDGE_INDICATOR"
	EnvIndicatorGrace    = "SLACK_BRIDGE_INDICATOR_GRACE"
	EnvIndicatorInterval = "SLACK_BRIDGE_INDICATOR_INTERVAL"

	EnvAutoAck      = "SLACK_BRIDGE_AUTO_ACK"
	EnvAutoAckEmoji = "SLACK_BRIDGE_AUTO_ACK_EMOJI"

	EnvExternalMessages = "SLACK_BRIDGE_EXTERNAL_MESSAGES"
	EnvExternalChannels = "SLACK_BRIDGE_EXTERNAL_CHANNELS"
)

// DefaultAutoAckEmoji is the receipt reaction. Eyes reads as "I have seen
// this and I am looking at it", which is exactly what the server can honestly
// claim on the agent's behalf the moment a message is handed over.
const DefaultAutoAckEmoji = "eyes"

// Config is the resolved environment configuration.
type Config struct {
	// BotToken is a bot user OAuth token (xoxb-...) used for the Web API.
	BotToken string
	// AppToken is an app-level token (xapp-...) with connections:write, used
	// to open the Socket Mode WebSocket.
	AppToken string
	// Channel is the Slack channel ID the bridge is bound to.
	Channel string
	// Owner is the Slack user ID whose messages are relayed. Messages from
	// anyone else in the channel are ignored.
	Owner string
	// StateDir holds state.json and the lock file. Empty means the default
	// location under the user's config directory.
	StateDir string

	// IndicatorDisabled turns the "⏳ Working…" message off. The field is
	// phrased negatively on purpose: the zero Config, which the tests and any
	// programmatic caller build, then has the indicator enabled, matching the
	// documented default.
	IndicatorDisabled bool
	// IndicatorGrace is how long the agent may take before the indicator is
	// posted at all. Zero means DefaultIndicatorGrace.
	IndicatorGrace time.Duration
	// IndicatorInterval is the gap between chat.update ticks. Zero means
	// DefaultIndicatorInterval.
	IndicatorInterval time.Duration

	// AutoAckDisabled turns off the receipt reaction the server adds to every
	// message slack_wait hands over. Negative for the same reason as
	// IndicatorDisabled: the zero Config matches the documented default.
	AutoAckDisabled bool
	// AutoAckEmoji is the receipt reaction's emoji name, without colons. Empty
	// means DefaultAutoAckEmoji.
	AutoAckEmoji string

	// ExternalMessages makes slack_wait report other people's messages that are
	// addressed to the bot — mentions, and replies in threads it has posted in —
	// apart from the owner's and without their text. Off unless asked for.
	ExternalMessages bool
	// ExternalChannels limits that to these channel IDs. Nil means every
	// channel the bot is in; empty means none.
	ExternalChannels []string
}

// LoadConfig reads the configuration from the process environment. It never
// fails: a Config with empty fields is returned so that the server can start
// and report the problem through slack_status. Call Validate before using the
// values.
func LoadConfig() Config {
	return Config{
		BotToken: strings.TrimSpace(os.Getenv(EnvBotToken)),
		AppToken: strings.TrimSpace(os.Getenv(EnvAppToken)),
		Channel:  strings.TrimSpace(os.Getenv(EnvChannel)),
		Owner:    strings.TrimSpace(os.Getenv(EnvOwner)),
		StateDir: strings.TrimSpace(os.Getenv("SLACK_BRIDGE_STATE_DIR")),

		IndicatorDisabled: switchedOff(os.Getenv(EnvIndicator)),
		IndicatorGrace: durationSetting(
			EnvIndicatorGrace, DefaultIndicatorGrace, MinIndicatorGrace, MaxIndicatorGrace),
		IndicatorInterval: durationSetting(
			EnvIndicatorInterval, DefaultIndicatorInterval, MinIndicatorInterval, MaxIndicatorInterval),

		AutoAckDisabled: switchedOff(os.Getenv(EnvAutoAck)),
		AutoAckEmoji:    emojiName(os.Getenv(EnvAutoAckEmoji)),

		ExternalMessages: switchedOn(EnvExternalMessages),
		ExternalChannels: channelList(EnvExternalChannels),
	}
}

// emojiName normalises an emoji setting to the bare name Slack's API wants.
// People write the reaction the way they type it in Slack, colons and all, and
// reactions.add rejects that form.
func emojiName(value string) string {
	return strings.Trim(strings.TrimSpace(value), ":")
}

// switchedOff reads an on/off switch. Only the documented "off" and the
// obvious synonyms turn a feature off; anything else, including a typo, leaves
// the default in place, because silently losing a feature is worse than
// ignoring a value nobody meant.
func switchedOff(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "off", "false", "0", "no":
		return true
	default:
		return false
	}
}

// switchedOn reads a switch for a feature that is off by default. Only the
// documented "on" and its synonyms turn it on; anything unrecognised leaves it
// off and says so on stderr, since whoever set it presumably wanted something.
func switchedOn(name string) bool {
	raw := os.Getenv(name)
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "on", "true", "1", "yes":
		return true
	case "":
		return false
	}
	if !switchedOff(raw) {
		log.Printf("%s = %s is not on or off; leaving it off", name, logSafe(raw, maxLoggedValue))
	}
	return false
}

// channelList reads an optional list of channel IDs, separated by commas or
// spaces. An entry that is not one, a channel name for instance, is left out
// with a note on stderr. A list with nothing usable in it allows no channel
// rather than every channel: whoever wrote it meant to limit something.
func channelList(name string) []string {
	raw := os.Getenv(name)
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	channels := []string{}
	for _, id := range strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || unicode.IsSpace(r) }) {
		if !channelIDForm.MatchString(id) {
			log.Printf("%s: %s is not a channel ID; ignoring it", name, logSafe(id, maxLoggedValue))
			continue
		}
		channels = append(channels, id)
	}
	return channels
}

// externalChannelAllowed reports whether ExternalChannels lets a channel in.
func (c Config) externalChannelAllowed(channel string) bool {
	return c.ExternalChannels == nil || slices.Contains(c.ExternalChannels, channel)
}

// durationSetting reads an optional number of seconds, falling back to the
// default and saying so on stderr rather than refusing to start. These settings
// are never required, so a bad value must not be able to break a session.
func durationSetting(name string, fallback, lowest, highest time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}

	seconds, err := strconv.Atoi(raw)
	if err != nil || seconds <= 0 {
		// The value is whatever was in the environment, so it is sanitized
		// before it reaches a log line.
		log.Printf("%s = %s is not a positive number of seconds; using %s",
			name, logSafe(raw, maxLoggedValue), fallback)
		return fallback
	}

	// Clamp while the value is still a count of seconds. Converting first
	// multiplies by a billion, and a large enough number overflows
	// time.Duration into a negative value, which would then clamp to the
	// minimum — the opposite of what someone asking for a very long interval
	// meant.
	if seconds <= int(lowest/time.Second) {
		return lowest
	}
	if seconds >= int(highest/time.Second) {
		return highest
	}
	return time.Duration(seconds) * time.Second
}

// indicatorTimings resolves the durations actually used, so a Config built in
// code rather than from the environment still gets the documented defaults
// instead of a zero grace period that would post immediately.
func (c Config) indicatorTimings() (grace, interval time.Duration) {
	grace, interval = c.IndicatorGrace, c.IndicatorInterval
	if grace <= 0 {
		grace = DefaultIndicatorGrace
	}
	if interval <= 0 {
		interval = DefaultIndicatorInterval
	}
	return grace, interval
}

// autoAckEmoji resolves the reaction actually used, so a Config built in code
// rather than from the environment still gets the documented default instead
// of an empty emoji name reactions.add would refuse.
func (c Config) autoAckEmoji() string {
	if c.AutoAckEmoji == "" {
		return DefaultAutoAckEmoji
	}
	return c.AutoAckEmoji
}

// MissingVars lists the required environment variables that are unset or
// empty, in a stable order.
func (c Config) MissingVars() []string {
	var missing []string
	for _, v := range []struct {
		name  string
		value string
	}{
		{EnvBotToken, c.BotToken},
		{EnvAppToken, c.AppToken},
		{EnvChannel, c.Channel},
		{EnvOwner, c.Owner},
	} {
		if v.value == "" {
			missing = append(missing, v.name)
		}
	}
	return missing
}

// Validate reports whether the configuration is usable, naming every missing
// variable so the operator does not have to discover them one at a time.
func (c Config) Validate() error {
	missing := c.MissingVars()
	if len(missing) == 0 {
		return nil
	}
	if len(missing) == 1 {
		return fmt.Errorf("%s is not set", missing[0])
	}
	return fmt.Errorf("%s are not set", strings.Join(missing, ", "))
}

// ResolveStateDir returns the directory holding state.json and the lock file.
// The default is ~/.config/slack-bridge, honouring XDG_CONFIG_HOME. This is
// spelled out rather than delegated to os.UserConfigDir because that returns
// ~/Library/Application Support on macOS, and the bridge should keep the same
// path on every platform the owner runs a resident session on.
func (c Config) ResolveStateDir() (string, error) {
	if c.StateDir != "" {
		return c.StateDir, nil
	}
	if xdg := strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")); xdg != "" {
		return filepath.Join(xdg, "slack-bridge"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("cannot determine the home directory: %w", err)
	}
	return filepath.Join(home, ".config", "slack-bridge"), nil
}
