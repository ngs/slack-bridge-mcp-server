package bridge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxDownloadBytes is the largest attachment slack_download will save. The
// point of the tool is to let the session open what the owner sent, and a file
// bigger than this is not something a session can read anyway; the cap keeps
// a mistaken call from filling the disk.
const MaxDownloadBytes int64 = 50 << 20

// SlackFileHost is the only host slack_download sends the bot token to. Every
// url_private Slack hands out lives there, and a URL anywhere else is refused
// before a request is made, so the token cannot be steered to another server.
const SlackFileHost = "files.slack.com"

// SlackSafeFileHost is where Slack redirects the download of some files, seen
// with a PDF, to a URL under safeFilePath whose query stands in for the token.
// Slack does not document it; it was observed in December 2026. The redirect is
// followed, without the token.
const SlackSafeFileHost = "slack-files.com"

// safeFilePath is the start of every path followed on SlackSafeFileHost.
const safeFilePath = "/files-pri-safe/"

// maxFilenameBytes bounds the saved file's name. Most file systems allow 255
// bytes for a name; staying below that leaves room for the -N suffix added
// when the name is already taken.
const maxFilenameBytes = 200

// ErrNotTheFile reports that Slack answered with something other than the
// attachment — a login page, or a redirect that is not followed. Slack does
// that when the app was installed without the files:read scope, though not only
// then, so it is its own error rather than an HTML file saved under the
// attachment's name, and it does not say why.
var ErrNotTheFile = errors.New("slack did not answer with the file")

// FileDownloader fetches an attachment the bridge can see. Like FileUploader it
// is reached by type assertion, so implementations of API from outside this
// repository keep compiling; what they lose is slack_download, which says so.
type FileDownloader interface {
	// FileInfo looks a file up by its ID (files.info), for a caller that has
	// the ID rather than the URL.
	FileInfo(ctx context.Context, fileID string) (File, error)
	// DownloadFile writes the bytes at rawURL to dst, authenticated with the
	// bot token, and stops with an error past limit bytes. It is only ever
	// handed a URL CheckDownloadURL accepted.
	DownloadFile(ctx context.Context, rawURL string, dst io.Writer, limit int64) (FetchedFile, error)
}

// FetchedFile is what the response said about the bytes it carried.
type FetchedFile struct {
	// ContentType is the response's Content-Type header, as sent.
	ContentType string
	Size        int64
}

// DownloadRequest names an attachment, by URL or by ID, and where to save it.
type DownloadRequest struct {
	// URL is a url_private as slack_wait and slack_history report it.
	URL string
	// FileID is the file's ID, for when that is what the caller has.
	FileID string
	// Dir is the directory to save into. Empty means a new directory under
	// the operating system's temporary directory.
	Dir string
}

// DownloadResult reports the saved file.
type DownloadResult struct {
	Path     string `json:"path"`
	Name     string `json:"name"`
	Size     int64  `json:"size"`
	Mimetype string `json:"mimetype,omitempty"`
}

// sameHost reports whether two host names are the same, ignoring the case of
// ASCII letters only. strings.EqualFold and strings.ToLower also fold some
// other characters into ASCII letters, and a name holding one of those is a
// different domain, so a host that is not all ASCII matches nothing.
func sameHost(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		if a[i] >= utf8.RuneSelf || b[i] >= utf8.RuneSelf || asciiLower(a[i]) != asciiLower(b[i]) {
			return false
		}
	}
	return true
}

func asciiLower(c byte) byte {
	if 'A' <= c && c <= 'Z' {
		return c + 'a' - 'A'
	}
	return c
}

// CheckDownloadURL accepts only an https URL on files.slack.com with nothing
// unusual about it — no credentials, no other port. It is the gate between a
// caller-supplied string and a request that carries the bot token.
func CheckDownloadURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("not a URL: %w", err)
	}
	if u.Scheme != "https" {
		return nil, fmt.Errorf("only https URLs on %s are downloaded, not %q", SlackFileHost, u.Scheme)
	}
	if u.User != nil {
		return nil, errors.New("a URL carrying credentials is not downloaded")
	}
	if !sameHost(u.Hostname(), SlackFileHost) {
		return nil, fmt.Errorf("only URLs on %s are downloaded, so the bot token goes nowhere else; this one is on %q", SlackFileHost, u.Hostname())
	}
	if p := u.Port(); p != "" && p != "443" {
		return nil, fmt.Errorf("only the standard https port is used, not %s", p)
	}
	return u, nil
}

// checkSafeRedirect accepts only the one redirect off files.slack.com that leads
// to the file: https, exactly slack-files.com, nothing unusual about the URL,
// and a path that stays under safeFilePath. Everything else, the login page
// included, is refused. Its errors name the host and never the query.
func checkSafeRedirect(u *url.URL) error {
	refuse := func(why string) error {
		return fmt.Errorf("%w: it redirected to %s, %s", ErrNotTheFile, u.Host, why)
	}
	if u.Hostname() == "" {
		return fmt.Errorf("%w: it redirected to a URL without a host", ErrNotTheFile)
	}
	if !sameHost(u.Hostname(), SlackSafeFileHost) {
		return fmt.Errorf("%w: it redirected to %s", ErrNotTheFile, u.Host)
	}
	if u.Scheme != "https" {
		return refuse("but not over https")
	}
	if u.User != nil {
		return refuse("with credentials in the URL")
	}
	if p := u.Port(); p != "" && p != "443" {
		return refuse("which is not the standard https port")
	}
	// u.Path is decoded, so an escaped ".." is caught here too.
	if !strings.HasPrefix(u.Path, safeFilePath) || path.Clean(u.Path) != u.Path || strings.Contains(u.Path, `\`) {
		return refuse("but not to a file under " + safeFilePath)
	}
	return nil
}

// SanitizeFilename turns a name Slack reported — which the person who uploaded
// the file chose — into one safe to create inside the target directory: only
// the last path element, no separators or characters Windows refuses, no
// control characters, no leading dots that would hide it or climb out, and
// short enough for any file system. What cannot be salvaged becomes "file".
func SanitizeFilename(name string) string {
	// Both separators count, whatever the platform: a name made on Windows
	// arrives with backslashes.
	if i := strings.LastIndexAny(name, `/\`); i >= 0 {
		name = name[i+1:]
	}

	var b strings.Builder
	for _, r := range name {
		switch {
		case r == utf8.RuneError, unicode.IsControl(r):
			continue
		case strings.ContainsRune(`<>:"|?*`, r):
			b.WriteRune('_')
		default:
			b.WriteRune(r)
		}
	}
	name = strings.TrimSpace(b.String())
	// Leading dots hide the file on Unix and make "." and ".." possible;
	// trailing dots and spaces are dropped by Windows, which would then save
	// it under a different name from the one reported.
	// Spaces are taken with the leading dots, so ". CON" cannot leave a
	// space in front of a device name.
	name = strings.TrimLeft(name, ". ")
	name = strings.TrimRight(name, ". ")
	if name == "" {
		return "file"
	}
	// The reserved-name check comes after shortening, since the cut can turn a
	// long name into one: "CON" and 197 spaces before ".txt" ends as CON.txt.
	// A name that starts with "_" is never reserved, and shortening keeps the
	// front of the name, so one more pass cannot bring it back.
	name = truncateFilename(name, maxFilenameBytes)
	if isWindowsReservedName(name) {
		name = truncateFilename("_"+name, maxFilenameBytes)
	}
	return name
}

// windowsReservedNames are the device names Windows will not create a file
// under: the console and its input and output, the printer, the auxiliary
// port, the null device, and the serial and parallel ports 0 to 9 plus the
// superscript ¹ ² ³, which Windows reads as the same ports.
var windowsReservedNames = func() map[string]bool {
	names := map[string]bool{"CON": true, "CONIN$": true, "CONOUT$": true, "PRN": true, "AUX": true, "NUL": true}
	for _, port := range []string{"COM", "LPT"} {
		for _, n := range []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "¹", "²", "³"} {
			names[port+n] = true
		}
	}
	return names
}()

// isWindowsReservedName reports a name Windows treats as a device rather than
// a file. Windows matches the part before the first dot, in any case, and
// ignores spaces and dots at its end, so "con.txt", "CON .txt", "NUL.tar.gz"
// and "COM¹ . log" are all devices.
func isWindowsReservedName(name string) bool {
	stem := name
	if i := strings.IndexByte(stem, '.'); i >= 0 {
		stem = stem[:i]
	}
	stem = strings.TrimRight(stem, " .")
	return windowsReservedNames[strings.ToUpper(stem)]
}

// truncateFilename shortens name to at most max bytes, keeping the extension
// when it is short enough to be one, and never cutting a character in half.
func truncateFilename(name string, max int) string {
	if len(name) <= max {
		return name
	}
	ext := filepath.Ext(name)
	if len(ext) > 16 {
		ext = ""
	}
	stem := strings.TrimSuffix(name, ext)
	budget := max - len(ext)
	for len(stem) > budget {
		_, size := utf8.DecodeLastRuneInString(stem)
		stem = stem[:len(stem)-size]
	}
	// The cut can land just after a dot or a space, which Windows drops from
	// the end of a name, so the file would be saved under a name other than
	// the one reported.
	stem = strings.TrimRight(stem, ". ")
	if stem == "" {
		stem = "file"
	}
	return stem + ext
}

// IsLoginPage reports whether a response that should have been the attachment
// is a web page instead. A Content-Type of text/html, or failing a useful one,
// bytes that sniff as HTML, is the sign — unless the attachment really is an
// HTML file, which its name or its mimetype says.
func IsLoginPage(contentType string, head []byte, name, mimetype string) bool {
	if expectsHTML(name, mimetype) {
		return false
	}
	mediaType, _, _ := mime.ParseMediaType(contentType)
	switch mediaType {
	case "text/html", "application/xhtml+xml":
		return true
	case "", "application/octet-stream":
		return strings.HasPrefix(http.DetectContentType(head), "text/html")
	}
	return false
}

func expectsHTML(name, mimetype string) bool {
	if mt, _, _ := mime.ParseMediaType(mimetype); mt == "text/html" || mt == "application/xhtml+xml" {
		return true
	}
	switch strings.ToLower(filepath.Ext(name)) {
	case ".html", ".htm", ".xhtml":
		return true
	}
	return false
}

// Download saves an attachment the owner sent to a local file and reports
// where. The bot token stays inside the connection: the caller gets a path,
// never the token, and the request carrying it only ever goes to
// files.slack.com.
func (b *Bridge) Download(ctx context.Context, req DownloadRequest) (DownloadResult, error) {
	if (req.URL == "") == (req.FileID == "") {
		return DownloadResult{}, errors.New("pass exactly one of url or file_id")
	}
	// A URL is checked before connecting, so a wrong one is answered without
	// opening a socket.
	if req.URL != "" {
		if _, err := CheckDownloadURL(req.URL); err != nil {
			return DownloadResult{}, err
		}
	}
	if req.Dir != "" {
		info, err := os.Stat(req.Dir)
		if err != nil {
			return DownloadResult{}, fmt.Errorf("the directory to save into: %w", err)
		}
		if !info.IsDir() {
			return DownloadResult{}, fmt.Errorf("%s is not a directory", req.Dir)
		}
	}

	api, _, err := b.apiForCall()
	if err != nil {
		return DownloadResult{}, err
	}
	downloader, ok := api.(FileDownloader)
	if !ok {
		return DownloadResult{}, errors.New("this Slack connection cannot download files")
	}

	var meta File
	// lookedUp is set once files.info has answered. It needs files:read just as
	// the download does, so after that a missing scope explains nothing.
	lookedUp := false
	rawURL := req.URL
	if req.FileID != "" {
		meta, err = downloader.FileInfo(ctx, req.FileID)
		if err != nil {
			if errors.Is(err, ErrMissingScope) {
				return DownloadResult{}, fmt.Errorf("%w: looking a file up needs the files:read bot scope; add it to the app and reinstall it", err)
			}
			return DownloadResult{}, err
		}
		lookedUp = true
		if meta.URLPrivate == "" {
			return DownloadResult{}, fmt.Errorf("slack reported no download URL for file %s", req.FileID)
		}
		if _, err := CheckDownloadURL(meta.URLPrivate); err != nil {
			return DownloadResult{}, fmt.Errorf("file %s: %w", req.FileID, err)
		}
		if int64(meta.Size) > MaxDownloadBytes {
			return DownloadResult{}, fmt.Errorf("file %s is %d bytes, over the %d byte limit for a download", req.FileID, meta.Size, MaxDownloadBytes)
		}
		rawURL = meta.URLPrivate
	}

	// rawName is kept beside the sanitized one: sanitizing can change the
	// extension (a file named ".html" loses its leading dot and with it the
	// extension), and the extension is one of the things that says an HTML
	// answer is the file itself, so either name saying HTML is enough.
	rawName := meta.Name
	if rawName == "" {
		rawName = filenameFromURL(rawURL)
	}
	name := SanitizeFilename(rawName)

	dir := req.Dir
	madeDir := false
	if dir == "" {
		dir, err = os.MkdirTemp("", "slack-download-")
		if err != nil {
			return DownloadResult{}, fmt.Errorf("making a directory to save into: %w", err)
		}
		madeDir = true
	}
	keep := false
	// A directory made for this download is removed again when the download
	// fails, so failures do not pile up empty directories in the temp dir.
	// The partial file is removed first (deferred later, so run earlier), and
	// os.Remove only takes a directory that is empty.
	defer func() {
		if madeDir && !keep {
			_ = os.Remove(dir)
		}
	}()
	dir, err = filepath.Abs(dir)
	if err != nil {
		return DownloadResult{}, err
	}

	// Every file operation goes through an os.Root on the directory, so no
	// name — the one Slack reported included — can reach outside it, even
	// through a symlink.
	root, err := os.OpenRoot(dir)
	if err != nil {
		return DownloadResult{}, fmt.Errorf("opening %s: %w", dir, err)
	}
	defer func() { _ = root.Close() }()

	// The bytes go to a hidden partial file first, so a failed or refused
	// download never leaves something under the attachment's name.
	part, partName, err := createPart(root)
	if err != nil {
		return DownloadResult{}, fmt.Errorf("creating a file in %s: %w", dir, err)
	}
	defer func() {
		if !keep {
			_ = root.Remove(partName)
		}
	}()

	fetched, err := downloader.DownloadFile(ctx, rawURL, part, MaxDownloadBytes)
	var head []byte
	if err == nil {
		head, err = readHead(part, 512)
	}
	if closeErr := part.Close(); err == nil && closeErr != nil {
		err = closeErr
	}
	if err != nil {
		if errors.Is(err, ErrNotTheFile) {
			return DownloadResult{}, fmt.Errorf("%w; %s", err, notTheFileHint(lookedUp))
		}
		return DownloadResult{}, err
	}
	// Either name saying HTML is enough: the reported one, or the sanitized one.
	isLoginPage := func() bool {
		return IsLoginPage(fetched.ContentType, head, rawName, meta.Mimetype) &&
			IsLoginPage(fetched.ContentType, head, name, meta.Mimetype)
	}
	if meta.Mimetype == "" && isLoginPage() {
		// Given only a URL, nothing yet says whether the attachment is HTML;
		// an email Slack stores, for one, is text/html under a name with no
		// extension. files.info knows, so it is asked before the answer is
		// called a login page. If it cannot answer — no files:read, which is
		// also when the login page comes back — the verdict stands.
		if id := fileIDFromURL(rawURL); id != "" {
			if info, err := downloader.FileInfo(ctx, id); err == nil {
				lookedUp = true
				meta.Mimetype = info.Mimetype
				if info.Name != "" {
					rawName = info.Name
				}
			}
		}
	}
	if isLoginPage() {
		return DownloadResult{}, fmt.Errorf("%w: it sent a web page (%s); %s", ErrNotTheFile, describeType(fetched.ContentType), notTheFileHint(lookedUp))
	}

	finalName, err := publish(root, partName, name)
	if err != nil {
		return DownloadResult{}, fmt.Errorf("saving into %s: %w", dir, err)
	}
	keep = true
	// The partial file is now a second name for the saved one, or already
	// gone if publish had to rename it.
	_ = root.Remove(partName)
	final := filepath.Join(dir, finalName)

	mimetype := meta.Mimetype
	if mimetype == "" {
		if mt, _, err := mime.ParseMediaType(fetched.ContentType); err == nil && mt != "application/octet-stream" {
			mimetype = mt
		} else {
			mimetype, _, _ = mime.ParseMediaType(http.DetectContentType(head))
		}
	}
	return DownloadResult{Path: final, Name: filepath.Base(final), Size: fetched.Size, Mimetype: mimetype}, nil
}

// notTheFileHint is what an ErrNotTheFile is reported with: a missing
// files:read as one possible reason, unless files.info has answered and so
// ruled it out.
func notTheFileHint(lookedUp bool) string {
	if lookedUp {
		return "files.info found the file, so a missing scope is not the reason"
	}
	return "one possible reason is that the app is missing the files:read bot scope — if it is, add it and reinstall the app"
}

// filenameFromURL takes the last element of a url_private's path, which is the
// file's name: https://files.slack.com/files-pri/T0-F0/report.pdf.
func filenameFromURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	base := path.Base(u.Path)
	if base == "." || base == "/" {
		return ""
	}
	return base
}

// publish gives the finished partial file its name, or name-1, name-2 and so
// on when that is taken, without ever replacing a file already there.
//
// It does so with a hard link, which fails rather than replaces when the name
// exists, so there is no moment between choosing a free name and taking it in
// which another process could put a file there and have it overwritten. The
// caller removes the partial file's own name afterwards.
//
// A file system without hard links falls back to claiming the name with an
// empty placeholder and renaming over it, which is only as safe as nothing
// else writing that name in between.
func publish(root *os.Root, partName, name string) (string, error) {
	ext := filepath.Ext(name)
	stem := strings.TrimSuffix(name, ext)
	for i := 0; i < 1000; i++ {
		candidate := name
		if i > 0 {
			candidate = stem + "-" + strconv.Itoa(i) + ext
		}
		err := root.Link(partName, candidate)
		if err == nil {
			return candidate, nil
		}
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return publishByRename(root, partName, name)
	}
	return "", fmt.Errorf("no free name for %s", name)
}

// publishByRename is publish for a file system without hard links.
func publishByRename(root *os.Root, partName, name string) (string, error) {
	finalName, err := claimName(root, name)
	if err != nil {
		return "", err
	}
	if err := root.Rename(partName, finalName); err != nil {
		_ = root.Remove(finalName)
		return "", fmt.Errorf("saving %s: %w", finalName, err)
	}
	return finalName, nil
}

// claimName creates an empty file under name in root, or under name-1, name-2
// and so on when it is taken, so a download never replaces a file already
// there. publishByRename then renames over only this placeholder.
func claimName(root *os.Root, name string) (string, error) {
	ext := filepath.Ext(name)
	stem := strings.TrimSuffix(name, ext)
	for i := 0; i < 1000; i++ {
		candidate := name
		if i > 0 {
			candidate = stem + "-" + strconv.Itoa(i) + ext
		}
		f, err := root.OpenFile(candidate, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			_ = f.Close()
			return candidate, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return "", fmt.Errorf("creating %s: %w", candidate, err)
		}
	}
	return "", fmt.Errorf("no free name for %s", name)
}

// createPart creates the hidden partial file a download is written to, under
// a random name nothing else will pick.
func createPart(root *os.Root) (*os.File, string, error) {
	for i := 0; i < 10; i++ {
		var r [8]byte
		if _, err := rand.Read(r[:]); err != nil {
			return nil, "", err
		}
		name := ".slack-download-" + hex.EncodeToString(r[:]) + ".part"
		f, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			return f, name, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, "", err
		}
	}
	return nil, "", errors.New("no free name for a partial file")
}

// readHead reads up to n bytes from the start of f, which is still open from
// the download, for sniffing what it holds.
func readHead(f *os.File, n int) ([]byte, error) {
	buf := make([]byte, n)
	read, err := f.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return buf[:read], nil
}

func describeType(contentType string) string {
	if contentType == "" {
		return "no Content-Type"
	}
	return contentType
}

// errTooLarge marks a body that ran past the limit.
var errTooLarge = errors.New("the file is over the download limit")

// withoutQuery takes the URL net/http puts in front of its errors back out, and
// removes everything after the first "?" in what is left. The query of a URL
// Slack redirects to can stand in for a credential, and an error is shown to the
// session. errors.Is still finds what the error wraps.
func withoutQuery(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		err = urlErr.Err
	}
	// A Location header net/http cannot parse is quoted inside the error
	// itself. Where its query ends cannot be told reliably, so the rest of the
	// text goes with it.
	if text, _, found := strings.Cut(err.Error(), "?"); found {
		return &redactedError{text: text + "?[query removed]", err: err}
	}
	return err
}

// redactedError is err under a text that is safe to show.
type redactedError struct {
	text string
	err  error
}

func (e *redactedError) Error() string { return e.text }
func (e *redactedError) Unwrap() error { return e.err }

// fetchPrivateFile GETs rawURL with the token as a bearer credential and copies
// at most limit bytes of a 200 answer to dst.
//
// With the token it follows a redirect only within the original host and
// scheme. Of the redirects to another host, the one checkSafeRedirect accepts is
// fetched by a separate request that carries no token. Any other is not
// followed: Slack sends a request it will not serve towards its login page, and
// following that would save the page as the file, so it is reported as
// ErrNotTheFile.
func fetchPrivateFile(ctx context.Context, client *http.Client, rawURL, token string, dst io.Writer, limit int64) (FetchedFile, error) {
	if client == nil {
		client = http.DefaultClient
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return FetchedFile{}, withoutQuery(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)

	host, scheme := req.URL.Host, req.URL.Scheme
	var safe *url.URL
	bounded := *client
	bounded.CheckRedirect = func(r *http.Request, via []*http.Request) error {
		if !sameHost(r.URL.Host, host) {
			if err := checkSafeRedirect(r.URL); err != nil {
				return err
			}
			safe = r.URL
			return http.ErrUseLastResponse
		}
		// Go keeps the Authorization header on a same-host redirect, so a
		// change of scheme would send the token in the clear over http.
		if !strings.EqualFold(r.URL.Scheme, scheme) {
			return fmt.Errorf("refusing a redirect from %s to %s, which would send the token over it", scheme, r.URL.Scheme)
		}
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		return nil
	}

	resp, err := bounded.Do(req)
	if err != nil {
		return FetchedFile{}, withoutQuery(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if safe != nil {
		return fetchSafeFile(ctx, client, safe, dst, limit)
	}
	return copyFile(resp, dst, limit)
}

// fetchSafeFile GETs a URL checkSafeRedirect accepted. The request and the
// client are new ones, so neither the token nor a cookie can come along, and no
// further redirect is followed.
func fetchSafeFile(ctx context.Context, client *http.Client, u *url.URL, dst io.Writer, limit int64) (FetchedFile, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return FetchedFile{}, withoutQuery(err)
	}
	bare := &http.Client{
		Transport:     client.Transport,
		Timeout:       client.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := bare.Do(req)
	if err != nil {
		return FetchedFile{}, withoutQuery(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return FetchedFile{}, fmt.Errorf("%w: it redirected to %s, which answered %s instead of the file", ErrNotTheFile, u.Host, resp.Status)
	}
	return copyFile(resp, dst, limit)
}

// copyFile copies at most limit bytes of a 200 answer to dst.
func copyFile(resp *http.Response, dst io.Writer, limit int64) (FetchedFile, error) {
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return FetchedFile{}, fmt.Errorf("the file URL answered %s", resp.Status)
	}
	if resp.ContentLength > limit {
		return FetchedFile{}, fmt.Errorf("%w: %d bytes, over the %d byte limit", errTooLarge, resp.ContentLength, limit)
	}

	n, err := io.Copy(dst, io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return FetchedFile{}, fmt.Errorf("reading the file: %w", err)
	}
	if n > limit {
		return FetchedFile{}, fmt.Errorf("%w: over %d bytes", errTooLarge, limit)
	}
	return FetchedFile{ContentType: resp.Header.Get("Content-Type"), Size: n}, nil
}

// fileIDFromURL takes the file ID out of a url_private, whose path names the
// team and the file together: /files-pri/T0TEAM-F0FILE/name. It returns ""
// for a path of any other shape.
func fileIDFromURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	parts := strings.Split(strings.TrimPrefix(u.Path, "/"), "/")
	if len(parts) < 2 || parts[0] != "files-pri" {
		return ""
	}
	i := strings.LastIndexByte(parts[1], '-')
	if i < 0 {
		return ""
	}
	id := parts[1][i+1:]
	if len(id) < 2 || id[0] != 'F' {
		return ""
	}
	return id
}
