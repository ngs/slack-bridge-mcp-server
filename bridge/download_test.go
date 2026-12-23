package bridge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

const testFileURL = "https://files.slack.com/files-pri/T0TEAM-F0FILE/screen%20shot.png"

// servedFile is what downloadingAPI answers for one URL.
type servedFile struct {
	contentType string
	body        string
	err         error
}

// downloadingAPI is a fakeAPI that can also download, the way webAPI can. It
// stands in for the network: each URL answers with what the test put there.
type downloadingAPI struct {
	*fakeAPI
	mu      sync.Mutex
	files   map[string]servedFile
	infos   map[string]File
	infoErr error
	fetched []string
}

func (d *downloadingAPI) FileInfo(_ context.Context, fileID string) (File, error) {
	if d.infoErr != nil {
		return File{}, d.infoErr
	}
	f, ok := d.infos[fileID]
	if !ok {
		return File{}, errors.New("files.info: file_not_found")
	}
	return f, nil
}

func (d *downloadingAPI) DownloadFile(_ context.Context, rawURL string, dst io.Writer, limit int64) (FetchedFile, error) {
	d.mu.Lock()
	d.fetched = append(d.fetched, rawURL)
	d.mu.Unlock()
	f, ok := d.files[rawURL]
	if !ok {
		return FetchedFile{}, fmt.Errorf("no file at %s", rawURL)
	}
	if f.err != nil {
		return FetchedFile{}, f.err
	}
	if int64(len(f.body)) > limit {
		return FetchedFile{}, errTooLarge
	}
	n, err := io.WriteString(dst, f.body)
	return FetchedFile{ContentType: f.contentType, Size: int64(n)}, err
}

func dirEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func TestCheckDownloadURL(t *testing.T) {
	cases := map[string]struct {
		url string
		ok  bool
	}{
		"url_private":          {"https://files.slack.com/files-pri/T0-F0/a.png", true},
		"upper-case host":      {"https://FILES.SLACK.COM/files-pri/T0-F0/a.png", true},
		"explicit 443":         {"https://files.slack.com:443/files-pri/T0-F0/a.png", true},
		"http":                 {"http://files.slack.com/files-pri/T0-F0/a.png", false},
		"another host":         {"https://attacker.example/files-pri/T0-F0/a.png", false},
		"slack.com":            {"https://slack.com/files-pri/T0-F0/a.png", false},
		"lookalike suffix":     {"https://files.slack.com.attacker.example/a.png", false},
		"subdomain of files":   {"https://x.files.slack.com/a.png", false},
		"credentials":          {"https://user:pass@files.slack.com/a.png", false},
		"credentials to steer": {"https://files.slack.com@attacker.example/a.png", false},
		"other port":           {"https://files.slack.com:8443/a.png", false},
		"no scheme":            {"files.slack.com/a.png", false},
		"empty":                {"", false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := CheckDownloadURL(tc.url)
			if (err == nil) != tc.ok {
				t.Errorf("CheckDownloadURL(%q) error = %v, want ok=%v", tc.url, err, tc.ok)
			}
		})
	}
}

func TestSanitizeFilename(t *testing.T) {
	long := strings.Repeat("あ", 100) + ".png" // 300 bytes of stem
	cases := map[string]struct {
		in, want string
	}{
		"plain":              {"image.png", "image.png"},
		"spaces kept":        {"screen shot.png", "screen shot.png"},
		"unix path":          {"../../etc/passwd", "passwd"},
		"windows path":       {`..\..\evil.exe`, "evil.exe"},
		"dot dot":            {"..", "file"},
		"leading dots":       {"...hidden", "hidden"},
		"trailing dot space": {"report. ", "report"},
		"windows chars":      {`a<b>c:d"e|f?g*h.txt`, "a_b_c_d_e_f_g_h.txt"},
		"control chars":      {"a\x00b\nc\x7f.txt", "abc.txt"},
		"empty":              {"", "file"},
		"only slashes":       {"///", "file"},
		"reserved device":    {"CON.txt", "_CON.txt"},
		"reserved com":       {"com1", "_com1"},
		"not reserved":       {"COM10.txt", "COM10.txt"},
		"reserved com0":      {"com0.log", "_com0.log"},
		"reserved lpt9":      {"LPT9", "_LPT9"},
		"superscript com":    {"COM¹.txt", "_COM¹.txt"},
		"superscript lpt":    {"lpt³", "_lpt³"},
		"superscript pair":   {"COM¹²", "COM¹²"},
		"japanese":           {"議事録.pdf", "議事録.pdf"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := SanitizeFilename(tc.in); got != tc.want {
				t.Errorf("SanitizeFilename(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}

	got := SanitizeFilename(long)
	if len(got) > maxFilenameBytes || !strings.HasSuffix(got, ".png") || !strings.HasPrefix(got, "あ") {
		t.Errorf("SanitizeFilename(long) = %q (%d bytes), want at most %d bytes keeping .png", got, len(got), maxFilenameBytes)
	}
	if !strings.HasPrefix(strings.TrimSuffix(got, ".png"), strings.Repeat("あ", (len(got)-4)/3)) {
		t.Errorf("SanitizeFilename(long) = %q cut a character in half", got)
	}
}

func TestIsLoginPage(t *testing.T) {
	html := []byte("<!DOCTYPE html><html><head><title>Slack</title>")
	png := []byte("\x89PNG\r\n\x1a\n")
	cases := map[string]struct {
		contentType string
		head        []byte
		name, mime  string
		want        bool
	}{
		"html for a png":          {"text/html; charset=utf-8", html, "a.png", "image/png", true},
		"html for unknown":        {"text/html", html, "a", "", true},
		"sniffed html":            {"", html, "a.png", "", true},
		"sniffed html as binary":  {"application/octet-stream", html, "a.png", "", true},
		"real png":                {"image/png", png, "a.png", "image/png", false},
		"png with no type":        {"", png, "a.png", "", false},
		"real html by name":       {"text/html", html, "page.html", "", false},
		"real html by mimetype":   {"text/html", html, "page", "text/html", false},
		"plain text":              {"text/plain", []byte("hello"), "a.txt", "text/plain", false},
		"text that is not a page": {"application/octet-stream", []byte("hello"), "a.bin", "", false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := IsLoginPage(tc.contentType, tc.head, tc.name, tc.mime); got != tc.want {
				t.Errorf("IsLoginPage(%q, %q, %q, %q) = %v, want %v", tc.contentType, tc.head, tc.name, tc.mime, got, tc.want)
			}
		})
	}
}

func TestDownloadSavesTheFileUnderItsOwnName(t *testing.T) {
	api := &downloadingAPI{fakeAPI: &fakeAPI{}, files: map[string]servedFile{
		testFileURL: {contentType: "image/png", body: "\x89PNG\r\n\x1a\nbytes"},
	}}
	b := newUploadBridge(t, api)
	dir := t.TempDir()

	got, err := b.Download(context.Background(), DownloadRequest{URL: testFileURL, Dir: dir})
	if err != nil {
		t.Fatalf("Download() error = %v", err)
	}
	want := filepath.Join(dir, "screen shot.png")
	if got.Path != want || got.Name != "screen shot.png" || got.Size != 13 || got.Mimetype != "image/png" {
		t.Errorf("Download() = %+v, want %s, 13 bytes of image/png", got, want)
	}
	raw, err := os.ReadFile(got.Path)
	if err != nil || string(raw) != "\x89PNG\r\n\x1a\nbytes" {
		t.Errorf("saved %q (%v), want the served bytes", raw, err)
	}
	if names := dirEntries(t, dir); len(names) != 1 {
		t.Errorf("dir holds %v, want only the saved file", names)
	}
}

// A second download of the same name goes beside the first, never over it.
func TestDownloadNeverReplacesAnExistingFile(t *testing.T) {
	api := &downloadingAPI{fakeAPI: &fakeAPI{}, files: map[string]servedFile{
		testFileURL: {contentType: "image/png", body: "new"},
	}}
	b := newUploadBridge(t, api)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "screen shot.png"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := b.Download(context.Background(), DownloadRequest{URL: testFileURL, Dir: dir})
	if err != nil {
		t.Fatalf("Download() error = %v", err)
	}
	if got.Name != "screen shot-1.png" {
		t.Errorf("Download() saved as %q, want screen shot-1.png", got.Name)
	}
	if raw, _ := os.ReadFile(filepath.Join(dir, "screen shot.png")); string(raw) != "old" {
		t.Errorf("the existing file now holds %q, want it untouched", raw)
	}
}

// Without a dir the file goes to a new directory of its own under the
// temporary directory.
func TestDownloadDefaultsToANewTemporaryDirectory(t *testing.T) {
	api := &downloadingAPI{fakeAPI: &fakeAPI{}, files: map[string]servedFile{
		testFileURL: {contentType: "image/png", body: "png"},
	}}
	b := newUploadBridge(t, api)

	got, err := b.Download(context.Background(), DownloadRequest{URL: testFileURL})
	if err != nil {
		t.Fatalf("Download() error = %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(filepath.Dir(got.Path)) })
	if !filepath.IsAbs(got.Path) || !strings.HasPrefix(filepath.Base(filepath.Dir(got.Path)), "slack-download-") {
		t.Errorf("Download() saved to %s, want an absolute path in a new slack-download-* directory", got.Path)
	}
}

// A login page is what Slack sends without files:read. It is not saved under
// the attachment's name; the error names the scope as a possible reason.
func TestDownloadRefusesALoginPage(t *testing.T) {
	api := &downloadingAPI{fakeAPI: &fakeAPI{}, files: map[string]servedFile{
		testFileURL: {contentType: "text/html; charset=utf-8", body: "<!DOCTYPE html><html><title>Slack</title></html>"},
	}}
	b := newUploadBridge(t, api)
	dir := t.TempDir()

	_, err := b.Download(context.Background(), DownloadRequest{URL: testFileURL, Dir: dir})
	if !errors.Is(err, ErrNotTheFile) || !strings.Contains(err.Error(), "files:read") {
		t.Fatalf("Download() error = %v, want ErrNotTheFile naming files:read", err)
	}
	if names := dirEntries(t, dir); len(names) != 0 {
		t.Errorf("dir holds %v after a login page, want nothing", names)
	}
}

// A redirect away from files.slack.com, reported by the connection, gets the
// same explanation, and keeps the host it went to.
func TestDownloadExplainsARedirectAway(t *testing.T) {
	api := &downloadingAPI{fakeAPI: &fakeAPI{}, files: map[string]servedFile{
		testFileURL: {err: fmt.Errorf("%w: it redirected to slack.com", ErrNotTheFile)},
	}}
	b := newUploadBridge(t, api)
	dir := t.TempDir()

	_, err := b.Download(context.Background(), DownloadRequest{URL: testFileURL, Dir: dir})
	if !errors.Is(err, ErrNotTheFile) || !strings.Contains(err.Error(), "files:read") {
		t.Fatalf("Download() error = %v, want ErrNotTheFile naming files:read", err)
	}
	if names := dirEntries(t, dir); len(names) != 0 {
		t.Errorf("dir holds %v after a failed download, want nothing", names)
	}
}

// Everything wrong with the request is answered before connecting.
// Once files.info has answered, the app has files:read, so the error must not
// send anybody off to add it.
func TestDownloadDoesNotBlameTheScopeAfterFileInfoAnswered(t *testing.T) {
	info := map[string]File{"F0FILE": {Name: "report.pdf", Mimetype: "application/pdf", URLPrivate: testFileURL}}
	login := servedFile{contentType: "text/html", body: "<!DOCTYPE html><html></html>"}
	redirect := servedFile{err: fmt.Errorf("%w: it redirected to slack.com", ErrNotTheFile)}
	cases := map[string]struct {
		req    DownloadRequest
		served servedFile
		want   string
	}{
		"redirect, by file_id":              {DownloadRequest{FileID: "F0FILE"}, redirect, "slack.com"},
		"login page, by file_id":            {DownloadRequest{FileID: "F0FILE"}, login, "text/html"},
		"login page, by url then looked up": {DownloadRequest{URL: testFileURL}, login, "text/html"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			api := &downloadingAPI{fakeAPI: &fakeAPI{}, infos: info, files: map[string]servedFile{testFileURL: tc.served}}
			b := newUploadBridge(t, api)
			req := tc.req
			req.Dir = t.TempDir()

			_, err := b.Download(context.Background(), req)
			if !errors.Is(err, ErrNotTheFile) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Download() error = %v, want ErrNotTheFile mentioning %q", err, tc.want)
			}
			if strings.Contains(err.Error(), "files:read") {
				t.Errorf("Download() error = %q, which blames a scope the app has", err)
			}
		})
	}
}

func TestDownloadRejectsBadRequestsBeforeConnecting(t *testing.T) {
	notADir := writeTemp(t, "f.txt", "x")
	cases := map[string]struct {
		req  DownloadRequest
		want string
	}{
		"neither":      {DownloadRequest{}, "exactly one"},
		"both":         {DownloadRequest{URL: testFileURL, FileID: "F1"}, "exactly one"},
		"foreign host": {DownloadRequest{URL: "https://attacker.example/x.png"}, "files.slack.com"},
		"http":         {DownloadRequest{URL: "http://files.slack.com/x.png"}, "https"},
		"missing dir":  {DownloadRequest{URL: testFileURL, Dir: filepath.Join(t.TempDir(), "nope")}, "directory"},
		"dir is file":  {DownloadRequest{URL: testFileURL, Dir: notADir}, "not a directory"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			api := &downloadingAPI{fakeAPI: &fakeAPI{}}
			connector := &apiConnector{api: api}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			b := New(ctx, testConfig(t), connector)
			defer func() { _ = b.Close() }()

			_, err := b.Download(context.Background(), tc.req)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Download(%+v) error = %v, want one mentioning %q", tc.req, err, tc.want)
			}
			if len(api.fetched) != 0 || connector.connectCount() != 0 {
				t.Errorf("a bad request reached Slack: %d fetches, %d connects", len(api.fetched), connector.connectCount())
			}
		})
	}
}

// A file ID is looked up for its URL, name and mimetype.
func TestDownloadByFileID(t *testing.T) {
	api := &downloadingAPI{
		fakeAPI: &fakeAPI{},
		infos: map[string]File{"F0FILE": {
			ID: "F0FILE", Name: "../report.pdf", Mimetype: "application/pdf", Size: 3, URLPrivate: testFileURL,
		}},
		files: map[string]servedFile{testFileURL: {contentType: "application/octet-stream", body: "pdf"}},
	}
	b := newUploadBridge(t, api)
	dir := t.TempDir()

	got, err := b.Download(context.Background(), DownloadRequest{FileID: "F0FILE", Dir: dir})
	if err != nil {
		t.Fatalf("Download() error = %v", err)
	}
	if got.Path != filepath.Join(dir, "report.pdf") || got.Mimetype != "application/pdf" {
		t.Errorf("Download() = %+v, want report.pdf in %s as application/pdf", got, dir)
	}
}

// A URL that files.info reports is checked like one passed in, and a size it
// reports over the limit is refused before fetching.
func TestDownloadByFileIDChecksWhatSlackReports(t *testing.T) {
	cases := map[string]struct {
		info File
		want string
	}{
		"foreign url": {File{Name: "a.png", URLPrivate: "https://attacker.example/a.png"}, "files.slack.com"},
		"no url":      {File{Name: "a.png"}, "no download URL"},
		"too large":   {File{Name: "a.png", URLPrivate: testFileURL, Size: int(MaxDownloadBytes) + 1}, "over the"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			api := &downloadingAPI{fakeAPI: &fakeAPI{}, infos: map[string]File{"F1": tc.info}}
			b := newUploadBridge(t, api)
			_, err := b.Download(context.Background(), DownloadRequest{FileID: "F1", Dir: t.TempDir()})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Download() error = %v, want one mentioning %q", err, tc.want)
			}
			if len(api.fetched) != 0 {
				t.Errorf("fetched %v, want nothing", api.fetched)
			}
		})
	}
}

func TestDownloadNamesTheScopeWhenFileInfoLacksIt(t *testing.T) {
	api := &downloadingAPI{fakeAPI: &fakeAPI{}, infoErr: fmt.Errorf("files.info: %w", ErrMissingScope)}
	b := newUploadBridge(t, api)
	_, err := b.Download(context.Background(), DownloadRequest{FileID: "F1", Dir: t.TempDir()})
	if !errors.Is(err, ErrMissingScope) || !strings.Contains(err.Error(), "files:read") {
		t.Fatalf("Download() error = %v, want ErrMissingScope naming files:read", err)
	}
}

func TestDownloadSaysSoWhenTheConnectionCannotDownload(t *testing.T) {
	b := newUploadBridge(t, &fakeAPI{})
	_, err := b.Download(context.Background(), DownloadRequest{URL: testFileURL, Dir: t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "cannot download") {
		t.Fatalf("Download() error = %v, want the connection to say it cannot download", err)
	}
}

// The connection itself refuses a URL off files.slack.com, so the token is
// safe even from a caller that skipped the bridge's check.
func TestWebAPIDownloadRefusesAForeignHost(t *testing.T) {
	var hit bool
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hit = true }))
	t.Cleanup(srv.Close)
	w := &webAPI{token: "xoxb-secret", httpClient: srv.Client()}

	_, err := w.DownloadFile(context.Background(), srv.URL+"/a.png", io.Discard, MaxDownloadBytes)
	if err == nil {
		t.Fatal("DownloadFile() fetched a URL off files.slack.com")
	}
	if hit {
		t.Error("the foreign server was contacted")
	}
}

func TestFetchPrivateFileSendsTheTokenAndCopiesTheBody(t *testing.T) {
	var auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write([]byte("bytes"))
	}))
	t.Cleanup(srv.Close)

	var buf strings.Builder
	got, err := fetchPrivateFile(context.Background(), srv.Client(), srv.URL+"/f.png", "xoxb-secret", &buf, 100)
	if err != nil {
		t.Fatalf("fetchPrivateFile() error = %v", err)
	}
	if auth != "Bearer xoxb-secret" {
		t.Errorf("Authorization = %q, want the bearer token", auth)
	}
	if buf.String() != "bytes" || got.Size != 5 || got.ContentType != "image/png" {
		t.Errorf("fetchPrivateFile() = %+v with %q, want 5 bytes of image/png", got, buf.String())
	}
}

// Slack sends a request it will not serve to its login page on another host.
// That redirect is not followed — the other host never sees a request, let
// alone the token — and comes back as ErrNotTheFile.
func TestFetchPrivateFileStopsAtARedirectToAnotherHost(t *testing.T) {
	var elsewhereHit bool
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		elsewhereHit = true
		_, _ = w.Write([]byte("<html>login</html>"))
	}))
	t.Cleanup(elsewhere.Close)
	// Same loopback address, different port, so a different host.
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, elsewhere.URL+"/signin", http.StatusFound)
	}))
	t.Cleanup(origin.Close)

	var buf strings.Builder
	_, err := fetchPrivateFile(context.Background(), origin.Client(), origin.URL+"/f.png", "xoxb-secret", &buf, 100)
	if !errors.Is(err, ErrNotTheFile) {
		t.Fatalf("fetchPrivateFile() error = %v, want ErrNotTheFile", err)
	}
	if elsewhereHit {
		t.Error("the redirect was followed to another host")
	}
	if buf.Len() != 0 {
		t.Errorf("wrote %q, want nothing", buf.String())
	}
	if strings.Contains(err.Error(), "xoxb-secret") {
		t.Errorf("error %q carries the token", err)
	}
}

func TestFetchPrivateFileFollowsARedirectOnTheSameHost(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/old" {
			http.Redirect(w, r, "/new", http.StatusFound)
			return
		}
		_, _ = w.Write([]byte("moved"))
	}))
	t.Cleanup(srv.Close)

	var buf strings.Builder
	if _, err := fetchPrivateFile(context.Background(), srv.Client(), srv.URL+"/old", "t", &buf, 100); err != nil || buf.String() != "moved" {
		t.Fatalf("fetchPrivateFile() = %q, %v; want the redirected body", buf.String(), err)
	}
}

func TestFetchPrivateFileEnforcesTheLimit(t *testing.T) {
	cases := map[string]bool{"declared length": true, "streamed": false}
	for name, declared := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !declared {
					// Flushing before writing forces chunked encoding, so no
					// Content-Length is sent and only the copy can notice.
					w.(http.Flusher).Flush()
				}
				_, _ = w.Write([]byte(strings.Repeat("x", 11)))
			}))
			t.Cleanup(srv.Close)

			_, err := fetchPrivateFile(context.Background(), srv.Client(), srv.URL+"/f", "t", io.Discard, 10)
			if !errors.Is(err, errTooLarge) {
				t.Fatalf("fetchPrivateFile() error = %v, want errTooLarge", err)
			}
		})
	}
}

func TestFetchPrivateFileReportsANon200Answer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)

	_, err := fetchPrivateFile(context.Background(), srv.Client(), srv.URL+"/f", "t", io.Discard, 10)
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("fetchPrivateFile() error = %v, want the 403 reported", err)
	}
}

// The query of a URL Slack redirects to can stand in for a credential, and
// net/http quotes URLs in its errors. None of them reaches the caller, and what
// the error wraps is still found.
func TestFetchPrivateFileKeepsQueriesOutOfErrors(t *testing.T) {
	const secret = "c-value"
	redirectTo := func(location string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", location)
			w.WriteHeader(http.StatusFound)
		}
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	cases := map[string]struct {
		ctx     context.Context
		handler http.HandlerFunc
		want    error
	}{
		"refused redirect":     {context.Background(), redirectTo("https://elsewhere.example/a.pdf?c=" + secret), ErrNotTheFile},
		"unparseable redirect": {context.Background(), redirectTo("https://elsewhere.example/%zz?c=" + secret), nil},
		"cancelled":            {cancelled, redirectTo("/"), context.Canceled},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(tc.handler)
			t.Cleanup(srv.Close)

			_, err := fetchPrivateFile(tc.ctx, srv.Client(), srv.URL+"/f.pdf?c="+secret, "xoxb-secret", io.Discard, 100)
			if err == nil {
				t.Fatal("fetchPrivateFile() succeeded, want an error")
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("fetchPrivateFile() error = %v, want it to wrap %v", err, tc.want)
			}
			if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "xoxb-secret") {
				t.Errorf("error %q carries a secret", err)
			}
		})
	}
}

// Go keeps the Authorization header on a redirect to the same host, so one
// from https to http would send the token in the clear. It is refused before
// the request is made.
func TestFetchPrivateFileRefusesARedirectToPlainHTTP(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://"+r.Host+"/plain", http.StatusFound)
	}))
	t.Cleanup(srv.Close)

	_, err := fetchPrivateFile(context.Background(), srv.Client(), srv.URL+"/f.png", "xoxb-secret", io.Discard, 100)
	if err == nil || !strings.Contains(err.Error(), "refusing a redirect") {
		t.Fatalf("fetchPrivateFile() error = %v, want the downgrade refused", err)
	}
}

// A directory made for a download that then fails is removed again, so
// failures do not leave empty directories in the temporary directory.
func TestDownloadRemovesTheDirectoryItMadeWhenItFails(t *testing.T) {
	tmp := t.TempDir()
	for _, v := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(v, tmp)
	}
	api := &downloadingAPI{fakeAPI: &fakeAPI{}, files: map[string]servedFile{
		testFileURL: {contentType: "text/html", body: "<!DOCTYPE html><html></html>"},
	}}
	b := newUploadBridge(t, api)

	if _, err := b.Download(context.Background(), DownloadRequest{URL: testFileURL}); !errors.Is(err, ErrNotTheFile) {
		t.Fatalf("Download() error = %v, want ErrNotTheFile", err)
	}
	if names := dirEntries(t, tmp); len(names) != 0 {
		t.Errorf("temporary directory holds %v after a failed download, want nothing", names)
	}
}

// A directory the caller named is theirs, and stays when a download fails.
func TestDownloadKeepsANamedDirectoryWhenItFails(t *testing.T) {
	api := &downloadingAPI{fakeAPI: &fakeAPI{}, files: map[string]servedFile{
		testFileURL: {err: errors.New("network down")},
	}}
	b := newUploadBridge(t, api)
	dir := filepath.Join(t.TempDir(), "keep")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}

	if _, err := b.Download(context.Background(), DownloadRequest{URL: testFileURL, Dir: dir}); err == nil {
		t.Fatal("Download() succeeded, want the fetch error")
	}
	if _, err := os.Stat(dir); err != nil {
		t.Errorf("the named directory is gone: %v", err)
	}
}

// Shortening a long name can stop just after a dot or a space, which Windows
// drops from the end of a name; those are trimmed so the name stays the one
// reported.
func TestSanitizeFilenameDoesNotEndTheShortenedStemWithADotOrSpace(t *testing.T) {
	for _, filler := range []string{".", " ", ". "} {
		stem := strings.Repeat("a", maxFilenameBytes-5) + strings.Repeat(filler, 20)
		got := SanitizeFilename(stem + ".png")
		trimmed := strings.TrimSuffix(got, ".png")
		if len(got) > maxFilenameBytes || strings.HasSuffix(trimmed, ".") || strings.HasSuffix(trimmed, " ") {
			t.Errorf("SanitizeFilename(%d bytes ending in %q) = %q, want no dot or space before .png", len(stem)+4, filler, got)
		}
	}
	if got := SanitizeFilename(strings.Repeat("あ", 80) + ".png"); !strings.HasSuffix(got, ".png") {
		t.Errorf("SanitizeFilename() = %q, want the extension kept", got)
	}
}

// Shortening can turn a long name into a device name — "CON", 197 spaces and
// "notes.txt" ends as CON.txt — so the reserved-name check runs on the
// shortened name, and the result stays within the cap.
func TestSanitizeFilenameChecksReservedNamesAfterShortening(t *testing.T) {
	cases := map[string]string{
		"CON" + strings.Repeat(" ", 197) + "notes.txt": "_CON.txt",
		"lpt¹" + strings.Repeat(".", 200) + "x.log":    "_lpt¹.log",
		"CON .txt": "_CON .txt",
	}
	for in, want := range cases {
		got := SanitizeFilename(in)
		if got != want || len(got) > maxFilenameBytes {
			t.Errorf("SanitizeFilename(%d bytes starting %q) = %q, want %q", len(in), in[:4], got, want)
		}
	}
}

// publish takes a name with a link, which fails instead of replacing, so a
// file that appears under the chosen name is never overwritten: the next
// suffix is taken instead, and the partial file's bytes land there.
func TestPublishNeverReplacesAFileThatIsThere(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	for name, body := range map[string]string{".x.part": "new", "a.png": "theirs", "a-1.png": "theirs too"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	got, err := publish(root, ".x.part", "a.png")
	if err != nil {
		t.Fatalf("publish() error = %v", err)
	}
	if got != "a-2.png" {
		t.Errorf("publish() = %q, want a-2.png", got)
	}
	for name, want := range map[string]string{"a.png": "theirs", "a-1.png": "theirs too", "a-2.png": "new"} {
		if raw, _ := os.ReadFile(filepath.Join(dir, name)); string(raw) != want {
			t.Errorf("%s holds %q, want %q", name, raw, want)
		}
	}
}

const receiptHTML = "<!DOCTYPE html><html><body>Receipt #1234</body></html>"

// A real HTML attachment — an emailed receipt, say — comes back as text/html
// just as the login page does. What tells them apart is what Slack says the
// file is: its mimetype, or its name.
func TestDownloadSavesARealHTMLAttachment(t *testing.T) {
	const htmlURL = "https://files.slack.com/files-pri/T0TEAM-F0HTML/receipt.html"
	const emailURL = "https://files.slack.com/files-pri/T0TEAM-F0MAIL/your_receipt"
	cases := map[string]struct {
		req   DownloadRequest
		infos map[string]File
		url   string
		want  string
	}{
		"by file_id with mimetype text/html": {
			req:   DownloadRequest{FileID: "F0MAIL"},
			infos: map[string]File{"F0MAIL": {Name: "Your receipt", Mimetype: "text/html", URLPrivate: emailURL}},
			url:   emailURL,
			want:  "Your receipt",
		},
		"by url ending in .html": {
			req:  DownloadRequest{URL: htmlURL},
			url:  htmlURL,
			want: "receipt.html",
		},
		"by url named only .html, which sanitizing turns into html": {
			req:  DownloadRequest{URL: "https://files.slack.com/files-pri/T0TEAM-F0DOT/.html"},
			url:  "https://files.slack.com/files-pri/T0TEAM-F0DOT/.html",
			want: "html",
		},
		"by url with no extension, looked up": {
			req:   DownloadRequest{URL: emailURL},
			infos: map[string]File{"F0MAIL": {Name: "Your receipt", Mimetype: "text/html", URLPrivate: emailURL}},
			url:   emailURL,
			want:  "your_receipt",
		},
		"by file_id with no mimetype and a name ending in a dot": {
			req:   DownloadRequest{FileID: "F0ODD"},
			infos: map[string]File{"F0ODD": {Name: "receipt.html.", URLPrivate: htmlURL}},
			url:   htmlURL,
			want:  "receipt.html",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			api := &downloadingAPI{fakeAPI: &fakeAPI{}, infos: tc.infos, files: map[string]servedFile{
				tc.url: {contentType: "text/html; charset=utf-8", body: receiptHTML},
			}}
			b := newUploadBridge(t, api)
			dir := t.TempDir()
			req := tc.req
			req.Dir = dir

			got, err := b.Download(context.Background(), req)
			if err != nil {
				t.Fatalf("Download() error = %v, want the HTML saved", err)
			}
			if got.Name != tc.want || got.Mimetype != "text/html" {
				t.Errorf("Download() = %+v, want %q as text/html", got, tc.want)
			}
			if raw, _ := os.ReadFile(got.Path); string(raw) != receiptHTML {
				t.Errorf("saved %q, want the receipt", raw)
			}
		})
	}
}

// Without files:read the lookup fails as the download did, and when the
// lookup says the file is not HTML, an HTML answer is still the login page.
func TestDownloadStillRefusesALoginPageAfterTheLookup(t *testing.T) {
	const pngURL = "https://files.slack.com/files-pri/T0TEAM-F0PNG/shot"
	cases := map[string]*downloadingAPI{
		"lookup refused":  {infoErr: fmt.Errorf("files.info: %w", ErrMissingScope)},
		"lookup says png": {infos: map[string]File{"F0PNG": {Name: "shot", Mimetype: "image/png"}}},
	}
	for name, api := range cases {
		t.Run(name, func(t *testing.T) {
			api.fakeAPI = &fakeAPI{}
			api.files = map[string]servedFile{pngURL: {contentType: "text/html", body: "<!DOCTYPE html><html>sign in</html>"}}
			b := newUploadBridge(t, api)
			dir := t.TempDir()

			_, err := b.Download(context.Background(), DownloadRequest{URL: pngURL, Dir: dir})
			if !errors.Is(err, ErrNotTheFile) {
				t.Fatalf("Download() error = %v, want ErrNotTheFile", err)
			}
			if names := dirEntries(t, dir); len(names) != 0 {
				t.Errorf("dir holds %v, want nothing", names)
			}
		})
	}
}

func TestFileIDFromURL(t *testing.T) {
	cases := map[string]string{
		"https://files.slack.com/files-pri/T0TEAM-F0FILE/a.png":          "F0FILE",
		"https://files.slack.com/files-pri/T0TEAM-F0FILE/download/a.png": "F0FILE",
		"https://files.slack.com/files-tmb/T0TEAM-F0FILE-abc/a_360.png":  "",
		"https://files.slack.com/files-pri/T0TEAM/a.png":                 "",
		"https://files.slack.com/a.png":                                  "",
	}
	for in, want := range cases {
		if got := fileIDFromURL(in); got != want {
			t.Errorf("fileIDFromURL(%q) = %q, want %q", in, got, want)
		}
	}
}

// Every device name Windows reserves, in every form Windows still reads as
// that device — any case, with an extension or several, with spaces or dots
// before the extension, reached directly or only by shortening a long name —
// comes out prefixed, and names that merely look like one are left alone.
func TestSanitizeFilenameNeverReturnsAWindowsDeviceName(t *testing.T) {
	devices := []string{"CON", "CONIN$", "CONOUT$", "PRN", "AUX", "NUL"}
	for _, port := range []string{"COM", "LPT"} {
		for _, n := range []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "¹", "²", "³"} {
			devices = append(devices, port+n)
		}
	}
	forms := map[string]func(d string) string{
		"bare":                    func(d string) string { return d },
		"lower case":              func(d string) string { return strings.ToLower(d) },
		"mixed case":              func(d string) string { return strings.ToUpper(d[:1]) + strings.ToLower(d[1:]) },
		"extension":               func(d string) string { return d + ".txt" },
		"two extensions":          func(d string) string { return d + ".tar.gz" },
		"space before extension":  func(d string) string { return d + " .txt" },
		"dots before extension":   func(d string) string { return d + "...txt" },
		"trailing dot and space":  func(d string) string { return d + ". " },
		"leading dot and space":   func(d string) string { return ". " + d },
		"leading spaces":          func(d string) string { return "   " + d + ".log" },
		"shortened into it":       func(d string) string { return d + strings.Repeat(" ", 250) + "x.txt" },
		"shortened, dots":         func(d string) string { return d + strings.Repeat(".", 250) + "x.log" },
		"shortened, no extension": func(d string) string { return d + strings.Repeat(" ", 250) + "x" },
		"windows path in front":   func(d string) string { return `C:\Users\me\` + d + ".txt" },
		"unix path in front":      func(d string) string { return "/tmp/" + d + ".txt" },
		"long extension, shortened": func(d string) string {
			return d + strings.Repeat(" ", 250) + "x.abcdefghijklmnopq"
		},
	}
	for _, d := range devices {
		for form, build := range forms {
			in := build(d)
			got := SanitizeFilename(in)
			if isWindowsReservedName(got) {
				t.Errorf("%s, %s: SanitizeFilename(%q) = %q, a Windows device name", d, form, in, got)
			}
			if len(got) > maxFilenameBytes {
				t.Errorf("%s, %s: SanitizeFilename(%q) = %d bytes, over the cap", d, form, in, len(got))
			}
			if strings.HasSuffix(got, ".") || strings.HasSuffix(got, " ") || strings.HasPrefix(got, " ") {
				t.Errorf("%s, %s: SanitizeFilename(%q) = %q, which starts with a space or ends in a dot or space", d, form, in, got)
			}
		}
	}

	notDevices := []string{"CONSOLE.txt", "COM10", "LPT", "COM", "NULL.txt", "CON_.txt", "AUXILIARY", "PRN1", "xCON.txt", "COM1a.log"}
	for _, in := range notDevices {
		if got := SanitizeFilename(in); got != in {
			t.Errorf("SanitizeFilename(%q) = %q, want it left alone", in, got)
		}
	}

	for in, want := range map[string]string{"con.txt": "_con.txt", "CONIN$": "_CONIN$", "Com³.Log": "_Com³.Log", "NUL.tar.gz": "_NUL.tar.gz"} {
		if got := SanitizeFilename(in); got != want {
			t.Errorf("SanitizeFilename(%q) = %q, want %q", in, got, want)
		}
	}
}
