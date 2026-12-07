package server_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/m1chlcz/agentwave"
	"github.com/m1chlcz/agentwave/server"
)

const actor = "11111111-1111-4111-8111-111111111111"

func testPolicy() agentwave.Policy {
	return agentwave.Policy{
		Actions:      []string{"help", "navigate", "lookup"},
		Modules:      []string{"none", "home", "items", "search"},
		RoutePrefix:  "/app",
		QueryActions: map[string]string{"lookup": "items"},
	}
}

func newTestStore(t *testing.T, generate agentwave.Generator) *agentwave.Store {
	t.Helper()
	store, err := agentwave.NewStore(context.Background(), testPolicy(), generate)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	return store
}

func shortTempDir(t *testing.T) string {
	t.Helper()
	//nolint:usetesting // Unix socket paths must stay below the platform sockaddr_un limit, so t.TempDir is too long.
	dir, err := os.MkdirTemp("/tmp", "agentwave-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func serveRequest(
	handler http.Handler,
	method, path, body, identity string,
) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	if identity != "" {
		request.Header.Set(server.ActorHeader, identity)
	}
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func assertActorIdentitiesRejected(t *testing.T, handler http.Handler) {
	t.Helper()
	for _, identity := range []string{
		"",
		"not-a-uuid",
		strings.ToUpper("abcdefab-1111-4111-8111-111111111111"),
		"00000000-0000-0000-0000-000000000000",
		actor + "," + actor,
	} {
		if got := serveRequest(handler, "GET", "/job", "", identity); got.Code != 401 {
			t.Fatalf("identity %q: %d", identity, got.Code)
		}
	}
}

func assertObsoleteRoutesRejected(t *testing.T, handler http.Handler) {
	t.Helper()
	for _, path := range []string{"/jobs/123/apply", "/jobs/123/discard", "/jobs/123", "/job/"} {
		if got := serveRequest(handler, "POST", path, `{}`, actor); got.Code != 404 {
			t.Fatalf("obsolete route %s: %d", path, got.Code)
		}
	}
}

func assertInvalidBodiesRejected(t *testing.T, handler http.Handler) {
	t.Helper()
	for _, body := range []string{`{"prompt":"Help","route":"/app","command":"id"}`, `{}`, strings.Repeat("x", 17000)} {
		if got := serveRequest(handler, "POST", "/jobs", body, actor); got.Code != 422 {
			t.Fatalf("bad body: %d", got.Code)
		}
	}
}

func TestUnixAPIRoutesRequireActorAndScopeCurrentJob(t *testing.T) {
	t.Parallel()

	store := newTestStore(t, func(ctx context.Context, _, _ string) (agentwave.Suggestion, error) {
		<-ctx.Done()
		return agentwave.Suggestion{}, ctx.Err()
	})
	handler := server.New(store)
	health := serveRequest(handler, "GET", "/healthz", "", "")
	if health.Code != 200 || health.Header().Get("Cache-Control") != "no-store" ||
		health.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("health: %#v", health)
	}
	assertActorIdentitiesRejected(t, handler)
	created := serveRequest(handler, "POST", "/jobs", `{"prompt":"Help","route":"/app"}`, actor)
	if created.Code != 202 {
		t.Fatalf("create: %d %s", created.Code, created.Body)
	}
	var fields map[string]any
	if err := json.Unmarshal(created.Body.Bytes(), &fields); err != nil {
		t.Fatal(err)
	}
	if len(fields) != 8 {
		t.Fatalf("unexpected response fields: %#v", fields)
	}
	other := "22222222-2222-4222-8222-222222222222"
	if got := serveRequest(handler, "GET", "/job", "", other); got.Code != 204 {
		t.Fatal("actor isolation", got.Code)
	}
	if got := serveRequest(handler, "GET", "/job?actor=other", "", actor); got.Code != 422 {
		t.Fatal("query accepted", got.Code)
	}
	if got := serveRequest(handler, "POST", "/jobs", `{"prompt":"Other","route":"/app"}`, actor); got.Code != 409 {
		t.Fatal("busy", got.Code)
	}
	if got := serveRequest(handler, "PUT", "/jobs", `{"prompt":"Other","route":"/app"}`, actor); got.Code != 405 ||
		got.Header().Get("Allow") != "POST" {
		t.Fatalf("method not allowed: %#v", got)
	}
	if got := serveRequest(
		handler,
		"POST",
		"/job",
		`{}`,
		actor,
	); got.Code != 405 ||
		got.Header().Get("Allow") != "GET" {
		t.Fatalf("method not allowed: %#v", got)
	}
	assertObsoleteRoutesRejected(t, handler)
	assertInvalidBodiesRejected(t, handler)
	oversized := strings.Repeat("x", 64*1024+1)
	if got := serveRequest(handler, "POST", "/jobs", oversized, actor); got.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body was not rejected before parsing: %d", got.Code)
	}
}

func TestContentTypeAndCustomActorHeader(t *testing.T) {
	t.Parallel()

	store := newTestStore(t, nil)
	handler := server.NewWithActorHeader(store, "X-Custom-Actor")
	request := func(actorHeader, identity string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/job", nil)
		req.Header.Set(actorHeader, identity)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		return response
	}
	if got := request(server.ActorHeader, actor); got.Code != 401 {
		t.Fatalf("default header accepted: %d", got.Code)
	}
	if got := request("X-Custom-Actor", actor); got.Code != 204 {
		t.Fatalf("custom header: %d", got.Code)
	}
	if got := server.NewWithActorHeader(store, ""); got == nil {
		t.Fatal("empty actor header must fall back")
	}
	req := httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(`{"prompt":"Help","route":"/app"}`))
	req.Header.Set(server.ActorHeader, actor)
	response := httptest.NewRecorder()
	server.New(store).ServeHTTP(response, req)
	if response.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("missing content type: %d", response.Code)
	}
	req = httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(`{"prompt":"Help","route":"/app"}`))
	req.Header.Set(server.ActorHeader, actor)
	req.Header.Set("Content-Type", "text/plain")
	response = httptest.NewRecorder()
	server.New(store).ServeHTTP(response, req)
	if response.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("wrong content type: %d", response.Code)
	}
}

func TestListenUnixRefusesRegularFilesSymlinksAndLiveSockets(t *testing.T) {
	t.Parallel()

	path := filepath.Join(shortTempDir(t), "suggestion.sock")
	if err := os.WriteFile(path, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := server.ListenUnix(path); err == nil {
		t.Fatal("replaced regular file")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("missing", path); err != nil {
		t.Fatal(err)
	}
	if _, err := server.ListenUnix(path); err == nil {
		t.Fatal("replaced symlink")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	listener, err := server.ListenUnix(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0660 {
		t.Fatalf("socket mode: %v %v", info, err)
	}
	if _, listenErr := server.ListenUnix(path); listenErr == nil {
		t.Fatal("replaced live service socket")
	}
	if _, listenErr := server.ListenUnix("relative.sock"); listenErr == nil {
		t.Fatal("accepted relative socket path")
	}
}

func TestDuplicateActorHeaderFailsClosed(t *testing.T) {
	t.Parallel()

	store := newTestStore(t, nil)
	req := httptest.NewRequest(http.MethodGet, "/job", nil)
	req.Header.Add(server.ActorHeader, actor)
	req.Header.Add(server.ActorHeader, actor)
	response := httptest.NewRecorder()
	server.New(store).ServeHTTP(response, req)
	if response.Code != 401 || response.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("response: %#v", response)
	}
}

func TestListenUnixReplacesOnlyAnOwnedStaleSocket(t *testing.T) {
	t.Parallel()

	path := filepath.Join(shortTempDir(t), "stale.sock")
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	stale.SetUnlinkOnClose(false)
	if err = stale.Close(); err != nil {
		t.Fatal(err)
	}
	listener, err := server.ListenUnix(path)
	if err != nil {
		t.Fatalf("replace owned stale socket: %v", err)
	}
	defer listener.Close()
}

func awaitReadyJob(t *testing.T, store *agentwave.Store, identity string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if current, found := store.Current(identity); found && current.Status != "working" {
			return
		}
		select {
		case <-deadline:
			t.Fatal("job did not finish")
		case <-tick.C:
		}
	}
}

func TestMetricsEndpointReportsCounters(t *testing.T) {
	t.Parallel()

	store := newTestStore(t, func(context.Context, string, string) (agentwave.Suggestion, error) {
		return agentwave.Suggestion{Message: "Done", Action: "help", Module: "none"}, nil
	})
	handler := server.NewWithOptions(store, server.Options{Version: "0.2.0"})

	initial := serveRequest(handler, "GET", "/metrics", "", "")
	if initial.Code != http.StatusOK {
		t.Fatalf("metrics status: %d", initial.Code)
	}
	if contentType := initial.Header().Get("Content-Type"); !strings.HasPrefix(contentType, "text/plain") {
		t.Fatalf("metrics content type: %q", contentType)
	}
	body := initial.Body.String()
	for _, want := range []string{
		`agentwave_build_info{version="0.2.0"} 1`,
		"# TYPE agentwave_jobs_started_total counter",
		"agentwave_jobs_started_total 0",
		"agentwave_jobs_in_flight 0",
		"agentwave_requests_total{class=\"2xx\"}",
		"agentwave_uptime_seconds",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q:\n%s", want, body)
		}
	}
	if got := serveRequest(handler, "POST", "/metrics", "", ""); got.Code != http.StatusMethodNotAllowed {
		t.Fatalf("metrics POST status: %d", got.Code)
	}
	if got := serveRequest(handler, "POST", "/jobs", `{"prompt":"Help","route":"/app"}`, actor); got.Code != http.StatusAccepted {
		t.Fatalf("submit status: %d", got.Code)
	}
	awaitReadyJob(t, store, actor)

	after := serveRequest(handler, "GET", "/metrics", "", "").Body.String()
	for _, want := range []string{
		"agentwave_jobs_started_total 1",
		"agentwave_jobs_completed_total 1",
		"agentwave_jobs_failed_total 0",
		"agentwave_requests_total{class=\"4xx\"} 1",
	} {
		if !strings.Contains(after, want) {
			t.Fatalf("metrics missing %q:\n%s", want, after)
		}
	}
}

func TestMetricsEndpointAcceptsTemplateSubmissions(t *testing.T) {
	t.Parallel()

	policy := testPolicy()
	policy.Templates = map[string]string{"lookup_item": "Find the item {{item}}."}
	store, err := agentwave.NewStore(
		context.Background(),
		policy,
		func(context.Context, string, string) (agentwave.Suggestion, error) {
			return agentwave.Suggestion{Message: "Done", Action: "help", Module: "none"}, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	handler := server.New(store)
	body := `{"template":"lookup_item","variables":{"item":"oak"},"route":"/app/items"}`
	if got := serveRequest(handler, "POST", "/jobs", body, actor); got.Code != http.StatusAccepted {
		t.Fatalf("template submit status: %d", got.Code)
	}
	awaitReadyJob(t, store, actor)
	current, found := store.Current(actor)
	if !found || current.Prompt != "Find the item oak." {
		t.Fatalf("stored job: %#v", current)
	}
}

func TestCancelJobRouteCancelsAndReportsStatus(t *testing.T) {
	t.Parallel()

	started := make(chan struct{}, 2)
	store := newTestStore(t, func(ctx context.Context, _, _ string) (agentwave.Suggestion, error) {
		started <- struct{}{}
		<-ctx.Done()
		return agentwave.Suggestion{}, ctx.Err()
	})
	handler := server.New(store)
	created := serveRequest(handler, http.MethodPost, "/jobs", `{"prompt":"Help","route":"/app"}`, actor)
	if created.Code != http.StatusAccepted {
		t.Fatalf("create: %d %s", created.Code, created.Body)
	}
	var job agentwave.Job
	if err := json.Unmarshal(created.Body.Bytes(), &job); err != nil || len(job.ID) != 32 {
		t.Fatalf("created job: %#v %v", job, err)
	}
	<-started
	other := "22222222-2222-4222-8222-222222222222"
	for _, test := range []struct {
		name, method, path, identity string
		want                         int
	}{
		{"unknown id", http.MethodDelete, "/jobs/" + strings.Repeat("a", 32), actor, http.StatusNotFound},
		{"other actor", http.MethodDelete, "/jobs/" + job.ID, other, http.StatusNotFound},
		{"missing actor", http.MethodDelete, "/jobs/" + job.ID, "", http.StatusUnauthorized},
		{"get", http.MethodGet, "/jobs/" + job.ID, actor, http.StatusMethodNotAllowed},
		{"post", http.MethodPost, "/jobs/" + job.ID, actor, http.StatusMethodNotAllowed},
		{"query", http.MethodDelete, "/jobs/" + job.ID + "?force=1", actor, http.StatusUnprocessableEntity},
	} {
		got := serveRequest(handler, test.method, test.path, "", test.identity)
		if got.Code != test.want {
			t.Fatalf("%s: %d %s", test.name, got.Code, got.Body)
		}
		if test.want == http.StatusMethodNotAllowed && got.Header().Get("Allow") != http.MethodDelete {
			t.Fatalf("%s allow header: %q", test.name, got.Header().Get("Allow"))
		}
	}
	cancelled := serveRequest(handler, http.MethodDelete, "/jobs/"+job.ID, "", actor)
	if cancelled.Code != http.StatusOK || cancelled.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("cancel: %d %s", cancelled.Code, cancelled.Body)
	}
	var fields map[string]any
	if err := json.Unmarshal(cancelled.Body.Bytes(), &fields); err != nil {
		t.Fatal(err)
	}
	if fields["id"] != job.ID || fields["status"] != "failed" || fields["cancelled"] != true {
		t.Fatalf("cancelled response: %#v", fields)
	}
	if again := serveRequest(handler, http.MethodDelete, "/jobs/"+job.ID, "", actor); again.Code != http.StatusOK ||
		again.Body.String() != cancelled.Body.String() {
		t.Fatalf("repeated cancel: %d %s", again.Code, again.Body)
	}
	if got := serveRequest(handler, http.MethodPost, "/jobs", `{"prompt":"Again","route":"/app"}`, actor); got.Code != http.StatusAccepted {
		t.Fatalf("submit after cancel: %d %s", got.Code, got.Body)
	}
	<-started
}
