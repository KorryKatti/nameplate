package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/invaliduser231/fluxer-go"
)

type CustomStatus struct {
	Text  string `json:"text,omitempty"`
	Emoji string `json:"emoji,omitempty"`
}

type Presence struct {
	UserID       string        `json:"user_id"`
	GuildID      string        `json:"guild_id"`
	Username     string        `json:"username,omitempty"`
	DisplayName  string        `json:"display_name,omitempty"`
	Status       string        `json:"status"`
	CustomStatus *CustomStatus `json:"custom_status,omitempty"`
	UpdatedAt    time.Time     `json:"updated_at"`
}

type Store struct {
	mu    sync.RWMutex
	users map[string]Presence
}

var store = &Store{users: map[string]Presence{}}
var session *fluxer.Session
var guildID string

var (
	waitMu sync.Mutex
	waits  = map[string][]chan Presence{}
)

func addWaiter(userID string) (chan Presence, bool) {
	ch := make(chan Presence, 1)
	waitMu.Lock()
	waits[userID] = append(waits[userID], ch)
	first := len(waits[userID]) == 1
	waitMu.Unlock()
	return ch, first
}

func removeWaiter(userID string, ch chan Presence) {
	waitMu.Lock()
	defer waitMu.Unlock()
	list := waits[userID]
	out := list[:0]
	for _, c := range list {
		if c != ch {
			out = append(out, c)
		}
	}
	if len(out) == 0 {
		delete(waits, userID)
	} else {
		waits[userID] = out
	}
}

func notifyWaiters(p Presence) {
	waitMu.Lock()
	list := waits[p.UserID]
	delete(waits, p.UserID)
	waitMu.Unlock()
	for _, ch := range list {
		select {
		case ch <- p:
		default:
		}
	}
}

var (
	statsMu             sync.Mutex
	startedAt           = time.Now().UTC()
	requestsTotal       int64
	requestNotFound     int64
	presenceUpdates     int64
	chunksReceived      int64
	lastPresenceEventAt time.Time
)

func incRequests() {
	statsMu.Lock()
	requestsTotal++
	statsMu.Unlock()
}

func incNotFound() {
	statsMu.Lock()
	requestNotFound++
	statsMu.Unlock()
}

func incPresenceUpdate() {
	statsMu.Lock()
	presenceUpdates++
	lastPresenceEventAt = time.Now().UTC()
	statsMu.Unlock()
}

func incChunk() {
	statsMu.Lock()
	chunksReceived++
	lastPresenceEventAt = time.Now().UTC()
	statsMu.Unlock()
}

func (s *Store) UpsertIdentity(userID, guildID, username, displayName string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	p := s.users[userID]
	p.UserID = userID
	p.GuildID = guildID
	if username != "" {
		p.Username = username
	}
	if displayName != "" {
		p.DisplayName = displayName
	}
	if p.Status == "" {
		p.Status = "offline/unknown"
	}
	if p.UpdatedAt.IsZero() {
		p.UpdatedAt = time.Now().UTC()
	}
	s.users[userID] = p
}

func (s *Store) UpsertPresence(userID, guildID, username, displayName, status string, custom *CustomStatus) Presence {
	s.mu.Lock()
	defer s.mu.Unlock()

	p := s.users[userID]
	p.UserID = userID
	p.GuildID = guildID
	if username != "" {
		p.Username = username
	}
	if displayName != "" {
		p.DisplayName = displayName
	}
	status = strings.TrimSpace(status)
	if status == "" {
		status = "offline/unknown"
	}
	p.Status = status
	p.CustomStatus = custom
	p.UpdatedAt = time.Now().UTC()
	s.users[userID] = p
	return p
}

func (s *Store) Get(userID string) (Presence, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	p, ok := s.users[userID]
	return p, ok
}

func (s *Store) List() []Presence {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]Presence, 0, len(s.users))
	for _, p := range s.users {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].UserID < out[j].UserID
	})
	return out
}

func (s *Store) Counts() map[string]int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	counts := map[string]int{
		"total":   len(s.users),
		"online":  0,
		"idle":    0,
		"dnd":     0,
		"offline": 0,
	}
	for _, p := range s.users {
		switch p.Status {
		case "online", "idle", "dnd":
			counts[p.Status]++
		default:
			counts["offline"]++
		}
	}
	return counts
}

type apiResponse struct {
	Success bool   `json:"success"`
	Data    any    `json:"data,omitempty"`
	Error   string `json:"error,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// --- rate limiting: in-memory token bucket per IP ---

type bucket struct {
	tokens float64
	last   time.Time
}

var (
	rlMu      sync.Mutex
	rlBuckets = map[string]*bucket{}
)

const (
	rateUsersPerMinute = 60
	rateListPerMinute  = 10
	rateCleanupEvery   = 5 * time.Minute
	rateStaleAfter     = 10 * time.Minute
	presenceRefreshTTL = 20 * time.Second
)

// clientIP returns the caller's address for the per-IP bucket.
func clientIP(r *http.Request) string {
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return ip
}

// allow consumes one token for ip. limit is requests per minute.
// Returns false and how long to wait when the caller is out of tokens.
func allow(ip string, limit int) (bool, time.Duration) {
	rlMu.Lock()
	defer rlMu.Unlock()

	now := time.Now()
	b := rlBuckets[ip]
	if b == nil {
		b = &bucket{tokens: float64(limit)}
		rlBuckets[ip] = b
	}

	b.tokens += now.Sub(b.last).Minutes() * float64(limit)
	if b.tokens > float64(limit) {
		b.tokens = float64(limit)
	}
	b.last = now

	if b.tokens < 1 {
		retry := time.Duration((1 - b.tokens) / float64(limit) * float64(time.Minute))
		return false, retry
	}
	b.tokens--
	return true, 0
}

// rateLimit wraps a handler with a per-IP limit and a Retry-After header.
func rateLimit(limit int, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ok, retry := allow(clientIP(r), limit)
		if !ok {
			if retry < time.Second {
				retry = time.Second
			}
			w.Header().Set("Retry-After", strconv.Itoa(int(retry.Seconds())+1))
			writeJSON(w, http.StatusTooManyRequests, apiResponse{
				Success: false,
				Error:   "rate limit exceeded",
			})
			return
		}
		next(w, r)
	}
}

// dropStaleLimits removes idle IPs so the bucket map cannot grow forever.
func dropStaleLimits() {
	rlMu.Lock()
	defer rlMu.Unlock()

	now := time.Now()
	for ip, b := range rlBuckets {
		if now.Sub(b.last) > rateStaleAfter {
			delete(rlBuckets, ip)
		}
	}
}

func statsSnapshot() map[string]any {
	statsMu.Lock()
	reqs := requestsTotal
	notFound := requestNotFound
	updates := presenceUpdates
	chunks := chunksReceived
	lastEvent := lastPresenceEventAt
	statsMu.Unlock()

	counts := store.Counts()
	uptime := time.Since(startedAt).Round(time.Second).String()

	return map[string]any{
		"started_at":             startedAt,
		"uptime":                 uptime,
		"uptime_seconds":         int64(time.Since(startedAt).Seconds()),
		"requests_total":         reqs,
		"requests_not_found":     notFound,
		"presence_updates":       updates,
		"chunks_received":        chunks,
		"last_presence_event_at": lastEvent,
		"users":                  counts,
	}
}

func writeStatsFile(path string) {
	if path == "" {
		return
	}
	b, err := json.MarshalIndent(statsSnapshot(), "", "  ")
	if err != nil {
		log.Printf("stats marshal: %v", err)
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		log.Printf("stats dir: %v", err)
		return
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		log.Printf("stats write: %v", err)
	}
}

const landingHTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Nameplate - Fluxer Presence API</title>
  <meta name="description" content="Nameplate is a small Fluxer presence API. Look up live presence data for users in the Nameplate Fluxer guild via a simple REST endpoint.">
  <meta name="robots" content="index,follow">
  <meta name="theme-color" content="#111111">
  <link rel="canonical" href="https://nameplate.2652589.xyz/">
  <meta property="og:type" content="website">
  <meta property="og:site_name" content="Nameplate">
  <meta property="og:title" content="Nameplate - Fluxer Presence API">
  <meta property="og:description" content="A small Fluxer presence API. Fetch live presence data for users in the Nameplate Fluxer guild.">
  <meta property="og:url" content="https://nameplate.2652589.xyz/">
  <meta name="twitter:card" content="summary">
  <meta name="twitter:title" content="Nameplate - Fluxer Presence API">
  <meta name="twitter:description" content="A small Fluxer presence API. Fetch live presence data for users in the Nameplate Fluxer guild.">
  <style>
    body { font-family: sans-serif; max-width: 760px; margin: 40px auto; padding: 0 16px; line-height: 1.5; color: #e6e6e6; background: #111; }
    a { color: #8ab4ff; }
    code { background: #1e1e1e; padding: 2px 6px; border-radius: 4px; }
    .row { display: flex; gap: 8px; margin: 16px 0; }
    input { flex: 1; padding: 10px; border: 1px solid #333; border-radius: 6px; font-size: 14px; background: #1a1a1a; color: #e6e6e6; }
    button { padding: 10px 14px; border: 0; border-radius: 6px; background: #e6e6e6; color: #111; cursor: pointer; }
    .card { border: 1px solid #333; border-radius: 10px; padding: 16px; background: #181818; margin-top: 16px; }
    .label { color: #aaa; font-size: 13px; margin-top: 10px; }
    .value { font-size: 16px; margin-top: 2px; }
    .status { display: inline-block; padding: 4px 10px; border-radius: 999px; background: #2a2a2a; font-size: 14px; }
    pre { background: #181818; border: 1px solid #333; padding: 12px; border-radius: 8px; overflow-x: auto; }
    .muted { color: #aaa; }
  </style>
</head>
<body>
  <h1>Nameplate</h1>
  <p>A small Fluxer presence API.</p>

  <h2>Try it</h2>
  <p class="muted">Join the <a href="https://fluxer.gg/eZdknfJv">Fluxer guild</a>, then look up a user ID.</p>
  <div class="row">
    <input id="userId" value="1557438173179551744" placeholder="Fluxer user ID">
    <button id="loadBtn">Load presence</button>
  </div>

  <div class="card" id="card">
    <div class="label">Status</div>
    <div class="value"><span class="status" id="status">loading...</span></div>
    <div class="label">Display name</div>
    <div class="value" id="displayName">-</div>
    <div class="label">Username</div>
    <div class="value" id="username">-</div>
    <div class="label">Custom status</div>
    <div class="value" id="customStatus">-</div>
    <div class="label">Last updated</div>
    <div class="value" id="updatedAt">-</div>
  </div>

  <h3>Raw JSON</h3>
  <pre id="raw">loading...</pre>

  <h2>Endpoints</h2>
  <ul>
    <li><code>GET /v1/users/{user_id}</code></li>
    <li><code>GET /v1/users</code></li>
    <li><code>GET /v1/stats</code></li>
    <li><code>GET /metrics</code></li>
    <li><code>GET /health</code></li>
  </ul>

  <p class="muted" style="margin-top: 32px;"><a href="https://github.com/korrykatti/nameplate">GitHub</a></p>

  <script>
    async function loadPresence() {
      const id = document.getElementById('userId').value.trim();
      const raw = document.getElementById('raw');
      if (!id) return;
      raw.textContent = 'loading...';
      try {
        const res = await fetch('/v1/users/' + encodeURIComponent(id));
        const json = await res.json();
        raw.textContent = JSON.stringify(json, null, 2);

        if (!json.success) {
          document.getElementById('status').textContent = json.error || 'not found';
          document.getElementById('displayName').textContent = '-';
          document.getElementById('username').textContent = '-';
          document.getElementById('customStatus').textContent = '-';
          document.getElementById('updatedAt').textContent = '-';
          return;
        }

        const d = json.data;
        document.getElementById('status').textContent = d.status || '-';
        document.getElementById('displayName').textContent = d.display_name || '-';
        document.getElementById('username').textContent = d.username || '-';
        const cs = d.custom_status;
        let custom = '-';
        if (cs) {
          custom = [cs.emoji, cs.text].filter(Boolean).join(' ');
          if (!custom) custom = '-';
        }
        document.getElementById('customStatus').textContent = custom;
        document.getElementById('updatedAt').textContent = d.updated_at || '-';
      } catch (e) {
        raw.textContent = 'error: ' + e.message;
      }
    }

    document.getElementById('loadBtn').addEventListener('click', loadPresence);
    loadPresence();
  </script>
</body>
</html>`

func newMux() *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, landingHTML)
	})

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, apiResponse{
			Success: true,
			Data: map[string]string{
				"status": "ok",
			},
		})
	})

	mux.HandleFunc("GET /v1/stats", func(w http.ResponseWriter, r *http.Request) {
		incRequests()
		writeJSON(w, http.StatusOK, apiResponse{
			Success: true,
			Data:    statsSnapshot(),
		})
	})

	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		incRequests()
		statsMu.Lock()
		reqs := requestsTotal
		notFound := requestNotFound
		updates := presenceUpdates
		chunks := chunksReceived
		statsMu.Unlock()

		counts := store.Counts()
		uptime := time.Since(startedAt).Seconds()

		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "# HELP nameplate_up Whether the service is up\n")
		fmt.Fprintf(w, "# TYPE nameplate_up gauge\n")
		fmt.Fprintf(w, "nameplate_up 1\n")
		fmt.Fprintf(w, "# HELP nameplate_uptime_seconds Service uptime in seconds\n")
		fmt.Fprintf(w, "# TYPE nameplate_uptime_seconds gauge\n")
		fmt.Fprintf(w, "nameplate_uptime_seconds %f\n", uptime)
		fmt.Fprintf(w, "# HELP nameplate_tracked_users Tracked users by status\n")
		fmt.Fprintf(w, "# TYPE nameplate_tracked_users gauge\n")
		fmt.Fprintf(w, "nameplate_tracked_users{status=\"total\"} %d\n", counts["total"])
		fmt.Fprintf(w, "nameplate_tracked_users{status=\"online\"} %d\n", counts["online"])
		fmt.Fprintf(w, "nameplate_tracked_users{status=\"idle\"} %d\n", counts["idle"])
		fmt.Fprintf(w, "nameplate_tracked_users{status=\"dnd\"} %d\n", counts["dnd"])
		fmt.Fprintf(w, "nameplate_tracked_users{status=\"offline\"} %d\n", counts["offline"])
		fmt.Fprintf(w, "# HELP nameplate_http_requests_total HTTP requests handled\n")
		fmt.Fprintf(w, "# TYPE nameplate_http_requests_total counter\n")
		fmt.Fprintf(w, "nameplate_http_requests_total %d\n", reqs)
		fmt.Fprintf(w, "# HELP nameplate_http_not_found_total User lookup not found responses\n")
		fmt.Fprintf(w, "# TYPE nameplate_http_not_found_total counter\n")
		fmt.Fprintf(w, "nameplate_http_not_found_total %d\n", notFound)
		fmt.Fprintf(w, "# HELP nameplate_presence_updates_total Presence updates received\n")
		fmt.Fprintf(w, "# TYPE nameplate_presence_updates_total counter\n")
		fmt.Fprintf(w, "nameplate_presence_updates_total %d\n", updates)
		fmt.Fprintf(w, "# HELP nameplate_member_chunks_total Member chunks received\n")
		fmt.Fprintf(w, "# TYPE nameplate_member_chunks_total counter\n")
		fmt.Fprintf(w, "nameplate_member_chunks_total %d\n", chunks)
	})

	mux.HandleFunc("GET /v1/users/{user_id}", rateLimit(rateUsersPerMinute, func(w http.ResponseWriter, r *http.Request) {
		incRequests()
		userID := r.PathValue("user_id")

		p, ok := store.Get(userID)
		fresh := ok && time.Since(p.UpdatedAt) < presenceRefreshTTL

		// Only refresh when missing/stale. Dedupe: first waiter sends the request.
		if !fresh && session != nil && guildID != "" {
			ch, first := addWaiter(userID)
			if first {
				_ = session.RequestGuildMembers(r.Context(), fluxer.RequestMembers{
					GuildID:   guildID,
					UserIDs:   []string{userID},
					Presences: true,
					Limit:     1,
				})
			}
			select {
			case <-ch:
			case <-time.After(1500 * time.Millisecond):
			case <-r.Context().Done():
			}
			removeWaiter(userID, ch)
			p, ok = store.Get(userID)
		}

		if !ok {
			incNotFound()
			writeJSON(w, http.StatusNotFound, apiResponse{
				Success: false,
				Error:   "user not found",
			})
			return
		}
		writeJSON(w, http.StatusOK, apiResponse{
			Success: true,
			Data:    p,
		})
	}))

	mux.HandleFunc("GET /v1/users", rateLimit(rateListPerMinute, func(w http.ResponseWriter, r *http.Request) {
		incRequests()
		writeJSON(w, http.StatusOK, apiResponse{
			Success: true,
			Data:    store.List(),
		})
	}))

	return mux
}

func main() {
	loadDotEnv(".env")

	token := strings.TrimSpace(os.Getenv("FLUXER_TOKEN"))
	guildID = strings.TrimSpace(os.Getenv("GUILD_ID"))
	port := strings.TrimSpace(os.Getenv("PORT"))
	if port == "" {
		port = "8080"
	}
	statsFile := strings.TrimSpace(os.Getenv("STATS_FILE"))
	if statsFile == "" {
		statsFile = "data/stats.json"
	}
	if token == "" {
		log.Fatal("FLUXER_TOKEN is required (set it in environment or .env)")
	}
	if guildID == "" {
		log.Fatal("GUILD_ID is required (set it in environment or .env)")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	session = &fluxer.Session{
		Token: token,
		Handler: func(event string, data json.RawMessage) {
			switch event {
			case "READY":
				log.Println("connected to Fluxer gateway")
				log.Printf("requesting guild members/presences for guild %s", guildID)
				if err := session.RequestGuildMembers(ctx, fluxer.RequestMembers{
					GuildID:   guildID,
					Query:     "",
					Limit:     0,
					Presences: true,
				}); err != nil {
					log.Printf("request members failed: %v", err)
				}

			case "GUILD_MEMBERS_CHUNK":
				var chunk fluxer.GuildMembersChunk
				if err := json.Unmarshal(data, &chunk); err != nil {
					log.Printf("decode members chunk: %v", err)
					return
				}
				if chunk.GuildID != guildID {
					return
				}

				for _, m := range chunk.Members {
					userID, username, displayName := memberInfo(m)
					if userID == "" {
						continue
					}
					store.UpsertIdentity(userID, guildID, username, displayName)
				}

				for _, p := range chunk.Presences {
					if p.User.ID == "" {
						continue
					}
					updated := store.UpsertPresence(
						p.User.ID,
						guildID,
						p.User.Tag(),
						p.User.DisplayName(),
						p.Status,
						customStatus(p.CustomStatus),
					)
					notifyWaiters(updated)
				}

				incChunk()
				log.Printf("received members chunk %d/%d (%d members, %d presences)", chunk.ChunkIndex+1, chunk.ChunkCount, len(chunk.Members), len(chunk.Presences))

			case "PRESENCE_UPDATE":
				var p fluxer.PresenceUpdate
				if err := json.Unmarshal(data, &p); err != nil {
					log.Printf("decode presence update: %v", err)
					return
				}
				if p.GuildID != guildID || p.User.ID == "" {
					return
				}
				updated := store.UpsertPresence(
					p.User.ID,
					p.GuildID,
					p.User.Tag(),
					p.User.DisplayName(),
					p.Status,
					customStatus(p.CustomStatus),
				)
				notifyWaiters(updated)
				incPresenceUpdate()

			case "PRESENCE_UPDATE_BULK":
				var bulk fluxer.PresenceUpdateBulk
				if err := json.Unmarshal(data, &bulk); err != nil {
					log.Printf("decode presence bulk update: %v", err)
					return
				}
				if bulk.GuildID != guildID {
					return
				}
				for _, p := range bulk.Presences {
					if p.User.ID == "" {
						continue
					}
					updated := store.UpsertPresence(
						p.User.ID,
						bulk.GuildID,
						p.User.Tag(),
						p.User.DisplayName(),
						p.Status,
						customStatus(p.CustomStatus),
					)
					notifyWaiters(updated)
					incPresenceUpdate()
				}
			}
		},
	}

	srv := &http.Server{
		Addr:    ":" + port,
		Handler: newMux(),
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	go func() {
		ticker := time.NewTicker(rateCleanupEvery)
		defer ticker.Stop()
		for range ticker.C {
			dropStaleLimits()
		}
	}()

	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			writeStatsFile(statsFile)
			<-ticker.C
		}
	}()

	go func() {
		log.Printf("http server listening on :%s", port)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	log.Println("connecting to Fluxer gateway...")
	if err := session.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func memberInfo(m fluxer.Member) (id, username, displayName string) {
	if m.User == nil {
		return "", "", ""
	}
	id = m.User.ID
	username = m.User.Tag()
	displayName = m.DisplayName()
	if username == "" {
		username = id
	}
	if displayName == "" {
		displayName = username
	}
	return id, username, displayName
}

func customStatus(custom *fluxer.CustomStatus) *CustomStatus {
	if custom == nil {
		return nil
	}
	out := &CustomStatus{}
	if custom.Text != nil {
		out.Text = *custom.Text
	}
	if custom.EmojiName != nil {
		out.Emoji = *custom.EmojiName
	}
	if out.Text == "" && out.Emoji == "" {
		return nil
	}
	return out
}

func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return // optional; env vars may already be set
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		v = strings.Trim(v, `"'`)
		if k == "" {
			continue
		}
		// Don't override existing env vars.
		if _, exists := os.LookupEnv(k); !exists {
			_ = os.Setenv(k, v)
		}
	}
}
