package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"github.com/invaliduser231/fluxer-go"
	"github.com/invaliduser231/fluxer-go/state"
)

type CustomStatusOut struct {
	Text  string `json:"text,omitempty"`
	Emoji string `json:"emoji,omitempty"`
}

type PresenceOut struct {
	Type         string           `json:"type"`
	GuildID      string           `json:"guild_id"`
	UserID       string           `json:"user_id"`
	Username     string           `json:"username,omitempty"`
	DisplayName  string           `json:"display_name,omitempty"`
	Status       string           `json:"status"`
	CustomStatus *CustomStatusOut `json:"custom_status,omitempty"`
}

type SummaryOut struct {
	Type        string `json:"type"`
	GuildID     string `json:"guild_id"`
	MemberCount int    `json:"member_count"`
}

func main() {
	loadDotEnv(".env")

	token := strings.TrimSpace(os.Getenv("FLUXER_TOKEN"))
	guildID := strings.TrimSpace(os.Getenv("GUILD_ID"))
	if token == "" {
		log.Fatal("FLUXER_TOKEN is required (set it in environment or .env)")
	}
	if guildID == "" {
		log.Fatal("GUILD_ID is required (set it in environment or .env)")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cache := state.New()
	router := fluxer.NewRouter()
	router.OnError = func(event string, err error) {
		log.Printf("event decode error (%s): %v", event, err)
	}

	var (
		mu       sync.Mutex
		printed  = map[string]bool{} // userID -> printed in initial dump
		initial  = false
		chunks   = map[int]bool{}
		expected = -1
		session  *fluxer.Session
	)

	emitJSON := func(v any) {
		b, err := json.Marshal(v)
		if err != nil {
			log.Printf("marshal json: %v", err)
			return
		}
		os.Stdout.Write(append(b, '\n'))
	}

	customStatusOut := func(custom *fluxer.CustomStatus) *CustomStatusOut {
		if custom == nil {
			return nil
		}
		out := &CustomStatusOut{}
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

	statusOrUnknown := func(status string) string {
		if strings.TrimSpace(status) == "" {
			return "offline/unknown"
		}
		return status
	}

	memberInfo := func(m fluxer.Member) (id, username, displayName string) {
		if m.User != nil {
			id = m.User.ID
			username = m.User.Tag()
			displayName = m.DisplayName()
		}
		if id == "" {
			id = "unknown"
		}
		if username == "" {
			username = id
		}
		if displayName == "" {
			displayName = username
		}
		return id, username, displayName
	}

	fluxer.On(router, func(e *fluxer.Ready) {
		log.Printf("logged in as %s", e.User.Tag())
		log.Printf("requesting members/presences for guild %s...", guildID)

		if session == nil {
			log.Print("session not ready")
			return
		}
		if err := session.RequestGuildMembers(ctx, fluxer.RequestMembers{
			GuildID:   guildID,
			Query:     "",
			Limit:     0,
			Presences: true,
		}); err != nil {
			log.Printf("request members failed: %v", err)
		}
	})

	// Print presence updates after the initial dump.
	fluxer.On(router, func(e *fluxer.PresenceUpdate) {
		if e.GuildID != guildID {
			return
		}
		mu.Lock()
		ready := initial
		mu.Unlock()
		if !ready {
			return
		}
		name := e.User.Tag()
		if name == "" {
			name = e.User.ID
		}
		emitJSON(PresenceOut{
			Type:         "presence_update",
			GuildID:      guildID,
			UserID:       e.User.ID,
			Username:     name,
			DisplayName:  name,
			Status:       statusOrUnknown(e.Status),
			CustomStatus: customStatusOut(e.CustomStatus),
		})
	})

	fluxer.On(router, func(e *fluxer.PresenceUpdateBulk) {
		if e.GuildID != guildID {
			return
		}
		mu.Lock()
		ready := initial
		mu.Unlock()
		if !ready {
			return
		}
		for _, p := range e.Presences {
			name := p.User.Tag()
			if name == "" {
				name = p.User.ID
			}
			emitJSON(PresenceOut{
				Type:         "presence_update",
				GuildID:      guildID,
				UserID:       p.User.ID,
				Username:     name,
				DisplayName:  name,
				Status:       statusOrUnknown(p.Status),
				CustomStatus: customStatusOut(p.CustomStatus),
			})
		}
	})

	session = &fluxer.Session{
		Token: token,
		Handler: func(event string, data json.RawMessage) {
			// Keep cache in sync.
			cache.Handle(event, data)

			// Handle member chunks for the initial presence dump.
			if event == "GUILD_MEMBERS_CHUNK" {
				var chunk fluxer.GuildMembersChunk
				if err := json.Unmarshal(data, &chunk); err != nil {
					log.Printf("decode chunk: %v", err)
					return
				}
				if chunk.GuildID != guildID {
					router.Handle(event, data)
					return
				}

				// Index presences from this chunk by user ID.
				presenceByUser := map[string]fluxer.Presence{}
				for _, p := range chunk.Presences {
					if p.User.ID != "" {
						presenceByUser[p.User.ID] = p
					}
				}

				mu.Lock()
				for _, m := range chunk.Members {
					uid, username, displayName := memberInfo(m)
					if uid == "unknown" || printed[uid] {
						continue
					}
					status := ""
					var custom *fluxer.CustomStatus
					if p, ok := presenceByUser[uid]; ok {
						status = p.Status
						custom = p.CustomStatus
					} else if p, ok := cache.Presence(guildID, uid); ok {
						status = p.Status
						custom = p.CustomStatus
					}
					emitJSON(PresenceOut{
						Type:         "member_presence",
						GuildID:      guildID,
						UserID:       uid,
						Username:     username,
						DisplayName:  displayName,
						Status:       statusOrUnknown(status),
						CustomStatus: customStatusOut(custom),
					})
					printed[uid] = true
				}
				chunks[chunk.ChunkIndex] = true
				expected = chunk.ChunkCount
				done := expected >= 0 && len(chunks) >= expected
				if done && !initial {
					initial = true
					count := len(printed)
					mu.Unlock()
					emitJSON(SummaryOut{Type: "initial_dump_complete", GuildID: guildID, MemberCount: count})
					router.Handle(event, data)
					return
				}
				mu.Unlock()
			}

			router.Handle(event, data)
		},
	}

	log.Println("connecting to Fluxer gateway...")
	if err := session.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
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
