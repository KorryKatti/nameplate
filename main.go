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
	"syscall"

	"github.com/invaliduser231/fluxer-go"
	"github.com/invaliduser231/fluxer-go/state"
)

type PresenceOut struct {
	UserID   string `json:"user_id"`
	Username string `json:"username,omitempty"`
	Status   string `json:"status"`
}

func main() {
	loadDotEnv(".env")

	token := strings.TrimSpace(os.Getenv("FLUXER_TOKEN"))
	guildID := strings.TrimSpace(os.Getenv("GUILD_ID"))
	userID := strings.TrimSpace(os.Getenv("USER_ID"))
	if token == "" {
		log.Fatal("FLUXER_TOKEN is required (set it in environment or .env)")
	}
	if guildID == "" {
		log.Fatal("GUILD_ID is required (set it in environment or .env)")
	}
	if userID == "" {
		log.Fatal("USER_ID is required (set it in environment or .env)")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cache := state.New()
	var session *fluxer.Session

	session = &fluxer.Session{
		Token: token,
		Handler: func(event string, data json.RawMessage) {
			cache.Handle(event, data)

			switch event {
			case "READY":
				if err := session.RequestGuildMembers(ctx, fluxer.RequestMembers{
					GuildID:   guildID,
					UserIDs:   []string{userID},
					Presences: true,
					Limit:     1,
				}); err != nil {
					log.Printf("request members failed: %v", err)
					stop()
				}

			case "GUILD_MEMBERS_CHUNK":
				var chunk fluxer.GuildMembersChunk
				if err := json.Unmarshal(data, &chunk); err != nil {
					log.Printf("decode chunk: %v", err)
					return
				}
				if chunk.GuildID != guildID {
					return
				}

				status, ok := userStatus(cache, guildID, userID)
				if !ok {
					status = "offline/unknown"
				}

				username := userID
				for _, m := range chunk.Members {
					if m.User != nil && m.User.ID == userID {
						username = m.User.Tag()
						break
					}
				}
				for _, p := range chunk.Presences {
					if p.User.ID == userID {
						if name := p.User.Tag(); name != "" {
							username = name
						}
						break
					}
				}

				out, err := json.Marshal(PresenceOut{
					UserID:   userID,
					Username: username,
					Status:   status,
				})
				if err != nil {
					log.Printf("marshal json: %v", err)
					stop()
					return
				}
				os.Stdout.Write(append(out, '\n'))
				stop()
			}
		},
	}

	log.Println("connecting to Fluxer gateway...")
	if err := session.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func userStatus(cache *state.Cache, guildID, userID string) (string, bool) {
	p, ok := cache.Presence(guildID, userID)
	if !ok {
		return "", false
	}
	status := strings.TrimSpace(p.Status)
	if status == "" {
		return "offline/unknown", true
	}
	return status, true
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
