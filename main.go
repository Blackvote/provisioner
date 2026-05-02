// Provisioner: webhook + polling service for OpenWebUI → LiteLLM sync.
//
//   - Webhook: handles new user signup → create LiteLLM user, provision per-user key
//   - Polling: periodically syncs all users and their virtual keys
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ── Configuration ──────────────────────────────────────────────────────────────

type Config struct {
	LiteLLMAPIURL       string
	LiteLLMMasterKey    string
	DefaultUserBudget   float64
	DefaultBudgetDur    string
	OpenWebUIDBURL      string
	SyncIntervalSeconds int
	ListenAddr          string
	LiteLLMInternalURL  string
	KeyCacheTTLSeconds  int
	DefaultGroupName   string
	DefaultGroupModels []string
}

// loadDotenv loads .env file without overwriting existing vars.
func loadDotenv(path string) {
	data, err := os.ReadFile(path)
	if err != nil {
		return // no .env file — that's fine
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		// Strip surrounding quotes
		if len(v) >= 2 && ((v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'')) {
			v = v[1 : len(v)-1]
		}
		if os.Getenv(k) == "" {
			os.Setenv(k, v)
		}
	}
	slog.Info("loaded .env", "path", path)
}

func loadConfig() Config {
	budget, _ := strconv.ParseFloat(envOr("LITELLM_DEFAULT_USER_BUDGET", "5"), 64)
	syncInterval, _ := strconv.Atoi(envOr("SYNC_INTERVAL_SECONDS", "30"))
	keyCacheTTL, _ := strconv.Atoi(envOr("KEY_CACHE_TTL_SECONDS", "300"))

	return Config{
		LiteLLMAPIURL:       envOr("LITELLM_API_URL", "http://litellm:4000"),
		LiteLLMMasterKey:    mustEnv("LITELLM_MASTER_KEY"),
		DefaultUserBudget:   budget,
		DefaultBudgetDur:    envOr("LITELLM_DEFAULT_BUDGET_DURATION", "30d"),
		OpenWebUIDBURL:      mustEnv("OPENWEBUI_DB_URL"),
		SyncIntervalSeconds: syncInterval,
		ListenAddr:          envOr("LISTEN_ADDR", ":8000"),
		LiteLLMInternalURL:  envOr("LITELLM_INTERNAL_URL", "http://litellm:4000"),
		KeyCacheTTLSeconds:  keyCacheTTL,
		DefaultGroupName:    envOr("DEFAULT_GROUP_NAME", "Default"),
		DefaultGroupModels:  splitNonEmpty(envOr("DEFAULT_GROUP_MODELS", ""), ","),
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		slog.Error("required env var not set", "key", key)
		os.Exit(1)
	}
	return v
}

type cachedKey struct {
	key       string
	expiresAt time.Time
}

type storedKey struct{ apiKey, tokenID string }

type App struct {
	cfg            Config
	db             *pgxpool.Pool
	http           *http.Client // with timeout, for API calls
	streamHTTP     *http.Client // no timeout, for streaming proxy
	keyCache       sync.Map     // user_id -> *cachedKey
	provisionLocks sync.Map     // user_id -> *sync.Mutex
	uidMap         sync.Map     // owui_uid -> litellm_uid (cached; identity mappings stored too)
	syncMu         sync.Mutex   // prevents overlapping syncOnce runs
	defaultGroupID string       // cached ID of the default OWUI group
	modelsReady    atomic.Bool   // true after default group model access is set up
}

func main() {
	// Load .env file for local development (checks cwd and parent dir)
	loadDotenv(".env")
	loadDotenv("../.env")

	cfg := loadConfig()

	slog.Info("starting",
		"litellm", cfg.LiteLLMAPIURL,
		"sync_interval", cfg.SyncIntervalSeconds,
		"budget", cfg.DefaultUserBudget,
	)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	poolCfg, err := pgxpool.ParseConfig(cfg.OpenWebUIDBURL)
	if err != nil {
		slog.Error("failed to parse DB config", "err", err)
		os.Exit(1)
	}
	poolCfg.MaxConns = 10
	poolCfg.MinConns = 2
	dbPool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		slog.Error("failed to connect to DB", "err", err)
		os.Exit(1)
	}
	defer dbPool.Close()
	slog.Info("db connected")

	// Auto-create provisioner tables
	for _, ddl := range []string{
		`CREATE TABLE IF NOT EXISTS provisioner_keys (
			user_id    TEXT PRIMARY KEY,
			api_key    TEXT NOT NULL,
			token_id   TEXT,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`ALTER TABLE provisioner_keys ADD COLUMN IF NOT EXISTS token_id TEXT`,
		`CREATE TABLE IF NOT EXISTS provisioner_uid_map (
			owui_uid    TEXT PRIMARY KEY,
			litellm_uid TEXT NOT NULL,
			created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
	} {
		if _, err := dbPool.Exec(ctx, ddl); err != nil {
			slog.Error("failed to create table", "err", err)
			os.Exit(1)
		}
	}
	slog.Info("tables ready")

	app := &App{
		cfg:        cfg,
		db:         dbPool,
		http:       &http.Client{Timeout: 15 * time.Second},
		streamHTTP: &http.Client{},
	}

	go app.syncLoop(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhook", app.handleWebhook)
	mux.HandleFunc("/v1/", app.handleProxy)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"status":"ok"}`))
	})

	srv := &http.Server{Addr: cfg.ListenAddr, Handler: mux}
	go func() {
		<-ctx.Done()
		slog.Info("shutting down")
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		srv.Shutdown(shutCtx)
	}()

	slog.Info("listening", "addr", cfg.ListenAddr)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		slog.Error("HTTP server error", "err", err)
		os.Exit(1)
	}
	slog.Info("stopped")
}

// ── OpenWebUI DB queries ──────────────────────────────────────────────────────

func (a *App) findUserByEmail(ctx context.Context, email string) (id, name string, err error) {
	row := a.db.QueryRow(ctx, `SELECT id, name FROM "user" WHERE email = $1`, email)
	if err := row.Scan(&id, &name); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", "", nil
		}
		return "", "", fmt.Errorf("findUserByEmail: %w", err)
	}
	return id, name, nil
}

// ── LiteLLM: user management ──────────────────────────────────────────────────

func (a *App) liteLLMRequest(ctx context.Context, method, path string, body any) (int, []byte, error) {
	url := a.cfg.LiteLLMAPIURL + path
	var bodyReader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, fmt.Errorf("marshal: %w", err)
		}
		bodyReader = bytes.NewReader(b)
	}

	req, err := http.NewRequestWithContext(ctx, method, url, bodyReader)
	if err != nil {
		return 0, nil, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+a.cfg.LiteLLMMasterKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := a.http.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("do %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, respBody, nil
}

func (a *App) findLiteLLMUserByEmail(ctx context.Context, email string) (map[string]any, error) {
	status, body, err := a.liteLLMRequest(ctx, http.MethodGet, "/user/list?user_email="+email, nil)
	if err != nil {
		return nil, err
	}
	if status != 200 {
		return nil, nil
	}

	var data struct {
		Users []map[string]any `json:"users"`
	}
	if err := json.Unmarshal(body, &data); err != nil {
		return nil, fmt.Errorf("unmarshal user/list: %w", err)
	}
	if len(data.Users) > 0 {
		return data.Users[0], nil
	}
	return nil, nil
}

// ensureLiteLLMUser creates or finds a user in LiteLLM matching the given OpenWebUI user.
// Does NOT manage keys — key lifecycle is handled exclusively by provisionUserKey under lock.
func (a *App) ensureLiteLLMUser(ctx context.Context, userID, email, name string) (string, error) {
	status, body, err := a.liteLLMRequest(ctx, http.MethodGet, "/user/info?user_id="+userID, nil)
	if err != nil {
		return "", err
	}

	if status != 404 {
		a.reconcileLiteLLMUser(ctx, userID, email, name, body)
		return userID, nil
	}

	// Not found by ID — search by email (user may have been created in LiteLLM before provisioner)
	existing, err := a.findLiteLLMUserByEmail(ctx, email)
	if err != nil {
		return "", err
	}
	if existing != nil {
		litellmUID, _ := existing["user_id"].(string)
		slog.Info("[user] found by email, mapping UIDs", "owui", userID, "litellm", litellmUID)
		a.saveUIDMapping(ctx, userID, litellmUID)
		status2, body2, _ := a.liteLLMRequest(ctx, http.MethodGet, "/user/info?user_id="+litellmUID, nil)
		if status2 == 200 {
			a.reconcileLiteLLMUser(ctx, litellmUID, email, name, body2)
		}
		return litellmUID, nil
	}

	// Create with OpenWebUI user_id so both systems use the same ID
	payload := map[string]any{
		"user_id":         userID,
		"user_email":      email,
		"user_alias":      name,
		"user_role":       "internal_user",
		"max_budget":      a.cfg.DefaultUserBudget,
		"budget_duration": a.cfg.DefaultBudgetDur,
	}

	status, body, err = a.liteLLMRequest(ctx, http.MethodPost, "/user/new", payload)
	if err != nil {
		return "", err
	}

	if status == 409 {
		slog.Warn("[user] 409 conflict on create, retrying email search", "email", email)
		existing, err := a.findLiteLLMUserByEmail(ctx, email)
		if err != nil {
			return "", err
		}
		if existing != nil {
			litellmUID, _ := existing["user_id"].(string)
			a.saveUIDMapping(ctx, userID, litellmUID)
			return litellmUID, nil
		}
		return "", fmt.Errorf("409 Conflict creating user %s but cannot find existing", email)
	}

	if status < 200 || status >= 300 {
		return "", fmt.Errorf("POST /user/new returned %d: %s", status, truncate(string(body), 300))
	}

	// NOTE: /user/new auto-generates a key which we intentionally ignore.
	// It becomes a temporary orphan, cleaned up by deleteAllUserKeys in provisionUserKey (under lock).

	slog.Info("[user] created in LiteLLM", "user_id", userID, "email", email)
	return userID, nil
}


func (a *App) reconcileLiteLLMUser(ctx context.Context, userID, email, name string, infoBody []byte) {
	if infoBody == nil {
		return
	}

	var data struct {
		UserInfo struct {
			Email     string   `json:"user_email"`
			Alias     string   `json:"user_alias"`
			Budget    *float64 `json:"max_budget"`
			BudgetDur string   `json:"budget_duration"`
		} `json:"user_info"`
	}
	if err := json.Unmarshal(infoBody, &data); err != nil {
		slog.Warn("[user] reconcile: parse failed", "user_id", userID, "err", err)
		return
	}

	updates := map[string]any{"user_id": userID}
	needsUpdate := false

	if email != "" && data.UserInfo.Email != email {
		updates["user_email"] = email
		needsUpdate = true
	}
	if name != "" && data.UserInfo.Alias != name {
		updates["user_alias"] = name
		needsUpdate = true
	}
	// Budget fields are set only on creation and managed via LiteLLM UI afterwards
	if data.UserInfo.Budget == nil {
		updates["max_budget"] = a.cfg.DefaultUserBudget
		needsUpdate = true
	}
	if data.UserInfo.BudgetDur == "" {
		updates["budget_duration"] = a.cfg.DefaultBudgetDur
		needsUpdate = true
	}

	if !needsUpdate {
		return
	}

	slog.Info("[user] reconciling", "user_id", userID, "fields", len(updates)-1)
	_, _, reconcileErr := a.liteLLMRequest(ctx, http.MethodPost, "/user/update", updates)
	if reconcileErr != nil {
		slog.Warn("[user] reconcile failed", "user_id", userID, "err", reconcileErr)
	}
}

// ── UID mapping (OpenWebUI UID → LiteLLM UID) ──────────────────────────────

// saveUIDMapping stores OpenWebUI UID → LiteLLM UID mapping when the two IDs differ.
func (a *App) saveUIDMapping(ctx context.Context, owuiUID, litellmUID string) {
	if owuiUID == litellmUID {
		return
	}
	_, err := a.db.Exec(ctx,
		`INSERT INTO provisioner_uid_map (owui_uid, litellm_uid) VALUES ($1, $2)
		 ON CONFLICT (owui_uid) DO UPDATE SET litellm_uid = $2`,
		owuiUID, litellmUID)
	if err != nil {
		slog.Warn("[user] uid mapping failed", "owui", owuiUID, "litellm", litellmUID, "err", err)
	}
	a.uidMap.LoadOrStore(owuiUID, litellmUID)
}

// resolveLiteLLMUID translates OpenWebUI UID → LiteLLM UID (cached, identity-mapped).
func (a *App) resolveLiteLLMUID(ctx context.Context, owuiUID string) string {
	if v, ok := a.uidMap.Load(owuiUID); ok {
		return v.(string)
	}
	var litellmUID string
	err := a.db.QueryRow(ctx,
		`SELECT litellm_uid FROM provisioner_uid_map WHERE owui_uid = $1`,
		owuiUID).Scan(&litellmUID)
	if err == nil && litellmUID != "" {
		a.uidMap.Store(owuiUID, litellmUID)
		return litellmUID
	}
	// Cache identity mapping to avoid DB query on every proxy request
	a.uidMap.Store(owuiUID, owuiUID)
	return owuiUID
}

// ── Per-user key management ──────────────────────────────────────────────────

func (a *App) cacheKey(userID, key string) {
	a.keyCache.Store(userID, &cachedKey{
		key:       key,
		expiresAt: time.Now().Add(time.Duration(a.cfg.KeyCacheTTLSeconds) * time.Second),
	})
}

// saveUserKey stores a key in Postgres and memory cache.
func (a *App) saveUserKey(ctx context.Context, userID, key, tokenID string) {
	_, err := a.db.Exec(ctx,
		`INSERT INTO provisioner_keys (user_id, api_key, token_id) VALUES ($1, $2, $3)
		 ON CONFLICT (user_id) DO UPDATE SET api_key = $2, token_id = $3, updated_at = NOW()`,
		userID, key, tokenID)
	if err != nil {
		slog.Error("[key] save failed", "user_id", userID, "err", err)
		return
	}
	a.cacheKey(userID, key)
}

// getUserKeyLock returns a per-user mutex for serializing provisioning.
func (a *App) getUserKeyLock(userID string) *sync.Mutex {
	v, _ := a.provisionLocks.LoadOrStore(userID, &sync.Mutex{})
	return v.(*sync.Mutex)
}

func (a *App) getUserKey(ctx context.Context, userID, userEmail string) (string, error) {
	// Level 1: in-memory cache
	if val, ok := a.keyCache.Load(userID); ok {
		ck := val.(*cachedKey)
		if time.Now().Before(ck.expiresAt) {
			return ck.key, nil
		}
		a.keyCache.Delete(userID)
	}

	// Level 2: Postgres
	var key string
	err := a.db.QueryRow(ctx,
		`SELECT api_key FROM provisioner_keys WHERE user_id = $1`, userID).Scan(&key)
	if err == nil && key != "" {
		a.cacheKey(userID, key)
		return key, nil
	}
	if err != nil && err != pgx.ErrNoRows {
		slog.Warn("[key] DB lookup failed, provisioning new", "user_id", userID, "err", err)
	}

	// Level 3: create new key
	return a.provisionUserKey(ctx, userID, userEmail)
}

func (a *App) provisionUserKey(ctx context.Context, userID, userEmail string) (string, error) {
	mu := a.getUserKeyLock(userID)
	mu.Lock()
	defer mu.Unlock()

	// Double-check Postgres after acquiring lock (another goroutine may have just finished)
	var existingKey string
	err := a.db.QueryRow(ctx,
		`SELECT api_key FROM provisioner_keys WHERE user_id = $1`, userID).Scan(&existingKey)
	if err == nil && existingKey != "" {
		a.cacheKey(userID, existingKey)
		return existingKey, nil
	}

	// Ensure user exists in LiteLLM with budget before creating a key.
	// This covers the lazy-provision path (first proxy request before webhook/sync).
	if _, err := a.ensureLiteLLMUser(ctx, userID, userEmail, ""); err != nil {
		return "", fmt.Errorf("ensure user before key: %w", err)
	}

	// Delete ALL keys for this user in LiteLLM (auto-keys, orphans from past races, stale keys).
	// Safe: we're under per-user lock, so no concurrent provisioning can happen.
	a.deleteAllUserKeys(ctx, userID)

	// Create new key — alias includes email for readability in LiteLLM UI
	keyAlias := "proxy-" + userID
	if userEmail != "" {
		keyAlias = "proxy-" + userEmail
	}
	// No max_budget on the key — budget is enforced at user level only.
	payload := map[string]any{
		"user_id":   userID,
		"key_alias": keyAlias,
	}

	status, body, err := a.liteLLMRequest(ctx, http.MethodPost, "/key/generate", payload)
	if err != nil {
		return "", fmt.Errorf("provisionUserKey: %w", err)
	}
	if status < 200 || status >= 300 {
		return "", fmt.Errorf("POST /key/generate returned %d: %s", status, truncate(string(body), 300))
	}

	var result struct {
		Key   string `json:"key"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return "", fmt.Errorf("unmarshal key/generate: %w", err)
	}

	a.saveUserKey(ctx, userID, result.Key, result.Token)
	slog.Info("[key] provisioned", "user_id", userID)
	return result.Key, nil
}

// deleteLiteLLMKey deletes a key from LiteLLM by its token_id (hash).
// No-op if tokenID is empty.
func (a *App) deleteLiteLLMKey(ctx context.Context, tokenID string) {
	if tokenID == "" {
		return
	}
	_, _, err := a.liteLLMRequest(ctx, http.MethodPost, "/key/delete", map[string]any{"keys": []string{tokenID}})
	if err != nil {
		slog.Warn("[key] LiteLLM delete failed", "token_id", truncate(tokenID, 12), "err", err)
	}
}

// getStoredTokenID reads the token_id for a user from provisioner_keys.
func (a *App) getStoredTokenID(ctx context.Context, userID string) string {
	var tokenID string
	a.db.QueryRow(ctx,
		`SELECT token_id FROM provisioner_keys WHERE user_id = $1`, userID).Scan(&tokenID)
	return tokenID
}

// deleteAllUserKeys deletes ALL keys for a user in LiteLLM (not just the tracked one).
// Uses /user/info to discover all keys. Fail-open: logs warnings on errors.
func (a *App) deleteAllUserKeys(ctx context.Context, litellmUID string) {
	status, body, err := a.liteLLMRequest(ctx, http.MethodGet, "/user/info?user_id="+litellmUID, nil)
	if err != nil || status != 200 {
		slog.Warn("[key] deleteAllUserKeys: user info failed", "user_id", litellmUID, "status", status, "err", err)
		return
	}

	var info struct {
		Keys []struct {
			Token string `json:"token"`
		} `json:"keys"`
	}
	if err := json.Unmarshal(body, &info); err != nil {
		slog.Warn("[key] deleteAllUserKeys: parse failed", "user_id", litellmUID, "err", err)
		return
	}

	if len(info.Keys) == 0 {
		return
	}
	for _, k := range info.Keys {
		if k.Token != "" {
			a.deleteLiteLLMKey(ctx, k.Token)
		}
	}
	slog.Info("[key] deleted all user keys", "user_id", litellmUID, "count", len(info.Keys))
}

// cleanDuplicateKeys ensures a user has only the expected key in LiteLLM.
// Deletes any extra keys (orphans from past races). No-op if expectedTokenID is empty.
func (a *App) cleanDuplicateKeys(ctx context.Context, litellmUID, expectedTokenID string) {
	if expectedTokenID == "" {
		return
	}
	status, body, err := a.liteLLMRequest(ctx, http.MethodGet, "/user/info?user_id="+litellmUID, nil)
	if err != nil || status != 200 {
		return
	}
	var info struct {
		Keys []struct {
			Token string `json:"token"`
		} `json:"keys"`
	}
	if json.Unmarshal(body, &info) != nil {
		return
	}
	for _, k := range info.Keys {
		if k.Token != "" && k.Token != expectedTokenID {
			slog.Info("[sync] deleting duplicate key", "user_id", litellmUID, "token_id", truncate(k.Token, 12))
			a.deleteLiteLLMKey(ctx, k.Token)
		}
	}
}

// invalidateAndDeleteKey removes key from all layers (cache, DB, LiteLLM).
func (a *App) invalidateAndDeleteKey(ctx context.Context, userID string) {
	a.keyCache.Delete(userID)

	tokenID := a.getStoredTokenID(ctx, userID)

	_, err := a.db.Exec(ctx, `DELETE FROM provisioner_keys WHERE user_id = $1`, userID)
	if err != nil {
		slog.Warn("[key] DB delete failed", "user_id", userID, "err", err)
	}

	a.deleteLiteLLMKey(ctx, tokenID)
	slog.Info("[key] invalidated", "user_id", userID)
}

// validateKeyWithLiteLLM checks if a key exists in LiteLLM. Fail-open on errors.
func (a *App) validateKeyWithLiteLLM(ctx context.Context, tokenID string) bool {
	if tokenID == "" {
		return true // can't validate without token_id, assume valid
	}
	status, _, err := a.liteLLMRequest(ctx, http.MethodGet, "/key/info?key="+tokenID, nil)
	if err != nil {
		slog.Warn("[key] validate failed, assuming valid", "err", err)
		return true // fail-open: don't invalidate on network errors
	}
	return status == 200
}

// ── Default group management ─────────────────────────────────────────────────

func newUUID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = (b[6] & 0x0F) | 0x40 // version 4
	b[8] = (b[8] & 0x3F) | 0x80 // variant 1
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		uint32(b[0])<<24|uint32(b[1])<<16|uint32(b[2])<<8|uint32(b[3]),
		uint16(b[4])<<8|uint16(b[5]),
		uint16(b[6])<<8|uint16(b[7]),
		uint16(b[8])<<8|uint16(b[9]),
		uint64(b[10])<<40|uint64(b[11])<<32|uint64(b[12])<<24|uint64(b[13])<<16|uint64(b[14])<<8|uint64(b[15]))
}

func (a *App) getAdminUserID(ctx context.Context) (string, error) {
	var id string
	err := a.db.QueryRow(ctx,
		`SELECT id FROM "user" WHERE role = 'admin' ORDER BY created_at LIMIT 1`).Scan(&id)
	return id, err
}

// ensureDefaultGroup creates the default OWUI group if needed (cached).
func (a *App) ensureDefaultGroup(ctx context.Context) (string, error) {
	if a.defaultGroupID != "" {
		return a.defaultGroupID, nil
	}

	var groupID string
	err := a.db.QueryRow(ctx,
		`SELECT id FROM "group" WHERE name = $1`, a.cfg.DefaultGroupName).Scan(&groupID)
	if err == nil && groupID != "" {
		a.defaultGroupID = groupID
		return groupID, nil
	}

	ownerID, err := a.getAdminUserID(ctx)
	if err != nil {
		return "", fmt.Errorf("no admin user found for group owner: %w", err)
	}

	groupID = newUUID()
	now := time.Now().Unix()
	_, err = a.db.Exec(ctx,
		`INSERT INTO "group" (id, user_id, name, description, data, permissions, created_at, updated_at)
		 VALUES ($1, $2, $3, '', '{"config": {"share": "members"}}', '{}', $4, $4)
		 ON CONFLICT DO NOTHING`,
		groupID, ownerID, a.cfg.DefaultGroupName, now)
	if err != nil {
		return "", fmt.Errorf("create default group: %w", err)
	}

	// Re-read in case of ON CONFLICT (another instance created it)
	err = a.db.QueryRow(ctx,
		`SELECT id FROM "group" WHERE name = $1`, a.cfg.DefaultGroupName).Scan(&groupID)
	if err != nil {
		return "", fmt.Errorf("read default group: %w", err)
	}

	a.defaultGroupID = groupID
	slog.Info("[group] created default", "name", a.cfg.DefaultGroupName)
	return groupID, nil
}

// ensureUserInDefaultGroup adds a user to the default group (idempotent).
func (a *App) ensureUserInDefaultGroup(ctx context.Context, userID string) {
	groupID, err := a.ensureDefaultGroup(ctx)
	if err != nil {
		slog.Warn("[group] ensure failed", "err", err)
		return
	}

	_, err = a.db.Exec(ctx,
		`INSERT INTO group_member (id, group_id, user_id, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $4)
		 ON CONFLICT (group_id, user_id) DO NOTHING`,
		newUUID(), groupID, userID, time.Now().Unix())
	if err != nil {
		slog.Warn("[group] add member failed", "user_id", userID, "err", err)
	}
}

// ensureDefaultGroupModelAccess registers DEFAULT_GROUP_MODELS and grants access.
func (a *App) ensureDefaultGroupModelAccess(ctx context.Context) bool {
	if len(a.cfg.DefaultGroupModels) == 0 {
		return true // nothing to do
	}
	groupID, err := a.ensureDefaultGroup(ctx)
	if err != nil {
		return false
	}

	ownerID, err := a.getAdminUserID(ctx)
	if err != nil {
		slog.Warn("[group] no admin user for model owner", "err", err)
		return false
	}

	allOK := true
	now := time.Now().Unix()
	for _, model := range a.cfg.DefaultGroupModels {
		// Ensure model exists in the model table (required for access_grant to take effect)
		_, err := a.db.Exec(ctx,
			`INSERT INTO model (id, user_id, name, meta, params, is_active, created_at, updated_at)
			 VALUES ($1, $2, $1, '{"profile_image_url": "/static/favicon.png"}', '{}', true, $3, $3)
			 ON CONFLICT (id) DO NOTHING`,
			model, ownerID, now)
		if err != nil {
			slog.Warn("[group] model insert failed", "model", model, "err", err)
			allOK = false
		}

		// Ensure access grant
		_, err = a.db.Exec(ctx,
			`INSERT INTO access_grant (id, resource_type, resource_id, principal_type, principal_id, permission, created_at)
			 VALUES ($1, 'model', $2, 'group', $3, 'read', $4)
			 ON CONFLICT (resource_type, resource_id, principal_type, principal_id, permission) DO NOTHING`,
			newUUID(), model, groupID, now)
		if err != nil {
			slog.Warn("[group] access grant failed", "model", model, "err", err)
			allOK = false
		}
	}
	return allOK
}

// ── Reverse proxy ─────────────────────────────────────────────────────────────

// isBudgetedPath returns true for paths that consume budget (use per-user keys).
func isBudgetedPath(path string) bool {
	// Only chat/completions/embeddings consume budget
	return strings.HasPrefix(path, "/v1/chat/") ||
		strings.HasPrefix(path, "/v1/completions") ||
		strings.HasPrefix(path, "/v1/embeddings") ||
		strings.HasPrefix(path, "/v1/images/")
}

func (a *App) handleProxy(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Determine auth key: per-user or master
	userID := r.Header.Get("X-OpenWebUI-User-Id")
	userEmail := r.Header.Get("X-OpenWebUI-User-Email")
	authKey := a.cfg.LiteLLMMasterKey

	// Resolve OpenWebUI UID → LiteLLM UID (may differ if user was pre-created in LiteLLM)
	if userID != "" {
		userID = a.resolveLiteLLMUID(ctx, userID)
	}

	if isBudgetedPath(r.URL.Path) {
		if userID == "" {
			slog.Warn("[proxy] no user ID on budgeted path")
			http.Error(w, `{"error":"user identification required"}`, http.StatusForbidden)
			return
		}
		key, err := a.getUserKey(ctx, userID, userEmail)
		if err != nil {
			slog.Error("[proxy] key lookup failed", "user_id", userID, "err", err)
			http.Error(w, `{"error":"service temporarily unavailable, please retry"}`, http.StatusServiceUnavailable)
			return
		}
		authKey = key
	}

	// Read request body
	reqBody, err := io.ReadAll(r.Body)
	if err != nil {
		slog.Error("[proxy] read body failed", "err", err)
		http.Error(w, "read error", http.StatusBadGateway)
		return
	}

	// Detect streaming
	isStream := false
	if len(reqBody) > 0 {
		var partial struct {
			Stream any `json:"stream"`
		}
		if json.Unmarshal(reqBody, &partial) == nil {
			switch v := partial.Stream.(type) {
			case bool:
				isStream = v
			}
		}
	}

	// Build upstream URL
	upstreamURL := a.cfg.LiteLLMInternalURL + r.URL.Path
	if r.URL.RawQuery != "" {
		upstreamURL += "?" + r.URL.RawQuery
	}

	// Create upstream request
	var bodyReader io.Reader
	if len(reqBody) > 0 {
		bodyReader = bytes.NewReader(reqBody)
	}

	upReq, err := http.NewRequestWithContext(ctx, r.Method, upstreamURL, bodyReader)
	if err != nil {
		slog.Error("[proxy] create upstream request failed", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	// Copy headers from original request
	copyHeaders(upReq.Header, r.Header)
	upReq.Header.Set("Authorization", "Bearer "+authKey)

	client := a.http
	if isStream {
		client = a.streamHTTP
	}

	resp, err := client.Do(upReq)
	if err != nil {
		slog.Error("[proxy] upstream request failed", "err", err)
		http.Error(w, "upstream error", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	// On 401 (invalid/stale key), invalidate cache and retry once with a fresh key
	if resp.StatusCode == 401 && userID != "" && isBudgetedPath(r.URL.Path) {
		resp.Body.Close()
		slog.Warn("[proxy] 401, retrying with new key", "user_id", userID)
		a.invalidateAndDeleteKey(ctx, userID)

		newKey, err := a.getUserKey(ctx, userID, userEmail)
		if err != nil {
			slog.Error("[proxy] retry key lookup failed", "user_id", userID, "err", err)
			http.Error(w, "key provisioning error", http.StatusBadGateway)
			return
		}

		// Rebuild upstream request with new key
		var retryBody io.Reader
		if len(reqBody) > 0 {
			retryBody = bytes.NewReader(reqBody)
		}
		retryReq, _ := http.NewRequestWithContext(ctx, r.Method, upstreamURL, retryBody)
		copyHeaders(retryReq.Header, r.Header)
		retryReq.Header.Set("Authorization", "Bearer "+newKey)

		resp, err = client.Do(retryReq)
		if err != nil {
			slog.Error("[proxy] retry upstream failed", "err", err)
			http.Error(w, "upstream error", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
	}

	// Streaming error: don't copy upstream headers (Content-Length mismatch),
	// send error wrapped in SSE so OpenWebUI sees a complete stream.
	if isStream && resp.StatusCode >= 400 {
		errBody, _ := io.ReadAll(resp.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(resp.StatusCode)
		fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", string(errBody))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		return
	}

	// Copy response headers for normal responses
	for k, vv := range resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}

	if isStream {
		a.proxyStream(w, resp)
	} else {
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
	}
}

func (a *App) proxyStream(w http.ResponseWriter, resp *http.Response) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(resp.StatusCode)

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 256*1024), 256*1024)
	for scanner.Scan() {
		line := scanner.Text()
		w.Write([]byte(line + "\n"))
		flusher.Flush()
	}
	if err := scanner.Err(); err != nil {
		slog.Warn("[proxy] stream scan error", "err", err)
	}
}

// ── Webhook handler ────────────────────────────────────────────────────────────

func (a *App) handleWebhook(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	body, err := io.ReadAll(r.Body)
	if err != nil {
		slog.Error("[webhook] read body failed", "err", err)
		http.Error(w, "read error", http.StatusBadRequest)
		return
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		slog.Error("[webhook] invalid JSON", "err", err)
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	action := strVal(payload["action"])
	event := strVal(payload["event"])

	if action != "signup" && event != "new_user" {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ignored"))
		return
	}

	// Parse user data (can be string or object)
	userData := parseUserData(payload["user"])
	email := strVal(userData["email"])
	name := strVal(userData["name"])
	userID := strVal(userData["id"])

	if email == "" {
		http.Error(w, "missing email", http.StatusBadRequest)
		return
	}

	// Look up user_id if not in payload
	if userID == "" {
		var err error
		userID, _, err = a.findUserByEmail(ctx, email)
		if err != nil {
			slog.Error("[webhook] DB lookup failed", "email", email, "err", err)
			http.Error(w, "db error", http.StatusInternalServerError)
			return
		}
		if userID == "" {
			slog.Warn("[webhook] user not found", "email", email)
			http.Error(w, "user not found", http.StatusNotFound)
			return
		}
	}

	slog.Info("[webhook] provisioning", "email", email, "user_id", userID)

	litellmUID, err := a.ensureLiteLLMUser(ctx, userID, email, name)
	if err != nil {
		slog.Error("[webhook] ensure user failed", "err", err)
		http.Error(w, "provisioning error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	if _, err := a.getUserKey(ctx, litellmUID, email); err != nil {
		slog.Error("[webhook] key provisioning failed", "err", err)
		http.Error(w, "key provisioning error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	a.ensureUserInDefaultGroup(ctx, userID)

	slog.Info("[webhook] done", "email", email)
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}

// ── Sync loop ──────────────────────────────────────────────────────────────────

func (a *App) syncLoop(ctx context.Context) {
	slog.Info("[sync] loop started", "interval", a.cfg.SyncIntervalSeconds)

	// Wait for services to be ready
	select {
	case <-time.After(10 * time.Second):
	case <-ctx.Done():
		return
	}

	ticker := time.NewTicker(time.Duration(a.cfg.SyncIntervalSeconds) * time.Second)
	defer ticker.Stop()

	for {
		if a.syncMu.TryLock() {
			a.syncOnce(ctx)
			a.syncMu.Unlock()
		} else {
			slog.Info("[sync] previous cycle still running, skipping")
		}

		select {
		case <-ticker.C:
		case <-ctx.Done():
			slog.Info("[sync] loop stopped")
			return
		}
	}
}

func (a *App) syncOnce(ctx context.Context) {

	// Ensure default group and model access grants exist (retries until success)
	if !a.modelsReady.Load() {
		if a.ensureDefaultGroupModelAccess(ctx) {
			a.modelsReady.Store(true)
		}
	}

	var stats struct {
		users, keysOK, keysProvisioned, keysInvalidated, errors int
	}

	// Get all users from OpenWebUI DB — collect into slice and close rows early
	// to free the DB connection before processing (which makes HTTP calls).
	type syncUser struct{ id, email, name string }
	var users []syncUser

	rows, err := a.db.Query(ctx,
		`SELECT id, email, name FROM "user" WHERE role != 'admin' ORDER BY id`)
	if err != nil {
		slog.Error("[sync] query users failed", "err", err)
		return
	}
	for rows.Next() {
		var u syncUser
		if err := rows.Scan(&u.id, &u.email, &u.name); err != nil {
			slog.Error("[sync] scan user failed", "err", err)
			stats.errors++
			continue
		}
		users = append(users, u)
	}
	rows.Close()

	stats.users = len(users)

	// Collect active LiteLLM UIDs for cache cleanup (may differ from OpenWebUI UIDs)
	activeIDs := make(map[string]bool, len(users))

	// Batch-load all existing keys from provisioner_keys to avoid N+1 queries
	keyMap := make(map[string]storedKey, len(users))
	keyRows, err := a.db.Query(ctx, `SELECT user_id, api_key, COALESCE(token_id, '') FROM provisioner_keys`)
	if err == nil {
		for keyRows.Next() {
			var uid, key, tid string
			if keyRows.Scan(&uid, &key, &tid) == nil {
				keyMap[uid] = storedKey{key, tid}
			}
		}
		keyRows.Close()
	}

	for _, u := range users {
		// Ensure user exists in LiteLLM
		litellmUID, err := a.ensureLiteLLMUser(ctx, u.id, u.email, u.name)
		if err != nil {
			slog.Error("[sync] user failed", "user_id", u.id, "err", err)
			stats.errors++
			continue
		}
		activeIDs[litellmUID] = true
		activeIDs[u.id] = true // uidMap is keyed by owui_uid

		// Ensure user is in the default OWUI group
		a.ensureUserInDefaultGroup(ctx, u.id)

		// Check if we already have a key for this user (from batch-loaded map)
		existing, hasKey := keyMap[litellmUID]
		if hasKey && existing.apiKey != "" {
			// Validate that the key is still alive in LiteLLM
			if a.validateKeyWithLiteLLM(ctx, existing.tokenID) {
				stats.keysOK++
				a.cacheKey(litellmUID, existing.apiKey)
				// Clean up duplicate keys (orphans from past races)
				a.cleanDuplicateKeys(ctx, litellmUID, existing.tokenID)
				continue
			}
			// Key is stale — delete from Postgres and re-provision below
			slog.Warn("[sync] stale key, re-provisioning", "user_id", litellmUID)
			a.invalidateAndDeleteKey(ctx, litellmUID)
			stats.keysInvalidated++
		}

		// No key or stale key — provision a new one
		if _, err := a.getUserKey(ctx, litellmUID, u.email); err != nil {
			slog.Error("[sync] key failed", "user_id", litellmUID, "err", err)
			stats.errors++
			continue
		}
		stats.keysProvisioned++
	}
	cleaned := cleanSyncMap(&a.keyCache, activeIDs)
	cleanSyncMap(&a.provisionLocks, activeIDs)
	cleanSyncMap(&a.uidMap, activeIDs)

	// Clean orphan rows from provisioner_keys (users deleted from OpenWebUI)
	orphansCleaned := a.cleanOrphanKeys(ctx, activeIDs, keyMap)

	slog.Info("[sync] done",
		"users", stats.users,
		"keys_ok", stats.keysOK,
		"keys_provisioned", stats.keysProvisioned,
		"keys_invalidated", stats.keysInvalidated,
		"errors", stats.errors,
		"cache_cleaned", cleaned,
		"orphans_cleaned", orphansCleaned,
	)
}

// cleanOrphanKeys removes provisioner_keys rows for users no longer in OpenWebUI.
// Uses the already-loaded keyMap to avoid re-querying the table.
func (a *App) cleanOrphanKeys(ctx context.Context, activeIDs map[string]bool, keyMap map[string]storedKey) int {
	var count int
	for uid, sk := range keyMap {
		if activeIDs[uid] {
			continue
		}
		a.deleteLiteLLMKey(ctx, sk.tokenID)
		if _, err := a.db.Exec(ctx, `DELETE FROM provisioner_keys WHERE user_id = $1`, uid); err != nil {
			slog.Warn("[sync] orphan delete failed", "user_id", uid, "err", err)
		}
		slog.Info("[sync] orphan cleaned", "user_id", uid)
		count++
	}
	return count
}

// ── Helpers ────────────────────────────────────────────────────────────────────

func copyHeaders(dst, src http.Header) {
	for k, vv := range src {
		for _, v := range vv {
			dst.Add(k, v)
		}
	}
}

func cleanSyncMap(m *sync.Map, keep map[string]bool) int {
	var removed int
	m.Range(func(key, _ any) bool {
		if !keep[key.(string)] {
			m.Delete(key)
			removed++
		}
		return true
	})
	return removed
}

func strVal(v any) string {
	if v == nil {
		return ""
	}
	switch val := v.(type) {
	case string:
		return val
	case float64:
		return strconv.FormatFloat(val, 'f', -1, 64)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func splitNonEmpty(s, sep string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, sep)
	var result []string
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			result = append(result, p)
		}
	}
	return result
}

func parseUserData(v any) map[string]any {
	if v == nil {
		return map[string]any{}
	}
	switch val := v.(type) {
	case map[string]any:
		return val
	case string:
		var data map[string]any
		if err := json.Unmarshal([]byte(val), &data); err != nil {
			slog.Warn("[webhook] bad user_data", "err", err)
			return map[string]any{}
		}
		return data
	default:
		return map[string]any{}
	}
}
