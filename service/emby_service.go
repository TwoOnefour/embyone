package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"EmbyOne/model"
	"EmbyOne/store"
)

const (
	tokenTTL       = 24 * time.Hour
	authEndpoint   = "/emby/Users/AuthenticateByName"
	pingEndpoint   = "/emby/System/Ping"
	embyClientName = "EmbyOne"
	embyDeviceID   = "embyone-device"
	embyDeviceName = "EmbyOne"
	embyVersion    = "1.0.0"
)

// EmbyService handles Emby API interactions: authentication, token management, and health checks.
type EmbyService struct {
	groupMgr   *model.ServerGroupManager
	store      *store.Store
	httpClient *http.Client
}

func NewEmbyService(groupMgr *model.ServerGroupManager, st *store.Store) *EmbyService {
	return &EmbyService{
		groupMgr: groupMgr,
		store:    st,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// authResponse represents the Emby authentication response.
type authResponse struct {
	AccessToken string `json:"AccessToken"`
	User        struct {
		ID   string `json:"Id"`
		Name string `json:"Name"`
	} `json:"User"`
}

// GetToken returns a valid token for the given account.
// It uses cached token if available, otherwise authenticates.
func (s *EmbyService) GetToken(account *model.Account) (string, error) {
	// If api_key is set, use it directly
	if account.ApiKey != "" {
		return account.ApiKey, nil
	}

	// Check cached token
	if token, ok := account.GetCachedToken(); ok {
		return token, nil
	}

	// Authenticate
	token, err := s.authenticate(account)
	if err != nil {
		return "", fmt.Errorf("authentication failed for account %s: %w", account.Name, err)
	}

	account.SetCachedToken(token, tokenTTL)
	return token, nil
}

// GetTokenWithRetry tries all accounts in a group to get a valid token.
// Returns the account and token on success.
func (s *EmbyService) GetTokenWithRetry(group *model.ServerGroup) (*model.Account, string, error) {
	accounts := group.Pool.All()
	for _, account := range accounts {
		if !account.IsHealthy() {
			continue
		}
		token, err := s.GetToken(account)
		if err != nil {
			log.Printf("[EmbyService] Token failed for %s/%s: %v", group.Name, account.Name, err)
			account.IncrementFail()
			account.ClearCachedToken()
			continue
		}
		account.SetHealthy(true) // reset fail count on success
		return account, token, nil
	}
	return nil, "", fmt.Errorf("all accounts in group %s are unavailable", group.Name)
}

// ResolveResource finds the best source for a resource_id and returns the redirect URL.
// Tries sources in priority order with failover.
func (s *EmbyService) ResolveResource(resourceID string) (string, error) {
	sources, err := s.store.GetActiveResourceSources(resourceID)
	if err != nil {
		return "", fmt.Errorf("failed to query sources: %w", err)
	}
	if len(sources) == 0 {
		return "", fmt.Errorf("no active source for resource %s", resourceID)
	}

	// Try sources ordered by group priority
	availableGroups := s.groupMgr.Available()
	for _, group := range availableGroups {
		for _, src := range sources {
			if src.ServerGroup != group.Name {
				continue
			}
			// Found a matching source in this group, try to get token
			account, token, err := s.GetTokenWithRetry(group)
			if err != nil {
				log.Printf("[EmbyService] Group %s unavailable for resource %s: %v", group.Name, resourceID, err)
				// Mark this source as unavailable
				if storeErr := s.store.SetSourceStatus(resourceID, group.Name, "unavailable"); storeErr != nil {
					log.Printf("[EmbyService] Warning: failed to update source status: %v", storeErr)
				}
				break // try next group
			}

			redirectURL := s.BuildRedirectURL(account, token, src.MediaURL)
			log.Printf("[EmbyService] Resolved resource %s -> %s (group: %s, account: %s)",
				resourceID, account.ServerURL, group.Name, account.Name)
			return redirectURL, nil
		}
	}

	return "", fmt.Errorf("no available source for resource %s (tried %d sources)", resourceID, len(sources))
}

// authenticate performs username/password authentication against the Emby server.
func (s *EmbyService) authenticate(account *model.Account) (string, error) {
	url := strings.TrimRight(account.ServerURL, "/") + authEndpoint

	body, err := json.Marshal(map[string]string{
		"Username": account.Username,
		"Pw":       account.Password,
	})
	if err != nil {
		return "", fmt.Errorf("failed to marshal auth request: %w", err)
	}

	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("failed to create auth request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Emby-Authorization", fmt.Sprintf(
		`MediaBrowser Client="%s", Device="%s", DeviceId="%s", Version="%s"`,
		embyClientName, embyDeviceName, embyDeviceID, embyVersion,
	))

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("auth request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("auth returned status %d: %s", resp.StatusCode, string(respBody))
	}

	var authResp authResponse
	if err := json.NewDecoder(resp.Body).Decode(&authResp); err != nil {
		return "", fmt.Errorf("failed to decode auth response: %w", err)
	}

	if authResp.AccessToken == "" {
		return "", fmt.Errorf("empty access token in auth response")
	}

	log.Printf("[EmbyService] Authenticated account %s (user: %s)", account.Name, authResp.User.Name)
	return authResp.AccessToken, nil
}

// CheckHealth pings an Emby server to determine if it's reachable.
func (s *EmbyService) CheckHealth(account *model.Account) bool {
	url := strings.TrimRight(account.ServerURL, "/") + pingEndpoint

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	return resp.StatusCode == http.StatusOK
}

// ValidateToken verifies a token is still valid by calling a lightweight authenticated endpoint.
func (s *EmbyService) ValidateToken(account *model.Account, token string) bool {
	url := fmt.Sprintf("%s/emby/System/Info?api_key=%s", strings.TrimRight(account.ServerURL, "/"), token)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	return resp.StatusCode == http.StatusOK
}

// StartHealthCheck starts a background goroutine that periodically checks health.
func (s *EmbyService) StartHealthCheck(interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		// Run immediately on start
		s.runHealthChecks()

		for range ticker.C {
			s.runHealthChecks()
		}
	}()
}

func (s *EmbyService) runHealthChecks() {
	for _, group := range s.groupMgr.All() {
		groupWasAvailable := group.IsAvailable()

		for _, account := range group.Pool.All() {
			// Check connectivity
			healthy := s.CheckHealth(account)
			if healthy {
				// Also validate token if we have a cached one
				if token, ok := account.GetCachedToken(); ok {
					if !s.ValidateToken(account, token) {
						log.Printf("[HealthCheck] Token invalid for %s/%s, clearing cache", group.Name, account.Name)
						account.ClearCachedToken()
						// Try to re-authenticate
						if _, err := s.GetToken(account); err != nil {
							log.Printf("[HealthCheck] Re-auth failed for %s/%s: %v", group.Name, account.Name, err)
							healthy = false
						}
					}
				}
			}

			prev := account.IsHealthy()
			account.SetHealthy(healthy)

			if prev != healthy {
				status := "UP"
				if !healthy {
					status = "DOWN"
				}
				log.Printf("[HealthCheck] %s/%s (%s): %s", group.Name, account.Name, account.ServerURL, status)
			}
		}

		// If all accounts in a group went down, mark their sources as unavailable
		groupNowAvailable := group.IsAvailable()
		if groupWasAvailable && !groupNowAvailable {
			log.Printf("[HealthCheck] Group %s is now completely DOWN, marking sources unavailable", group.Name)
			if err := s.store.SetAllSourcesForGroup(group.Name, "unavailable"); err != nil {
				log.Printf("[HealthCheck] Warning: failed to mark sources unavailable: %v", err)
			}
		} else if !groupWasAvailable && groupNowAvailable {
			log.Printf("[HealthCheck] Group %s is now back UP, marking sources active", group.Name)
			if err := s.store.SetAllSourcesForGroup(group.Name, "active"); err != nil {
				log.Printf("[HealthCheck] Warning: failed to mark sources active: %v", err)
			}
		}
	}
}

// BuildRedirectURL constructs the full redirect URL with the token.
func (s *EmbyService) BuildRedirectURL(account *model.Account, token string, originalPath string) string {
	base := strings.TrimRight(account.ServerURL, "/")
	path := originalPath

	separator := "?"
	if strings.Contains(path, "?") {
		separator = "&"
	}

	return fmt.Sprintf("%s%s%sapi_key=%s", base, path, separator, token)
}

// GroupManager returns the server group manager.
func (s *EmbyService) GroupManager() *model.ServerGroupManager {
	return s.groupMgr
}
