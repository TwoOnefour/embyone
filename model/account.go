package model

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Account represents an Emby account with its server and credentials.
type Account struct {
	Name      string
	ServerURL string
	Username  string
	Password  string
	ApiKey    string

	// Token cache
	mu          sync.RWMutex
	cachedToken string
	tokenExpiry time.Time

	// Health status
	healthy   atomic.Bool
	failCount atomic.Int32
	lastCheck time.Time
}

func NewAccount(name, serverURL, username, password, apiKey string) *Account {
	a := &Account{
		Name:      name,
		ServerURL: serverURL,
		Username:  username,
		Password:  password,
		ApiKey:    apiKey,
	}
	a.healthy.Store(true)
	return a
}

// GetCachedToken returns the cached token if still valid.
func (a *Account) GetCachedToken() (string, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.cachedToken != "" && time.Now().Before(a.tokenExpiry) {
		return a.cachedToken, true
	}
	return "", false
}

// SetCachedToken stores a token with an expiry duration.
func (a *Account) SetCachedToken(token string, ttl time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cachedToken = token
	a.tokenExpiry = time.Now().Add(ttl)
}

// ClearCachedToken invalidates the cached token immediately.
func (a *Account) ClearCachedToken() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cachedToken = ""
	a.tokenExpiry = time.Time{}
}

// IsHealthy returns whether the account is considered healthy.
func (a *Account) IsHealthy() bool {
	return a.healthy.Load()
}

// SetHealthy sets the health status of the account.
func (a *Account) SetHealthy(healthy bool) {
	a.healthy.Store(healthy)
	if healthy {
		a.failCount.Store(0)
	}
}

// IncrementFail increments the failure counter and marks unhealthy after threshold.
func (a *Account) IncrementFail() int32 {
	count := a.failCount.Add(1)
	if count >= 3 {
		a.healthy.Store(false)
		a.ClearCachedToken()
	}
	return count
}

// FailCount returns the current failure count.
func (a *Account) FailCount() int32 {
	return a.failCount.Load()
}

// AccountPool manages a pool of Emby accounts with round-robin selection.
type AccountPool struct {
	accounts []*Account
	counter  atomic.Uint64
}

func NewAccountPool(accounts []*Account) *AccountPool {
	return &AccountPool{
		accounts: accounts,
	}
}

// Next returns the next healthy account using round-robin.
// Returns nil if no healthy account is available.
func (p *AccountPool) Next() *Account {
	total := len(p.accounts)
	if total == 0 {
		return nil
	}

	// Try all accounts in round-robin order
	for i := 0; i < total; i++ {
		idx := p.counter.Add(1) - 1
		account := p.accounts[idx%uint64(total)]
		if account.IsHealthy() {
			return account
		}
	}

	return nil
}

// All returns all accounts in the pool.
func (p *AccountPool) All() []*Account {
	return p.accounts
}

// HasHealthy returns true if at least one account is healthy.
func (p *AccountPool) HasHealthy() bool {
	for _, acc := range p.accounts {
		if acc.IsHealthy() {
			return true
		}
	}
	return false
}

// ServerGroup represents a group of accounts sharing the same Emby server.
type ServerGroup struct {
	Name      string
	ServerURL string
	Priority  int
	Pool      *AccountPool
}

// IsAvailable returns true if the group has at least one healthy account.
func (g *ServerGroup) IsAvailable() bool {
	return g.Pool.HasHealthy()
}

// ServerGroupManager manages multiple server groups sorted by priority.
type ServerGroupManager struct {
	groups []*ServerGroup // sorted by priority (ascending)
}

func NewServerGroupManager(groups []*ServerGroup) *ServerGroupManager {
	// Sort by priority ascending
	sort.Slice(groups, func(i, j int) bool {
		return groups[i].Priority < groups[j].Priority
	})
	return &ServerGroupManager{groups: groups}
}

// All returns all server groups sorted by priority.
func (m *ServerGroupManager) All() []*ServerGroup {
	return m.groups
}

// Available returns all server groups that have at least one healthy account, sorted by priority.
func (m *ServerGroupManager) Available() []*ServerGroup {
	var result []*ServerGroup
	for _, g := range m.groups {
		if g.IsAvailable() {
			result = append(result, g)
		}
	}
	return result
}

// GetByName returns a server group by name.
func (m *ServerGroupManager) GetByName(name string) *ServerGroup {
	for _, g := range m.groups {
		if g.Name == name {
			return g
		}
	}
	return nil
}

// AllAccounts returns all accounts from all groups (for global health checks).
func (m *ServerGroupManager) AllAccounts() []*Account {
	var accounts []*Account
	for _, g := range m.groups {
		accounts = append(accounts, g.Pool.All()...)
	}
	return accounts
}
