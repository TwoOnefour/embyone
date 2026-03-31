package config

import (
	"crypto/sha256"
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

type ServerConfig struct {
	Port int `yaml:"port"`
}

type AccountConfig struct {
	Name     string `yaml:"name"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
	ApiKey   string `yaml:"api_key"`
}

type ServerGroupConfig struct {
	Name      string          `yaml:"name"`
	ServerURL string          `yaml:"server_url"`
	Priority  int             `yaml:"priority"`
	Accounts  []AccountConfig `yaml:"accounts"`
}

type HealthCheckConfig struct {
	Enabled     bool `yaml:"enabled"`
	IntervalSec int  `yaml:"interval_sec"`
}

type STRMConfig struct {
	Enabled                bool   `yaml:"enabled"`
	Mode                   string `yaml:"mode"` // "302" = redirect to source, "proxy" = reverse proxy with zero-copy
	OutputDir              string `yaml:"output_dir"`
	ProxyURL               string `yaml:"proxy_url"`
	URLHashID              string `yaml:"url_hash_id"`
	FullSyncIntervalMin    int    `yaml:"full_sync_interval_min"`
	IncrementalIntervalMin int    `yaml:"incremental_interval_min"`
	SyncNFO                bool   `yaml:"sync_nfo"`
	SyncImages             bool   `yaml:"sync_images"`
	SyncSubtitles          bool   `yaml:"sync_subtitles"`
	SubtitleLazyLoad       bool   `yaml:"subtitle_lazy_load"` // true = download subtitles on-demand when video is played, false = download during sync
	RateLimit              int    `yaml:"rate_limit"`          // Max requests per second during sync, 0 = unlimited
}

type Config struct {
	Server       ServerConfig        `yaml:"server"`
	ServerGroups []ServerGroupConfig  `yaml:"server_groups"`
	HealthCheck  HealthCheckConfig    `yaml:"health_check"`
	STRM         STRMConfig           `yaml:"strm"`
	DBPath       string               `yaml:"db_path"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	// Defaults
	if cfg.Server.Port == 0 {
		cfg.Server.Port = 8080
	}

	if cfg.HealthCheck.IntervalSec == 0 {
		cfg.HealthCheck.IntervalSec = 60
	}

	if cfg.STRM.OutputDir == "" {
		cfg.STRM.OutputDir = "./strm_output"
	}

	if cfg.STRM.Mode == "" {
		cfg.STRM.Mode = "302"
	}

	if cfg.STRM.ProxyURL == "" {
		cfg.STRM.ProxyURL = fmt.Sprintf("http://localhost:%d", cfg.Server.Port)
	}

	if cfg.STRM.RateLimit == 0 {
		cfg.STRM.RateLimit = 50 // default: 50 requests per second
	}

	// Auto-generate URL hash ID from proxy_url if not configured
	if cfg.STRM.URLHashID == "" {
		hash := sha256.Sum256([]byte(cfg.STRM.ProxyURL))
		cfg.STRM.URLHashID = fmt.Sprintf("%x", hash[:8]) // 16-char hex string
	}

	// Default database path
	if cfg.DBPath == "" {
		cfg.DBPath = "./embyone.db"
	}

	// Validation
	if len(cfg.ServerGroups) == 0 {
		return nil, fmt.Errorf("no server_groups configured")
	}

	for i, sg := range cfg.ServerGroups {
		if sg.ServerURL == "" {
			return nil, fmt.Errorf("server_groups[%d] missing server_url", i)
		}
		if sg.Name == "" {
			cfg.ServerGroups[i].Name = fmt.Sprintf("group-%d", i)
		}
		if sg.Priority == 0 {
			cfg.ServerGroups[i].Priority = i + 1
		}
		if len(sg.Accounts) == 0 {
			return nil, fmt.Errorf("server_groups[%d] (%s) has no accounts", i, sg.Name)
		}
		for j, acc := range sg.Accounts {
			if acc.ApiKey == "" && (acc.Username == "" || acc.Password == "") {
				return nil, fmt.Errorf("server_groups[%d].accounts[%d] must have either api_key or username+password", i, j)
			}
		}
	}

	return &cfg, nil
}
