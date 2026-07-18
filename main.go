package main

import (
	"fmt"
	"log"
	"net/http"
	"time"

	"EmbyOne/config"
	"EmbyOne/controller"
	"EmbyOne/model"
	"EmbyOne/router"
	"EmbyOne/service"
	"EmbyOne/store"

	"golang.org/x/time/rate"
)

func main() {
	// Load configuration
	cfg, err := config.Load("config.yaml")
	if err != nil {
		log.Fatalf("[Main] Failed to load config: %v", err)
	}

	log.Printf("[Main] Loaded %d server group(s)", len(cfg.ServerGroups))

	// Initialize SQLite store
	db, err := store.New(cfg.DBPath)
	if err != nil {
		log.Fatalf("[Main] Failed to initialize database: %v", err)
	}
	defer db.Close()
	log.Printf("[Main] Database initialized: %s", cfg.DBPath)

	// Build server groups with account pools
	var groups []*model.ServerGroup
	for _, sgCfg := range cfg.ServerGroups {
		var accounts []*model.Account
		for _, accCfg := range sgCfg.Accounts {
			accounts = append(accounts, model.NewAccount(
				accCfg.Name,
				sgCfg.ServerURL,
				accCfg.Username,
				accCfg.Password,
				accCfg.ApiKey,
			))
			log.Printf("[Main] Registered account: %s/%s -> %s", sgCfg.Name, accCfg.Name, sgCfg.ServerURL)
		}

		groups = append(groups, &model.ServerGroup{
			Name:      sgCfg.Name,
			ServerURL: sgCfg.ServerURL,
			Priority:  sgCfg.Priority,
			Pool:      model.NewAccountPool(accounts),
		})
		log.Printf("[Main] Server group: %s (priority: %d, accounts: %d)", sgCfg.Name, sgCfg.Priority, len(accounts))
	}

	groupMgr := model.NewServerGroupManager(groups)

	// Create services
	embySvc := service.NewEmbyService(groupMgr, db)

	// Start health check if enabled
	if cfg.HealthCheck.Enabled {
		interval := time.Duration(cfg.HealthCheck.IntervalSec) * time.Second
		embySvc.StartHealthCheck(interval)
		log.Printf("[Main] Health check enabled (interval: %ds)", cfg.HealthCheck.IntervalSec)
	}

	// Create controllers
	urlHashID := cfg.STRM.URLHashID
	proxyCtrl := controller.NewProxyController(groupMgr, embySvc, urlHashID, cfg.STRM.SubtitlePublicPath)

	// Setup STRM sync if enabled
	var strmCtrl *controller.STRMController
	if cfg.STRM.Enabled {
		syncOpts := service.SyncOptions{
			SyncNFO:          cfg.STRM.SyncNFO,
			SyncImages:       cfg.STRM.SyncImages,
			SyncSubtitles:    cfg.STRM.SyncSubtitles,
			SubtitleLazyLoad: cfg.STRM.SubtitleLazyLoad,
		}
		strmSyncSvc := service.NewSTRMSyncService(groupMgr, embySvc, cfg.STRM.OutputDir, cfg.STRM.ProxyURL, urlHashID, cfg.STRM.Mode, syncOpts, db, cfg.STRM.RateLimit)
		strmCtrl = controller.NewSTRMController(strmSyncSvc)

		strmSyncSvc.StartScheduler(cfg.STRM.FullSyncIntervalMin, cfg.STRM.IncrementalIntervalMin, cfg.STRM.AuditIntervalMin)

		// Setup subtitle service for subtitle file serving and optional lazy loading.
		if cfg.STRM.SyncSubtitles {
			var rateLimiter *rate.Limiter
			if cfg.STRM.RateLimit > 0 {
				rateLimiter = rate.NewLimiter(rate.Limit(cfg.STRM.RateLimit), cfg.STRM.RateLimit)
			}
			subtitleSvc := service.NewSubtitleService(groupMgr, embySvc, db, cfg.STRM.OutputDir, rateLimiter)
			proxyCtrl.SetSubtitleService(subtitleSvc)
			log.Printf("[Main] Subtitle file handler enabled at %s", cfg.STRM.SubtitlePublicPath)
			if cfg.STRM.SubtitleLazyLoad {
				log.Printf("[Main] Subtitle lazy-load enabled: subtitles will be downloaded on-demand during playback")
				log.Printf("[Main] Warning: subtitle_lazy_load=true requires Jellyfin subtitle requests to be mapped to %s (for example, rewrite /strm/*.ass to %s/*.ass via Caddy)", cfg.STRM.SubtitlePublicPath, cfg.STRM.SubtitlePublicPath)
			}
		}

		log.Printf("[Main] STRM sync enabled (mode: %s, output: %s, proxy_url: %s, url_hash_id: %s, subtitle_public_path: %s)", cfg.STRM.Mode, cfg.STRM.OutputDir, cfg.STRM.ProxyURL, urlHashID, cfg.STRM.SubtitlePublicPath)
		if cfg.STRM.FullSyncIntervalMin > 0 {
			log.Printf("[Main] STRM full sync every %d minutes", cfg.STRM.FullSyncIntervalMin)
		}
		if cfg.STRM.IncrementalIntervalMin > 0 {
			log.Printf("[Main] STRM incremental sync every %d minutes", cfg.STRM.IncrementalIntervalMin)
		}
		if cfg.STRM.AuditIntervalMin > 0 {
			log.Printf("[Main] STRM audit every %d minutes", cfg.STRM.AuditIntervalMin)
		}
		log.Printf("[Main] STRM sync will NOT run on startup. Use POST /strm/sync/full to trigger manually.")
	}

	// Setup router
	handler := router.Setup(proxyCtrl, strmCtrl, urlHashID, cfg.STRM.SubtitlePublicPath)

	// Start server
	addr := fmt.Sprintf(":%d", cfg.Server.Port)
	log.Printf("[Main] Starting EmbyOne on %s", addr)

	if err := http.ListenAndServe(addr, handler); err != nil {
		log.Fatalf("[Main] Server failed: %v", err)
	}
}
