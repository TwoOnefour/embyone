package router

import (
	"encoding/json"
	"net/http"
	"strings"

	"EmbyOne/controller"
)

// Setup registers all routes and returns the configured HTTP handler.
func Setup(proxyCtrl *controller.ProxyController, strmCtrl *controller.STRMController, urlHashID string, subtitlePublicPath string) http.Handler {
	mux := http.NewServeMux()

	// Health check endpoint
	mux.HandleFunc("/health", proxyCtrl.HandleHealth)

	// STRM sync endpoints
	if strmCtrl != nil {
		mux.HandleFunc("/strm/sync/full", strmCtrl.HandleFullSync)
		mux.HandleFunc("/strm/sync/incremental", strmCtrl.HandleIncrementalSync)
		mux.HandleFunc("/strm/sync/metadata", strmCtrl.HandleMetadataSync)
		mux.HandleFunc("/strm/sync/nfo", strmCtrl.HandleNFOReload)
		mux.HandleFunc("/strm/sync/audit", strmCtrl.HandleAuditSync)
		mux.HandleFunc("/strm/status", strmCtrl.HandleSyncStatus)
	}

	// Stream proxy mode: /p/{resourceID}/stream (reverse proxy with zero-copy)
	mux.HandleFunc("/p/", proxyCtrl.HandleStreamProxy)

	// Subtitle sidecar proxy: {subtitlePublicPath}/{relPath}.{lang}.{ext}
	mux.HandleFunc(subtitlePublicPath+"/", proxyCtrl.HandleSubtitleProxy)
	if urlHashID != "" {
		mux.HandleFunc("/"+urlHashID+subtitlePublicPath+"/", proxyCtrl.HandleSubtitleProxy)
	}

	// Resource-based routing: /resource/{resourceID}/stream (302 redirect mode)
	// Also handles: /{hashID}/resource/{resourceID}/stream
	mux.HandleFunc("/resource/", proxyCtrl.HandleResourceProxy)
	if urlHashID != "" {
		mux.HandleFunc("/"+urlHashID+"/resource/", proxyCtrl.HandleResourceProxy)
	}

	// Catch-all: proxy everything else via 302 redirect (with group failover)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// Check if this is a hash-prefixed resource request not caught above
		if urlHashID != "" && strings.HasPrefix(r.URL.Path, "/"+urlHashID+"/") {
			proxyCtrl.HandleProxy(w, r)
			return
		}
		if r.URL.Path == "/" {
			w.WriteHeader(http.StatusBadRequest)
			err := json.NewEncoder(w).Encode(map[string]interface{}{
				"status": "PANT NOT FOUND",
			})
			if err != nil {
				return
			}
		}
		proxyCtrl.HandleProxy(w, r)
	})

	return mux
}
