package service

import (
	"fmt"
	"log"
	"path/filepath"
	"strings"
	"sync"

	"EmbyOne/model"
	"EmbyOne/store"
	"EmbyOne/strm"

	"golang.org/x/time/rate"
)

// SubtitleService handles on-demand (lazy) subtitle downloading.
// When a video is played through the proxy, this service is triggered
// to download any pending subtitles for that resource to disk.
type SubtitleService struct {
	groupMgr    *model.ServerGroupManager
	embyService *EmbyService
	store       *store.Store
	outputDir   string
	rateLimiter *rate.Limiter

	// Track in-flight downloads to avoid duplicate work
	mu          sync.Mutex
	downloading map[string]bool // resourceID -> true if currently downloading
}

// NewSubtitleService creates a new SubtitleService.
func NewSubtitleService(groupMgr *model.ServerGroupManager, embyService *EmbyService, st *store.Store, outputDir string, rateLimiter *rate.Limiter) *SubtitleService {
	return &SubtitleService{
		groupMgr:    groupMgr,
		embyService: embyService,
		store:       st,
		outputDir:   outputDir,
		rateLimiter: rateLimiter,
		downloading: make(map[string]bool),
	}
}

// EnsureSubtitlesAsync triggers an asynchronous subtitle download for the given resource.
// This is called when a video stream is requested (playback trigger).
// It's safe to call multiple times - duplicate/concurrent calls are deduplicated.
func (s *SubtitleService) EnsureSubtitlesAsync(resourceID string) {
	s.mu.Lock()
	if s.downloading[resourceID] {
		s.mu.Unlock()
		return // already downloading
	}
	s.downloading[resourceID] = true
	s.mu.Unlock()

	go func() {
		defer func() {
			s.mu.Lock()
			delete(s.downloading, resourceID)
			s.mu.Unlock()
		}()

		if err := s.downloadSubtitles(resourceID); err != nil {
			log.Printf("[SubtitleService] Failed to download subtitles for resource %s: %v", resourceID, err)
		}
	}()
}

// downloadSubtitles downloads all pending (undownloaded) subtitles for a resource.
func (s *SubtitleService) downloadSubtitles(resourceID string) error {
	// Get undownloaded subtitles from DB
	subs, err := s.store.GetUndownloadedSubtitles(resourceID)
	if err != nil {
		return fmt.Errorf("failed to get undownloaded subtitles: %w", err)
	}
	if len(subs) == 0 {
		return nil // nothing to download
	}

	// Get the resource info for file path
	resource, err := s.store.GetMediaResourceByID(resourceID)
	if err != nil || resource == nil {
		return fmt.Errorf("resource %s not found", resourceID)
	}

	// Get sources for this resource (to know which Emby server + item ID to use)
	sources, err := s.store.GetActiveResourceSources(resourceID)
	if err != nil || len(sources) == 0 {
		return fmt.Errorf("no active sources for resource %s", resourceID)
	}

	log.Printf("[SubtitleService] Downloading %d subtitles for %s (%s)", len(subs), resource.Name, resourceID)

	downloaded := 0
	for _, sub := range subs {
		langTag := strm.SubtitleLanguageTag(sub.Language)
		ext := strm.SubtitleExtension(sub.Codec)
		subPath := filepath.Join(s.outputDir, fmt.Sprintf("%s.%s.%s", resource.RelPath, langTag, ext))

		// Try each source until one succeeds
		success := false
		for _, src := range sources {
			group := s.groupMgr.GetByName(src.ServerGroup)
			if group == nil {
				continue
			}
			_, token, err := s.embyService.GetTokenWithRetry(group)
			if err != nil {
				continue
			}
			provider := strm.NewEmbyProvider(group.ServerURL, token, s.rateLimiter)
			if err := provider.DownloadSubtitle(src.EmbyItemID, sub.MediaSourceID, sub.SubtitleIndex, sub.Codec, subPath); err == nil {
				success = true
				break
			} else {
				log.Printf("[SubtitleService] Warning: failed to download subtitle %d from %s: %v", sub.SubtitleIndex, src.ServerGroup, err)
			}
		}

		if success {
			if err := s.store.SetSubtitleDownloaded(resourceID, sub.SubtitleIndex, true); err != nil {
				log.Printf("[SubtitleService] Warning: failed to mark subtitle as downloaded: %v", err)
			}
			downloaded++
			log.Printf("[SubtitleService] Downloaded: %s", subPath)
		}
	}

	if downloaded > 0 {
		log.Printf("[SubtitleService] Completed: %d/%d subtitles for %s", downloaded, len(subs), resource.Name)
	}

	return nil
}

// HandleSubtitleProxy serves a subtitle on-demand by proxying from the source Emby server.
// This is used for direct subtitle URL access (e.g., for players that support URL-based subtitles).
// Returns the subtitle content bytes and the appropriate Content-Type, or an error.
func (s *SubtitleService) HandleSubtitleProxy(resourceID string, subtitleIndex int) ([]byte, string, error) {
	// Get subtitle metadata
	subs, err := s.store.GetSubtitles(resourceID)
	if err != nil {
		return nil, "", fmt.Errorf("failed to get subtitles: %w", err)
	}

	var targetSub *store.SubtitleRecord
	for _, sub := range subs {
		if sub.SubtitleIndex == subtitleIndex {
			targetSub = &sub
			break
		}
	}
	if targetSub == nil {
		return nil, "", fmt.Errorf("subtitle index %d not found for resource %s", subtitleIndex, resourceID)
	}

	// Get sources
	sources, err := s.store.GetActiveResourceSources(resourceID)
	if err != nil || len(sources) == 0 {
		return nil, "", fmt.Errorf("no active sources for resource %s", resourceID)
	}

	// Determine content type based on codec
	contentType := subtitleContentType(targetSub.Codec)

	// Try each source
	for _, src := range sources {
		group := s.groupMgr.GetByName(src.ServerGroup)
		if group == nil {
			continue
		}
		_, token, err := s.embyService.GetTokenWithRetry(group)
		if err != nil {
			continue
		}

		ext := strm.SubtitleExtension(targetSub.Codec)
		url := fmt.Sprintf("%s/emby/Videos/%s/%s/Subtitles/%d/Stream.%s?api_key=%s",
			strings.TrimRight(group.ServerURL, "/"), src.EmbyItemID, targetSub.MediaSourceID, subtitleIndex, ext, token)

		provider := strm.NewEmbyProvider(group.ServerURL, token, s.rateLimiter)
		data, err := provider.FetchURL(url)
		if err == nil {
			return data, contentType, nil
		}
		log.Printf("[SubtitleService] Warning: failed to proxy subtitle from %s: %v", src.ServerGroup, err)
	}

	return nil, "", fmt.Errorf("failed to fetch subtitle from any source")
}

// subtitleContentType returns the MIME type for a subtitle codec.
func subtitleContentType(codec string) string {
	switch strings.ToLower(codec) {
	case "srt", "subrip":
		return "application/x-subrip; charset=utf-8"
	case "ass", "ssa":
		return "text/x-ssa; charset=utf-8"
	case "vtt", "webvtt":
		return "text/vtt; charset=utf-8"
	default:
		return "text/plain; charset=utf-8"
	}
}
