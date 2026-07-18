package service

import (
	"fmt"
	"log"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"

	"EmbyOne/model"
	"EmbyOne/store"
	"EmbyOne/strm"

	"golang.org/x/time/rate"
)

// SubtitleService handles subtitle file serving and optional lazy downloading.
// In lazy mode, playback requests can preheat downloads asynchronously, while
// subtitle file requests synchronously ensure the target sidecar exists.
type SubtitleService struct {
	groupMgr    *model.ServerGroupManager
	embyService *EmbyService
	store       *store.Store
	outputDir   string
	rateLimiter *rate.Limiter

	// Track in-flight downloads to avoid duplicate work per resource.
	mu          sync.Mutex
	downloading map[string]*subtitleDownloadState
}

type subtitleDownloadState struct {
	done chan struct{}
	err  error
}

// NewSubtitleService creates a new SubtitleService.
func NewSubtitleService(groupMgr *model.ServerGroupManager, embyService *EmbyService, st *store.Store, outputDir string, rateLimiter *rate.Limiter) *SubtitleService {
	return &SubtitleService{
		groupMgr:    groupMgr,
		embyService: embyService,
		store:       st,
		outputDir:   outputDir,
		rateLimiter: rateLimiter,
		downloading: make(map[string]*subtitleDownloadState),
	}
}

// EnsureSubtitlesAsync triggers an asynchronous subtitle download for the given resource.
// This is called when a video stream is requested (playback trigger).
// It's safe to call multiple times - duplicate/concurrent calls are deduplicated.
func (s *SubtitleService) EnsureSubtitlesAsync(resourceID string) {
	go func() {
		if err := s.ensureAllSubtitles(resourceID); err != nil {
			log.Printf("[SubtitleService] Failed to download subtitles for resource %s: %v", resourceID, err)
		}
	}()
}

// ResolveSubtitleFile resolves a public subtitle request to a local subtitle file.
// If the file does not exist yet, it is downloaded synchronously before returning.
func (s *SubtitleService) ResolveSubtitleFile(publicRelPath string) (string, string, error) {
	cleanRelPath, err := cleanSubtitlePublicPath(publicRelPath)
	if err != nil {
		return "", "", err
	}

	resourceRelPath, langTag, ext, err := parseSubtitleSidecarPath(cleanRelPath)
	if err != nil {
		return "", "", err
	}

	localPath := filepath.Join(s.outputDir, filepath.FromSlash(cleanRelPath))
	localExists := fileExists(localPath)

	resource, err := s.store.GetMediaResourceByRelPath(filepath.FromSlash(resourceRelPath))
	if err != nil {
		return "", "", fmt.Errorf("failed to resolve media resource: %w", err)
	}
	if resource == nil {
		if localExists {
			return localPath, subtitleContentTypeByExt(ext), nil
		}
		return "", "", fmt.Errorf("resource not found for subtitle path %s", cleanRelPath)
	}

	targetSub, err := s.findSubtitleForPath(resource.ResourceID, langTag, ext)
	if err != nil {
		if localExists {
			return localPath, subtitleContentTypeByExt(ext), nil
		}
		return "", "", err
	}
	if localExists && targetSub.Downloaded {
		return localPath, subtitleContentType(targetSub.Codec), nil
	}

	if err := s.ensureSpecificSubtitle(resource.ResourceID, *targetSub, localPath); err != nil {
		return "", "", err
	}
	if !fileExists(localPath) {
		return "", "", fmt.Errorf("subtitle file was not created: %s", cleanRelPath)
	}

	return localPath, subtitleContentType(targetSub.Codec), nil
}

func (s *SubtitleService) ensureAllSubtitles(resourceID string) error {
	for {
		subs, err := s.store.GetUndownloadedSubtitles(resourceID)
		if err != nil {
			return fmt.Errorf("failed to get undownloaded subtitles: %w", err)
		}
		if len(subs) == 0 {
			return nil
		}

		state, owner := s.beginDownload(resourceID)
		if !owner {
			<-state.done
			if state.err != nil {
				return state.err
			}
			continue
		}

		err = s.downloadSubtitleRecords(resourceID, subs)
		s.finishDownload(resourceID, state, err)
		return err
	}
}

func (s *SubtitleService) ensureSpecificSubtitle(resourceID string, sub store.SubtitleRecord, outputPath string) error {
	for {
		if fileExists(outputPath) && sub.Downloaded {
			return nil
		}

		state, owner := s.beginDownload(resourceID)
		if !owner {
			<-state.done
			if fileExists(outputPath) {
				return nil
			}
			if state.err != nil {
				return state.err
			}
			continue
		}

		err := s.downloadSpecificSubtitle(resourceID, sub, outputPath)
		s.finishDownload(resourceID, state, err)
		if err != nil {
			return err
		}
		return nil
	}
}

func (s *SubtitleService) beginDownload(resourceID string) (*subtitleDownloadState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if state, ok := s.downloading[resourceID]; ok {
		return state, false
	}

	state := &subtitleDownloadState{done: make(chan struct{})}
	s.downloading[resourceID] = state
	return state, true
}

func (s *SubtitleService) finishDownload(resourceID string, state *subtitleDownloadState, err error) {
	s.mu.Lock()
	state.err = err
	close(state.done)
	delete(s.downloading, resourceID)
	s.mu.Unlock()
}

// downloadSubtitleRecords downloads the specified subtitles for a resource.
func (s *SubtitleService) downloadSubtitleRecords(resourceID string, subs []store.SubtitleRecord) error {
	if len(subs) == 0 {
		return nil
	}

	resource, sources, err := s.getDownloadContext(resourceID)
	if err != nil {
		return err
	}

	log.Printf("[SubtitleService] Downloading %d subtitles for %s (%s)", len(subs), resource.Name, resourceID)

	downloaded := 0
	for _, sub := range subs {
		if err := s.downloadSubtitleRecord(resource, sources, sub, ""); err == nil {
			downloaded++
		}
	}

	if downloaded > 0 {
		log.Printf("[SubtitleService] Completed: %d/%d subtitles for %s", downloaded, len(subs), resource.Name)
	}

	return nil
}

func (s *SubtitleService) getDownloadContext(resourceID string) (*store.MediaResourceRecord, []store.ResourceSourceRecord, error) {
	resource, err := s.store.GetMediaResourceByID(resourceID)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get media resource: %w", err)
	}
	if resource == nil {
		return nil, nil, fmt.Errorf("resource %s not found", resourceID)
	}

	sources, err := s.store.GetActiveResourceSources(resourceID)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get active resource sources: %w", err)
	}
	if len(sources) == 0 {
		return nil, nil, fmt.Errorf("no active sources for resource %s", resourceID)
	}

	return resource, sources, nil
}

func (s *SubtitleService) downloadSpecificSubtitle(resourceID string, sub store.SubtitleRecord, outputPath string) error {
	resource, sources, err := s.getDownloadContext(resourceID)
	if err != nil {
		return err
	}
	return s.downloadSubtitleRecord(resource, sources, sub, outputPath)
}

func (s *SubtitleService) downloadSubtitleRecord(resource *store.MediaResourceRecord, sources []store.ResourceSourceRecord, sub store.SubtitleRecord, outputPath string) error {
	subPath := outputPath
	if subPath == "" {
		subPath = s.subtitleOutputPath(resource.RelPath, sub)
	}

	var lastErr error
	for _, src := range sources {
		group := s.groupMgr.GetByName(src.ServerGroup)
		if group == nil {
			lastErr = fmt.Errorf("server group %s not found", src.ServerGroup)
			continue
		}

		_, token, err := s.embyService.GetTokenWithRetry(group)
		if err != nil {
			lastErr = err
			continue
		}

		provider := strm.NewEmbyProvider(group.ServerURL, token, s.rateLimiter)
		if err := provider.DownloadSubtitle(src.EmbyItemID, sub.MediaSourceID, sub.SubtitleIndex, sub.Codec, subPath); err == nil {
			if err := s.store.SetSubtitleDownloaded(resource.ResourceID, sub.SubtitleIndex, true); err != nil {
				log.Printf("[SubtitleService] Warning: failed to mark subtitle as downloaded: %v", err)
			}
			log.Printf("[SubtitleService] Downloaded: %s", subPath)
			return nil
		} else {
			lastErr = err
			log.Printf("[SubtitleService] Warning: failed to download subtitle %d from %s: %v", sub.SubtitleIndex, src.ServerGroup, err)
		}
	}

	if lastErr != nil {
		return fmt.Errorf("failed to download subtitle %d for %s: %w", sub.SubtitleIndex, resource.Name, lastErr)
	}
	return fmt.Errorf("failed to download subtitle %d for %s", sub.SubtitleIndex, resource.Name)
}

func (s *SubtitleService) findSubtitleForPath(resourceID, langTag, ext string) (*store.SubtitleRecord, error) {
	subs, err := s.store.GetSubtitles(resourceID)
	if err != nil {
		return nil, fmt.Errorf("failed to get subtitles: %w", err)
	}

	var matches []store.SubtitleRecord
	for _, sub := range subs {
		if strings.EqualFold(strm.SubtitleLanguageTag(sub.Language), langTag) &&
			strings.EqualFold(strm.SubtitleExtension(sub.Codec), ext) {
			matches = append(matches, sub)
		}
	}

	if len(matches) == 0 {
		return nil, fmt.Errorf("subtitle metadata not found for language=%s ext=%s", langTag, ext)
	}
	if len(matches) > 1 {
		log.Printf("[SubtitleService] Warning: multiple subtitle matches for resource %s language=%s ext=%s, using subtitle index %d", resourceID, langTag, ext, matches[0].SubtitleIndex)
	}
	return &matches[0], nil
}

func (s *SubtitleService) subtitleOutputPath(relPath string, sub store.SubtitleRecord) string {
	langTag := strm.SubtitleLanguageTag(sub.Language)
	ext := strm.SubtitleExtension(sub.Codec)
	return filepath.Join(s.outputDir, fmt.Sprintf("%s.%s.%s", relPath, langTag, ext))
}

func cleanSubtitlePublicPath(publicRelPath string) (string, error) {
	raw := strings.TrimSpace(publicRelPath)
	if raw == "" {
		return "", fmt.Errorf("subtitle path is empty")
	}
	if strings.Contains(raw, "\\") {
		return "", fmt.Errorf("subtitle path must use '/' separators")
	}

	for _, segment := range strings.Split(raw, "/") {
		if segment == ".." {
			return "", fmt.Errorf("subtitle path must not contain '..'")
		}
	}

	cleaned := strings.TrimPrefix(path.Clean("/"+raw), "/")
	if cleaned == "" || cleaned == "." {
		return "", fmt.Errorf("subtitle path is invalid")
	}
	return cleaned, nil
}

func parseSubtitleSidecarPath(publicRelPath string) (string, string, string, error) {
	ext := strings.TrimPrefix(filepath.Ext(publicRelPath), ".")
	if ext == "" {
		return "", "", "", fmt.Errorf("subtitle path must include an extension")
	}

	base := strings.TrimSuffix(publicRelPath, "."+ext)
	lastDot := strings.LastIndex(base, ".")
	if lastDot <= 0 || lastDot == len(base)-1 {
		return "", "", "", fmt.Errorf("subtitle path must end with .{language}.%s", ext)
	}

	resourceRelPath := base[:lastDot]
	langTag := strings.ToLower(base[lastDot+1:])
	if resourceRelPath == "" || langTag == "" {
		return "", "", "", fmt.Errorf("subtitle path is missing resource path or language tag")
	}

	return resourceRelPath, langTag, strings.ToLower(ext), nil
}

func fileExists(value string) bool {
	info, err := os.Stat(value)
	return err == nil && !info.IsDir()
}

func subtitleContentTypeByExt(ext string) string {
	switch strings.ToLower(ext) {
	case "srt":
		return "application/x-subrip; charset=utf-8"
	case "ass", "ssa":
		return "text/x-ssa; charset=utf-8"
	case "vtt":
		return "text/vtt; charset=utf-8"
	default:
		return "text/plain; charset=utf-8"
	}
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
