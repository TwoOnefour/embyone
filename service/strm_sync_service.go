package service

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"EmbyOne/model"
	"EmbyOne/store"
	"EmbyOne/strm"

	"golang.org/x/time/rate"
)

// SyncResult holds the result of a sync operation.
type SyncResult struct {
	Added           int    `json:"added"`
	Removed         int    `json:"removed,omitempty"`
	Total           int    `json:"total,omitempty"`
	Sources         int    `json:"sources,omitempty"`
	NFOSynced       int    `json:"nfo_synced,omitempty"`
	SubsSynced      int    `json:"subs_synced,omitempty"`
	ImgSynced       int    `json:"img_synced,omitempty"`
	DeletionSkipped bool   `json:"deletion_skipped,omitempty"`
	Error           string `json:"error,omitempty"`
}

// AuditResult reports differences between local STRM files and tracked DB resources.
type AuditResult struct {
	OutputDir       string   `json:"output_dir"`
	LocalSTRMCount  int      `json:"local_strm_count"`
	DBResourceCount int      `json:"db_resource_count"`
	LocalOnly       []string `json:"local_only,omitempty"`
	DBOnly          []string `json:"db_only,omitempty"`
}

// SyncStatus holds the overall sync status.
type SyncStatus struct {
	LastFullSync          *time.Time  `json:"last_full_sync,omitempty"`
	LastFullSyncResult    *SyncResult `json:"last_full_sync_result,omitempty"`
	LastIncrementalSync   *time.Time  `json:"last_incremental_sync,omitempty"`
	LastIncrementalResult *SyncResult `json:"last_incremental_result,omitempty"`
	IsSyncing             bool        `json:"is_syncing"`
	SyncType              string      `json:"sync_type,omitempty"`
	// FullSyncStartedAt is set when a full sync begins and cleared when it completes.
	// If non-nil, it indicates a previous full sync was interrupted.
	FullSyncStartedAt *time.Time `json:"full_sync_started_at,omitempty"`
}

// SyncOptions controls what gets synced alongside strm files.
type SyncOptions struct {
	SyncNFO          bool
	SyncImages       bool
	SyncSubtitles    bool
	SubtitleLazyLoad bool // When true, subtitles are only downloaded on-demand during playback
}

// STRMSyncService manages STRM file synchronization with Emby servers.
type STRMSyncService struct {
	groupMgr    *model.ServerGroupManager
	embyService *EmbyService
	outputDir   string
	proxyURL    string
	urlHashID   string
	mode        string // "302" or "proxy"
	options     SyncOptions
	store       *store.Store
	rateLimiter *rate.Limiter

	mu     sync.Mutex
	status SyncStatus
}

func NewSTRMSyncService(groupMgr *model.ServerGroupManager, embyService *EmbyService, outputDir, proxyURL, urlHashID, mode string, options SyncOptions, st *store.Store, rateLimit int) *STRMSyncService {
	var limiter *rate.Limiter
	if rateLimit > 0 {
		limiter = rate.NewLimiter(rate.Limit(rateLimit), rateLimit)
		log.Printf("[STRMSync] Rate limiter enabled: %d requests/second", rateLimit)
	}

	svc := &STRMSyncService{
		groupMgr:    groupMgr,
		embyService: embyService,
		outputDir:   outputDir,
		proxyURL:    proxyURL,
		urlHashID:   urlHashID,
		mode:        mode,
		options:     options,
		store:       st,
		rateLimiter: limiter,
	}
	svc.restoreStatus()
	return svc
}

func (s *STRMSyncService) restoreStatus() {
	fullRec, err := s.store.GetSyncStatus("full")
	if err != nil {
		log.Printf("[STRMSync] Warning: failed to restore full sync status: %v", err)
	} else if fullRec != nil {
		t := fullRec.SyncTime
		s.status.LastFullSync = &t
		var result SyncResult
		if err := store.UnmarshalResult(fullRec.Result, &result); err == nil {
			s.status.LastFullSyncResult = &result
		}
		log.Printf("[STRMSync] Restored last full sync time: %s", t.Format(time.RFC3339))
	}

	incRec, err := s.store.GetSyncStatus("incremental")
	if err != nil {
		log.Printf("[STRMSync] Warning: failed to restore incremental sync status: %v", err)
	} else if incRec != nil {
		t := incRec.SyncTime
		s.status.LastIncrementalSync = &t
		var result SyncResult
		if err := store.UnmarshalResult(incRec.Result, &result); err == nil {
			s.status.LastIncrementalResult = &result
		}
		log.Printf("[STRMSync] Restored last incremental sync time: %s", t.Format(time.RFC3339))
	}

	// Restore interrupted full sync start time
	startRec, err := s.store.GetSyncStatus("full_sync_start")
	if err != nil {
		log.Printf("[STRMSync] Warning: failed to restore full_sync_start status: %v", err)
	} else if startRec != nil {
		t := startRec.SyncTime
		s.status.FullSyncStartedAt = &t
		log.Printf("[STRMSync] ⚠ Detected interrupted full sync (started at %s). You can run incremental sync to catch up, or re-run full sync.", t.Format(time.RFC3339))
	}
}

func (s *STRMSyncService) getLastIncrementalTime() time.Time {
	var latest time.Time
	if s.status.LastFullSync != nil && s.status.LastFullSync.After(latest) {
		latest = *s.status.LastFullSync
	}
	if s.status.LastIncrementalSync != nil && s.status.LastIncrementalSync.After(latest) {
		latest = *s.status.LastIncrementalSync
	}
	// Fallback: if no completed sync exists but a full sync was started (and interrupted),
	// use the start time so incremental sync can catch items added since then.
	if latest.IsZero() && s.status.FullSyncStartedAt != nil {
		latest = *s.status.FullSyncStartedAt
		log.Printf("[STRMSync] Using interrupted full sync start time (%s) as incremental baseline", latest.Format(time.RFC3339))
	}
	return latest
}

func (s *STRMSyncService) GetStatus() SyncStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

// FullSync performs a full synchronization across all server groups.
func (s *STRMSyncService) FullSync() (*SyncResult, error) {
	s.mu.Lock()
	if s.status.IsSyncing {
		s.mu.Unlock()
		return nil, fmt.Errorf("sync already in progress (%s)", s.status.SyncType)
	}
	s.status.IsSyncing = true
	s.status.SyncType = "full"
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		s.status.IsSyncing = false
		s.status.SyncType = ""
		s.mu.Unlock()
	}()

	// Record sync start time so that if interrupted, incremental sync can use it as baseline.
	syncStartTime := time.Now()
	s.mu.Lock()
	s.status.FullSyncStartedAt = &syncStartTime
	s.mu.Unlock()
	if err := s.store.SaveSyncStatus("full_sync_start", syncStartTime, "{}"); err != nil {
		log.Printf("[STRMSync] Warning: failed to persist full_sync_start: %v", err)
	}

	log.Printf("[STRMSync] Starting full sync across %d server groups...", len(s.groupMgr.All()))

	// Phase 1: Collect items from all server groups
	type groupItemsEntry struct {
		group *model.ServerGroup
		items []strm.MediaItem
	}
	var allGroupItems []groupItemsEntry
	inventoryComplete := true

	for _, group := range s.groupMgr.All() {
		provider, err := s.getProviderForGroup(group)
		if err != nil {
			log.Printf("[STRMSync] Warning: group %s unavailable: %v", group.Name, err)
			inventoryComplete = false
			continue
		}

		libraries, err := provider.ListLibraries()
		if err != nil {
			log.Printf("[STRMSync] Warning: failed to list libraries for group %s: %v", group.Name, err)
			inventoryComplete = false
			continue
		}

		var items []strm.MediaItem
		for _, lib := range libraries {
			libItems, err := provider.ListItems(lib.ID)
			if err != nil {
				log.Printf("[STRMSync] Warning: failed to list items for %s/%s: %v", group.Name, lib.Name, err)
				inventoryComplete = false
				continue
			}
			log.Printf("[STRMSync] Group %s / Library %s: %d items", group.Name, lib.Name, len(libItems))
			items = append(items, libItems...)
		}

		allGroupItems = append(allGroupItems, groupItemsEntry{group: group, items: items})
	}

	// Phase 2: Deduplicate across groups using MatchKey
	resourceMap := make(map[string]strm.MediaItem) // matchKey -> representative item
	sourceMap := make(map[string][]sourceInfo)     // matchKey -> sources

	for _, gi := range allGroupItems {
		for _, item := range gi.items {
			mk := item.MatchKey()
			if _, exists := resourceMap[mk]; !exists {
				resourceMap[mk] = item // first occurrence becomes representative
			}
			sourceMap[mk] = append(sourceMap[mk], sourceInfo{groupName: gi.group.Name, item: item})
		}
	}

	// Phase 3: Get existing resources from SQLite
	existingResources, err := s.store.GetAllResourceMatchKeys()
	if err != nil {
		log.Printf("[STRMSync] Warning: failed to get existing resources: %v", err)
		existingResources = make(map[string]store.MediaResourceRecord)
	}

	// Phase 4: Determine new and removed resources
	currentMatchKeys := make(map[string]bool)
	for mk := range resourceMap {
		currentMatchKeys[mk] = true
	}

	// Remove resources that no longer exist on any server
	removed := 0
	if inventoryComplete {
		for mk, rec := range existingResources {
			if !currentMatchKeys[mk] {
				if err := strm.RemoveSTRMFile(s.outputDir, rec.RelPath); err != nil {
					if !os.IsNotExist(err) {
						log.Printf("[STRMSync] Warning: failed to remove %s.strm: %v", rec.RelPath, err)
						continue
					}
					log.Printf("[STRMSync] STRM file already absent during removal: %s.strm", rec.RelPath)
				} else {
					log.Printf("[STRMSync] Removed: %s.strm", rec.RelPath)
				}
				if err := s.store.DeleteMediaResource(rec.ResourceID); err != nil {
					log.Printf("[STRMSync] Warning: failed to delete resource from store: %v", err)
					continue
				}
				removed++
			}
		}
	} else {
		log.Printf("[STRMSync] Warning: skipping delete phase because full sync inventory is incomplete")
	}

	// Phase 5: Generate STRM files for new resources + update sources for all
	added := 0
	sourcesCount := 0
	var newItems []strm.MediaItem

	for mk, item := range resourceMap {
		resourceID := item.ResourceID()
		relPath := strm.BuildRelativePath(item)

		// Check if this is a new resource
		if _, exists := existingResources[mk]; !exists {
			newItems = append(newItems, item)
			added++

			// Persist the resource
			if err := s.store.UpsertMediaResource(resourceID, relPath, item.Name, item.Type, mk); err != nil {
				log.Printf("[STRMSync] Warning: failed to persist resource: %v", err)
			}
		}

		// Upsert all sources for this resource
		for _, src := range sourceMap[mk] {
			if err := s.store.UpsertResourceSource(resourceID, src.groupName, src.item.ID, src.item.MediaURL); err != nil {
				log.Printf("[STRMSync] Warning: failed to persist source: %v", err)
			}
			sourcesCount++
		}
	}

	// Generate STRM files for new items only
	if len(newItems) > 0 {
		// We use any available provider to generate (since STRM files use resource_id URLs)
		provider, err := s.getAnyProvider()
		if err != nil {
			result := &SyncResult{Error: err.Error(), Added: added, Removed: removed}
			s.setFullSyncResult(result)
			return result, err
		}

		if err := provider.GenerateSTRM(newItems, s.proxyURL, s.outputDir, s.urlHashID, s.mode); err != nil {
			result := &SyncResult{Error: err.Error(), Added: added, Removed: removed}
			s.setFullSyncResult(result)
			return result, fmt.Errorf("failed to generate strm files: %w", err)
		}
	}

	// Phase 6: Sync metadata for items that need it (new items + previously failed/unsynced items)
	nfoSynced, imgSynced, subsSynced := 0, 0, 0
	if s.needsMetadataSync() {
		// Query DB for all resources that haven't had metadata synced yet
		// This includes newly added items (metadata_synced defaults to 0) and
		// existing items whose metadata sync was previously skipped or failed.
		unsyncedResources, err := s.store.GetResourcesNeedingMetadataSync()
		if err != nil {
			log.Printf("[STRMSync] Warning: failed to get unsynced resources: %v", err)
		}

		if len(unsyncedResources) > 0 {
			// Build lookup of unsynced match keys
			unsyncedMatchKeys := make(map[string]bool, len(unsyncedResources))
			for _, rec := range unsyncedResources {
				unsyncedMatchKeys[rec.MatchKey] = true
			}

			// Collect items from resourceMap that need metadata sync
			var itemsNeedingMetadata []strm.MediaItem
			for mk, item := range resourceMap {
				if unsyncedMatchKeys[mk] {
					itemsNeedingMetadata = append(itemsNeedingMetadata, item)
				}
			}

			backfillCount := len(itemsNeedingMetadata) - len(newItems)
			if backfillCount < 0 {
				backfillCount = 0
			}
			log.Printf("[STRMSync] Metadata sync: %d items (%d new, %d backfill)",
				len(itemsNeedingMetadata), len(newItems), backfillCount)

			if len(itemsNeedingMetadata) > 0 {
				nfoSynced, imgSynced, subsSynced = s.syncMetadataForItems(itemsNeedingMetadata, sourceMap)
			}
		}
	}

	result := &SyncResult{
		Added:           added,
		Removed:         removed,
		Total:           len(resourceMap),
		Sources:         sourcesCount,
		NFOSynced:       nfoSynced,
		ImgSynced:       imgSynced,
		SubsSynced:      subsSynced,
		DeletionSkipped: !inventoryComplete,
	}

	s.mu.Lock()
	now := time.Now()
	s.status.LastFullSync = &now
	s.status.LastFullSyncResult = result
	s.status.FullSyncStartedAt = nil // Clear: full sync completed successfully
	s.mu.Unlock()

	if err := s.store.SaveSyncStatus("full", now, store.MarshalResult(result)); err != nil {
		log.Printf("[STRMSync] Warning: failed to persist full sync status: %v", err)
	}
	// Clear the start marker since full sync completed successfully
	if err := s.store.DeleteSyncStatus("full_sync_start"); err != nil {
		log.Printf("[STRMSync] Warning: failed to clear full_sync_start: %v", err)
	}

	log.Printf("[STRMSync] Full sync completed: added=%d, removed=%d, total=%d, sources=%d, nfo=%d, img=%d, subs=%d",
		added, removed, len(resourceMap), sourcesCount, nfoSynced, imgSynced, subsSynced)
	return result, nil
}

// IncrementalSync performs an incremental synchronization.
func (s *STRMSyncService) IncrementalSync() (*SyncResult, error) {
	s.mu.Lock()
	if s.status.IsSyncing {
		s.mu.Unlock()
		return nil, fmt.Errorf("sync already in progress (%s)", s.status.SyncType)
	}
	s.status.IsSyncing = true
	s.status.SyncType = "incremental"
	since := s.getLastIncrementalTime()
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		s.status.IsSyncing = false
		s.status.SyncType = ""
		s.mu.Unlock()
	}()

	if since.IsZero() {
		return nil, fmt.Errorf("no previous sync found, please run a full sync first")
	}

	log.Printf("[STRMSync] Starting incremental sync (since %s)...", since.Format(time.RFC3339))

	resourceMap := make(map[string]strm.MediaItem)
	sourceMap := make(map[string][]sourceInfo)

	for _, group := range s.groupMgr.All() {
		provider, err := s.getProviderForGroup(group)
		if err != nil {
			log.Printf("[STRMSync] Warning: group %s unavailable: %v", group.Name, err)
			continue
		}

		libraries, err := provider.ListLibraries()
		if err != nil {
			log.Printf("[STRMSync] Warning: failed to list libraries for group %s: %v", group.Name, err)
			continue
		}

		for _, lib := range libraries {
			items, err := provider.ListItemsSince(lib.ID, since)
			if err != nil {
				log.Printf("[STRMSync] Warning: failed to list items for %s/%s: %v", group.Name, lib.Name, err)
				continue
			}
			if len(items) > 0 {
				log.Printf("[STRMSync] Group %s / Library %s: %d new items", group.Name, lib.Name, len(items))
				for _, item := range items {
					mk := item.MatchKey()
					if _, exists := resourceMap[mk]; !exists {
						resourceMap[mk] = item
					}
					sourceMap[mk] = append(sourceMap[mk], sourceInfo{groupName: group.Name, item: item})
				}
			}
		}
	}

	// Get existing resources to check which are truly new
	existingResources, err := s.store.GetAllResourceMatchKeys()
	if err != nil {
		log.Printf("[STRMSync] Warning: failed to get existing resources: %v", err)
		existingResources = make(map[string]store.MediaResourceRecord)
	}

	added := 0
	sourcesCount := 0
	var newItems []strm.MediaItem

	for mk, item := range resourceMap {
		resourceID := item.ResourceID()
		relPath := strm.BuildRelativePath(item)

		if _, exists := existingResources[mk]; !exists {
			newItems = append(newItems, item)
			added++
			if err := s.store.UpsertMediaResource(resourceID, relPath, item.Name, item.Type, mk); err != nil {
				log.Printf("[STRMSync] Warning: failed to persist resource: %v", err)
			}
		}

		for _, src := range sourceMap[mk] {
			if err := s.store.UpsertResourceSource(resourceID, src.groupName, src.item.ID, src.item.MediaURL); err != nil {
				log.Printf("[STRMSync] Warning: failed to persist source: %v", err)
			}
			sourcesCount++
		}
	}

	if len(newItems) > 0 {
		provider, err := s.getAnyProvider()
		if err != nil {
			result := &SyncResult{Error: err.Error()}
			s.setIncrementalSyncResult(result)
			return result, err
		}
		if err := provider.GenerateSTRM(newItems, s.proxyURL, s.outputDir, s.urlHashID, s.mode); err != nil {
			result := &SyncResult{Error: err.Error()}
			s.setIncrementalSyncResult(result)
			return result, fmt.Errorf("failed to generate strm files: %w", err)
		}
	}

	// Sync metadata for new items and any previously unsynced items found in this batch
	nfoSynced, imgSynced, subsSynced := 0, 0, 0
	if s.needsMetadataSync() {
		// Collect all items from this batch that need metadata sync
		var itemsNeedingMetadata []strm.MediaItem

		// New items always need metadata
		itemsNeedingMetadata = append(itemsNeedingMetadata, newItems...)

		// Also check existing items in this batch that haven't had metadata synced
		unsyncedResources, err := s.store.GetResourcesNeedingMetadataSync()
		if err == nil && len(unsyncedResources) > 0 {
			unsyncedMatchKeys := make(map[string]bool, len(unsyncedResources))
			for _, rec := range unsyncedResources {
				unsyncedMatchKeys[rec.MatchKey] = true
			}
			// Add existing items from this batch that still need metadata
			for mk, item := range resourceMap {
				if unsyncedMatchKeys[mk] {
					// Check not already in newItems
					isNew := false
					for _, ni := range newItems {
						if ni.MatchKey() == mk {
							isNew = true
							break
						}
					}
					if !isNew {
						itemsNeedingMetadata = append(itemsNeedingMetadata, item)
					}
				}
			}
		}

		if len(itemsNeedingMetadata) > 0 {
			nfoSynced, imgSynced, subsSynced = s.syncMetadataForItems(itemsNeedingMetadata, sourceMap)
		}
	}

	result := &SyncResult{
		Added:      added,
		Sources:    sourcesCount,
		NFOSynced:  nfoSynced,
		ImgSynced:  imgSynced,
		SubsSynced: subsSynced,
	}

	s.mu.Lock()
	now := time.Now()
	s.status.LastIncrementalSync = &now
	s.status.LastIncrementalResult = result
	s.mu.Unlock()

	if err := s.store.SaveSyncStatus("incremental", now, store.MarshalResult(result)); err != nil {
		log.Printf("[STRMSync] Warning: failed to persist incremental sync status: %v", err)
	}

	log.Printf("[STRMSync] Incremental sync completed: added=%d, sources=%d, nfo=%d, img=%d, subs=%d",
		added, sourcesCount, nfoSynced, imgSynced, subsSynced)
	return result, nil
}

// AuditSTRMInventory compares local STRM files with tracked DB resources without querying upstream.
func (s *STRMSyncService) AuditSTRMInventory() (*AuditResult, error) {
	localPaths, err := strm.ExistingSTRMFiles(s.outputDir)
	if err != nil {
		return nil, fmt.Errorf("failed to scan local strm files: %w", err)
	}

	dbPaths, err := s.store.GetAllResourceRelPaths()
	if err != nil {
		return nil, fmt.Errorf("failed to load tracked resource paths: %w", err)
	}

	localOnly := make([]string, 0)
	for relPath := range localPaths {
		if !dbPaths[relPath] {
			localOnly = append(localOnly, relPath)
		}
	}

	dbOnly := make([]string, 0)
	for relPath := range dbPaths {
		if !localPaths[relPath] {
			dbOnly = append(dbOnly, relPath)
		}
	}

	sort.Strings(localOnly)
	sort.Strings(dbOnly)

	return &AuditResult{
		OutputDir:       s.outputDir,
		LocalSTRMCount:  len(localPaths),
		DBResourceCount: len(dbPaths),
		LocalOnly:       localOnly,
		DBOnly:          dbOnly,
	}, nil
}

type sourceInfo struct {
	groupName string
	item      strm.MediaItem
}

// syncMetadataForItems fetches details and syncs NFO, images, subtitles.
func (s *STRMSyncService) syncMetadataForItems(items []strm.MediaItem, sourceMap map[string][]sourceInfo) (int, int, int) {
	nfoCount, imgCount, subCount := 0, 0, 0

	for _, item := range items {
		mk := item.MatchKey()
		sources := sourceMap[mk]
		if len(sources) == 0 {
			continue
		}

		// Use the first available source's provider
		var detail *strm.MediaItem
		for _, src := range sources {
			group := s.groupMgr.GetByName(src.groupName)
			if group == nil {
				continue
			}
			provider, err := s.getProviderForGroup(group)
			if err != nil {
				continue
			}
			detail, err = provider.GetItemDetails(src.item.ID)
			if err != nil {
				log.Printf("[STRMSync] Warning: failed to get details for %s from %s: %v", item.Name, src.groupName, err)
				continue
			}
			break // got details from one source
		}

		if detail == nil {
			log.Printf("[STRMSync] Warning: could not get details for %s from any source", item.Name)
			continue
		}

		relPath := strm.BuildRelativePath(item)

		if s.options.SyncNFO && detail.Metadata != nil {
			if err := strm.GenerateNFO(detail, s.outputDir); err != nil {
				log.Printf("[STRMSync] Warning: failed to generate NFO for %s: %v", item.Name, err)
			} else {
				nfoCount++
			}
		}

		if s.options.SyncImages {
			relDir := filepath.Dir(filepath.Join(s.outputDir, relPath))
			if detail.PosterURL != "" {
				// Need a provider that has this item to download the image
				for _, src := range sources {
					group := s.groupMgr.GetByName(src.groupName)
					if group == nil {
						continue
					}
					provider, err := s.getProviderForGroup(group)
					if err != nil {
						continue
					}
					var posterPath string
					if item.Type == "Movie" {
						posterPath = filepath.Join(relDir, "poster.jpg")
					} else {
						posterPath = filepath.Join(s.outputDir, relPath+"-poster.jpg")
					}
					if err := provider.DownloadImage(detail.PosterURL, posterPath); err == nil {
						imgCount++
						break
					}
				}
			}
			if detail.FanartURL != "" {
				for _, src := range sources {
					group := s.groupMgr.GetByName(src.groupName)
					if group == nil {
						continue
					}
					provider, err := s.getProviderForGroup(group)
					if err != nil {
						continue
					}
					var fanartPath string
					if item.Type == "Movie" {
						fanartPath = filepath.Join(relDir, "fanart.jpg")
					} else {
						fanartPath = filepath.Join(s.outputDir, relPath+"-fanart.jpg")
					}
					if err := provider.DownloadImage(detail.FanartURL, fanartPath); err == nil {
						imgCount++
						break
					}
				}
			}
		}

		if s.options.SyncSubtitles && len(detail.Subtitles) > 0 {
			resourceID := item.ResourceID()
			if s.options.SubtitleLazyLoad {
				// Lazy load mode: store subtitle metadata and create sidecar placeholders.
				for _, sub := range detail.Subtitles {
					if err := s.store.UpsertSubtitle(resourceID, sub.Index, sub.Language, sub.Codec, sub.DisplayTitle, sub.MediaSourceID); err != nil {
						log.Printf("[STRMSync] Warning: failed to store subtitle metadata for %s: %v", item.Name, err)
					} else {
						if err := ensureSubtitlePlaceholder(s.outputDir, relPath, sub.Language, sub.Codec); err != nil {
							log.Printf("[STRMSync] Warning: failed to create subtitle placeholder for %s: %v", item.Name, err)
						}
						subCount++
					}
				}
				log.Printf("[STRMSync] Stored %d subtitle metadata entries and placeholders for %s (lazy load)", len(detail.Subtitles), item.Name)
			} else {
				// Immediate mode: download subtitle files now
				for _, sub := range detail.Subtitles {
					langTag := strm.SubtitleLanguageTag(sub.Language)
					ext := strm.SubtitleExtension(sub.Codec)
					subPath := filepath.Join(s.outputDir, fmt.Sprintf("%s.%s.%s", relPath, langTag, ext))
					for _, src := range sources {
						group := s.groupMgr.GetByName(src.groupName)
						if group == nil {
							continue
						}
						provider, err := s.getProviderForGroup(group)
						if err != nil {
							continue
						}
						if err := provider.DownloadSubtitle(src.item.ID, sub.MediaSourceID, sub.Index, sub.Codec, subPath); err == nil {
							// Also store metadata in DB for consistency
							s.store.UpsertSubtitle(resourceID, sub.Index, sub.Language, sub.Codec, sub.DisplayTitle, sub.MediaSourceID)
							s.store.SetSubtitleDownloaded(resourceID, sub.Index, true)
							subCount++
							break
						}
					}
				}
			}
		}

		// Mark metadata as synced (we successfully fetched details and processed what was available)
		if err := s.store.SetMetadataSynced(item.ResourceID(), true); err != nil {
			log.Printf("[STRMSync] Warning: failed to mark metadata synced for %s: %v", item.Name, err)
		}
	}

	return nfoCount, imgCount, subCount
}

func (s *STRMSyncService) needsMetadataSync() bool {
	return s.options.SyncNFO || s.options.SyncImages || s.options.SyncSubtitles
}

func (s *STRMSyncService) setFullSyncResult(result *SyncResult) {
	s.mu.Lock()
	now := time.Now()
	s.status.LastFullSync = &now
	s.status.LastFullSyncResult = result
	s.status.FullSyncStartedAt = nil
	s.mu.Unlock()
	if err := s.store.SaveSyncStatus("full", now, store.MarshalResult(result)); err != nil {
		log.Printf("[STRMSync] Warning: failed to persist full sync status: %v", err)
	}
	if err := s.store.DeleteSyncStatus("full_sync_start"); err != nil {
		log.Printf("[STRMSync] Warning: failed to clear full_sync_start: %v", err)
	}
}

func (s *STRMSyncService) setIncrementalSyncResult(result *SyncResult) {
	s.mu.Lock()
	now := time.Now()
	s.status.LastIncrementalSync = &now
	s.status.LastIncrementalResult = result
	s.mu.Unlock()
	if err := s.store.SaveSyncStatus("incremental", now, store.MarshalResult(result)); err != nil {
		log.Printf("[STRMSync] Warning: failed to persist incremental sync status: %v", err)
	}
}

func (s *STRMSyncService) StartScheduler(fullIntervalMin, incrementalIntervalMin, auditIntervalMin int) {
	if fullIntervalMin > 0 {
		go func() {
			ticker := time.NewTicker(time.Duration(fullIntervalMin) * time.Minute)
			defer ticker.Stop()
			for range ticker.C {
				if _, err := s.FullSync(); err != nil {
					log.Printf("[STRMSync] Scheduled full sync failed: %v", err)
				}
			}
		}()
		log.Printf("[STRMSync] Full sync scheduled every %d minutes", fullIntervalMin)
	}

	if incrementalIntervalMin > 0 {
		go func() {
			ticker := time.NewTicker(time.Duration(incrementalIntervalMin) * time.Minute)
			defer ticker.Stop()
			for range ticker.C {
				if _, err := s.IncrementalSync(); err != nil {
					log.Printf("[STRMSync] Scheduled incremental sync failed: %v", err)
				}
			}
		}()
		log.Printf("[STRMSync] Incremental sync scheduled every %d minutes", incrementalIntervalMin)
	}

	if auditIntervalMin > 0 {
		go func() {
			ticker := time.NewTicker(time.Duration(auditIntervalMin) * time.Minute)
			defer ticker.Stop()
			for range ticker.C {
				result, err := s.AuditSTRMInventory()
				if err != nil {
					log.Printf("[STRMSync] Scheduled audit failed: %v", err)
					continue
				}
				log.Printf("[STRMSync] Scheduled audit: local_strm=%d, db_resources=%d, local_only=%d, db_only=%d",
					result.LocalSTRMCount, result.DBResourceCount, len(result.LocalOnly), len(result.DBOnly))
				if len(result.LocalOnly) > 0 {
					log.Printf("[STRMSync] Scheduled audit local_only sample: %s", formatAuditSample(result.LocalOnly, 5))
				}
				if len(result.DBOnly) > 0 {
					log.Printf("[STRMSync] Scheduled audit db_only sample: %s", formatAuditSample(result.DBOnly, 5))
				}
			}
		}()
		log.Printf("[STRMSync] Audit scheduled every %d minutes", auditIntervalMin)
	}
}

// MetadataSync performs a standalone metadata sync for all resources.
// If force is true, resets all metadata_synced flags and re-syncs everything.
// Otherwise, only processes resources that haven't had metadata synced yet.
func (s *STRMSyncService) MetadataSync(force bool) (*SyncResult, error) {
	s.mu.Lock()
	if s.status.IsSyncing {
		s.mu.Unlock()
		return nil, fmt.Errorf("sync already in progress (%s)", s.status.SyncType)
	}
	s.status.IsSyncing = true
	s.status.SyncType = "metadata"
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		s.status.IsSyncing = false
		s.status.SyncType = ""
		s.mu.Unlock()
	}()

	// If force, reset all metadata_synced flags
	if force {
		count, err := s.store.ResetAllMetadataSynced()
		if err != nil {
			return nil, fmt.Errorf("failed to reset metadata flags: %w", err)
		}
		log.Printf("[STRMSync] Force metadata sync: reset %d resources", count)
	}

	// Get resources needing metadata sync
	resources, err := s.store.GetResourcesNeedingMetadataSync()
	if err != nil {
		return nil, fmt.Errorf("failed to get resources needing metadata: %w", err)
	}

	if len(resources) == 0 {
		log.Printf("[STRMSync] No resources need metadata sync")
		return &SyncResult{Total: 0}, nil
	}

	log.Printf("[STRMSync] Metadata sync: %d resources to process", len(resources))

	nfoCount, imgCount, subCount := 0, 0, 0

	for _, rec := range resources {
		// Get sources for this resource from DB
		dbSources, err := s.store.GetResourceSources(rec.ResourceID)
		if err != nil || len(dbSources) == 0 {
			log.Printf("[STRMSync] Warning: no sources found for %s (%s)", rec.Name, rec.ResourceID)
			continue
		}

		// Try each source to get item details and download metadata
		var detail *strm.MediaItem
		var successProvider *strm.EmbyProvider
		var successEmbyItemID string
		for _, src := range dbSources {
			group := s.groupMgr.GetByName(src.ServerGroup)
			if group == nil {
				continue
			}
			provider, err := s.getProviderForGroup(group)
			if err != nil {
				continue
			}
			detail, err = provider.GetItemDetails(src.EmbyItemID)
			if err != nil {
				log.Printf("[STRMSync] Warning: failed to get details for %s from %s: %v", rec.Name, src.ServerGroup, err)
				continue
			}
			successProvider = provider
			successEmbyItemID = src.EmbyItemID
			break
		}

		if detail == nil {
			log.Printf("[STRMSync] Warning: could not get details for %s from any source", rec.Name)
			continue
		}

		// Sync NFO
		if s.options.SyncNFO && detail.Metadata != nil {
			if err := strm.GenerateNFO(detail, s.outputDir); err != nil {
				log.Printf("[STRMSync] Warning: failed to generate NFO for %s: %v", rec.Name, err)
			} else {
				nfoCount++
			}
		}

		// Sync Images
		if s.options.SyncImages {
			relDir := filepath.Dir(filepath.Join(s.outputDir, rec.RelPath))
			if detail.PosterURL != "" {
				var posterPath string
				if rec.Type == "Movie" {
					posterPath = filepath.Join(relDir, "poster.jpg")
				} else {
					posterPath = filepath.Join(s.outputDir, rec.RelPath+"-poster.jpg")
				}
				if err := successProvider.DownloadImage(detail.PosterURL, posterPath); err == nil {
					imgCount++
				} else {
					log.Printf("[STRMSync] Warning: failed to download poster for %s: %v", rec.Name, err)
				}
			}
			if detail.FanartURL != "" {
				var fanartPath string
				if rec.Type == "Movie" {
					fanartPath = filepath.Join(relDir, "fanart.jpg")
				} else {
					fanartPath = filepath.Join(s.outputDir, rec.RelPath+"-fanart.jpg")
				}
				if err := successProvider.DownloadImage(detail.FanartURL, fanartPath); err == nil {
					imgCount++
				} else {
					log.Printf("[STRMSync] Warning: failed to download fanart for %s: %v", rec.Name, err)
				}
			}
		}

		// Sync Subtitles
		if s.options.SyncSubtitles && len(detail.Subtitles) > 0 {
			if s.options.SubtitleLazyLoad {
				// Lazy load mode: store subtitle metadata and create sidecar placeholders.
				for _, sub := range detail.Subtitles {
					if err := s.store.UpsertSubtitle(rec.ResourceID, sub.Index, sub.Language, sub.Codec, sub.DisplayTitle, sub.MediaSourceID); err != nil {
						log.Printf("[STRMSync] Warning: failed to store subtitle metadata for %s: %v", rec.Name, err)
					} else {
						if err := ensureSubtitlePlaceholder(s.outputDir, rec.RelPath, sub.Language, sub.Codec); err != nil {
							log.Printf("[STRMSync] Warning: failed to create subtitle placeholder for %s: %v", rec.Name, err)
						}
						subCount++
					}
				}
			} else {
				// Immediate mode: download subtitle files now
				for _, sub := range detail.Subtitles {
					langTag := strm.SubtitleLanguageTag(sub.Language)
					ext := strm.SubtitleExtension(sub.Codec)
					subPath := filepath.Join(s.outputDir, fmt.Sprintf("%s.%s.%s", rec.RelPath, langTag, ext))
					if err := successProvider.DownloadSubtitle(successEmbyItemID, sub.MediaSourceID, sub.Index, sub.Codec, subPath); err == nil {
						// Also store metadata in DB for consistency
						s.store.UpsertSubtitle(rec.ResourceID, sub.Index, sub.Language, sub.Codec, sub.DisplayTitle, sub.MediaSourceID)
						s.store.SetSubtitleDownloaded(rec.ResourceID, sub.Index, true)
						subCount++
					} else {
						log.Printf("[STRMSync] Warning: failed to download subtitle for %s: %v", rec.Name, err)
					}
				}
			}
		}

		// Mark as synced
		if err := s.store.SetMetadataSynced(rec.ResourceID, true); err != nil {
			log.Printf("[STRMSync] Warning: failed to mark metadata synced for %s: %v", rec.Name, err)
		}
	}

	result := &SyncResult{
		Total:      len(resources),
		NFOSynced:  nfoCount,
		ImgSynced:  imgCount,
		SubsSynced: subCount,
	}

	log.Printf("[STRMSync] Metadata sync completed: total=%d, nfo=%d, img=%d, subs=%d",
		len(resources), nfoCount, imgCount, subCount)

	return result, nil
}

// NFOReloadSync reloads NFO files from upstream Emby servers.
// If force is true, reloads all NFO files. Otherwise, only generates NFO for resources missing local NFO files.
func (s *STRMSyncService) NFOReloadSync(force bool) (*SyncResult, error) {
	s.mu.Lock()
	if s.status.IsSyncing {
		s.mu.Unlock()
		return nil, fmt.Errorf("sync already in progress (%s)", s.status.SyncType)
	}
	s.status.IsSyncing = true
	s.status.SyncType = "nfo_reload"
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		s.status.IsSyncing = false
		s.status.SyncType = ""
		s.mu.Unlock()
	}()

	// Get all resources from DB
	allResources, err := s.store.GetAllMediaResources()
	if err != nil {
		return nil, fmt.Errorf("failed to get media resources: %w", err)
	}

	if len(allResources) == 0 {
		log.Printf("[STRMSync] NFO reload: no resources found in database")
		return &SyncResult{Total: 0}, nil
	}

	// Filter resources based on mode
	var targetResources []store.MediaResourceRecord
	if force {
		targetResources = allResources
		log.Printf("[STRMSync] NFO reload (force): processing all %d resources", len(allResources))
	} else {
		for _, rec := range allResources {
			nfoPath := filepath.Join(s.outputDir, rec.RelPath+".nfo")
			if _, err := os.Stat(nfoPath); os.IsNotExist(err) {
				targetResources = append(targetResources, rec)
			}
		}
		log.Printf("[STRMSync] NFO reload (incremental): %d of %d resources missing NFO files",
			len(targetResources), len(allResources))
	}

	if len(targetResources) == 0 {
		log.Printf("[STRMSync] NFO reload: all resources already have NFO files")
		return &SyncResult{Total: 0}, nil
	}

	nfoCount := 0
	errCount := 0

	for _, rec := range targetResources {
		// Get sources for this resource from DB
		dbSources, err := s.store.GetResourceSources(rec.ResourceID)
		if err != nil || len(dbSources) == 0 {
			log.Printf("[STRMSync] NFO reload: no sources found for %s (%s)", rec.Name, rec.ResourceID)
			errCount++
			continue
		}

		// Try each source to get item details
		var detail *strm.MediaItem
		for _, src := range dbSources {
			group := s.groupMgr.GetByName(src.ServerGroup)
			if group == nil {
				continue
			}
			provider, err := s.getProviderForGroup(group)
			if err != nil {
				continue
			}
			detail, err = provider.GetItemDetails(src.EmbyItemID)
			if err != nil {
				log.Printf("[STRMSync] NFO reload: failed to get details for %s from %s: %v", rec.Name, src.ServerGroup, err)
				continue
			}
			break // got details from one source
		}

		if detail == nil {
			log.Printf("[STRMSync] NFO reload: could not get details for %s from any source", rec.Name)
			errCount++
			continue
		}

		if detail.Metadata == nil {
			log.Printf("[STRMSync] NFO reload: no metadata available for %s", rec.Name)
			errCount++
			continue
		}

		// Generate NFO file
		if err := strm.GenerateNFO(detail, s.outputDir); err != nil {
			log.Printf("[STRMSync] NFO reload: failed to generate NFO for %s: %v", rec.Name, err)
			errCount++
			continue
		}

		nfoCount++
	}

	result := &SyncResult{
		Total:     len(targetResources),
		NFOSynced: nfoCount,
	}
	if errCount > 0 {
		result.Error = fmt.Sprintf("%d items failed", errCount)
	}

	log.Printf("[STRMSync] NFO reload completed: total=%d, synced=%d, errors=%d",
		len(targetResources), nfoCount, errCount)

	return result, nil
}

// getProviderForGroup creates an EmbyProvider for a specific server group.
func (s *STRMSyncService) getProviderForGroup(group *model.ServerGroup) (*strm.EmbyProvider, error) {
	_, token, err := s.embyService.GetTokenWithRetry(group)
	if err != nil {
		return nil, err
	}
	return strm.NewEmbyProvider(group.ServerURL, token, s.rateLimiter), nil
}

// getAnyProvider returns a provider from any available group.
func (s *STRMSyncService) getAnyProvider() (*strm.EmbyProvider, error) {
	for _, group := range s.groupMgr.Available() {
		provider, err := s.getProviderForGroup(group)
		if err == nil {
			return provider, nil
		}
	}
	return nil, fmt.Errorf("no healthy server group available")
}

func formatAuditSample(items []string, limit int) string {
	if len(items) == 0 || limit <= 0 {
		return ""
	}
	if len(items) <= limit {
		return fmt.Sprintf("%v", items)
	}
	return fmt.Sprintf("%v ... (+%d more)", items[:limit], len(items)-limit)
}

func ensureSubtitlePlaceholder(outputDir, relPath, language, codec string) error {
	langTag := strm.SubtitleLanguageTag(language)
	ext := strm.SubtitleExtension(codec)
	subPath := filepath.Join(outputDir, fmt.Sprintf("%s.%s.%s", relPath, langTag, ext))

	if info, err := os.Stat(subPath); err == nil && !info.IsDir() {
		return nil
	} else if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to stat subtitle placeholder %s: %w", subPath, err)
	}

	if err := os.MkdirAll(filepath.Dir(subPath), 0755); err != nil {
		return fmt.Errorf("failed to create subtitle placeholder directory: %w", err)
	}

	if err := os.WriteFile(subPath, subtitlePlaceholderContent(ext), 0644); err != nil {
		return fmt.Errorf("failed to write subtitle placeholder %s: %w", subPath, err)
	}

	return nil
}

func subtitlePlaceholderContent(ext string) []byte {
	switch ext {
	case "ass":
		return []byte("[Script Info]\nScriptType: v4.00+\nWrapStyle: 0\nPlayResX: 384\nPlayResY: 288\n\n[V4+ Styles]\nFormat: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding\nStyle: Default,Arial,20,&H00FFFFFF,&H000000FF,&H00000000,&H64000000,0,0,0,0,100,100,0,0,1,2,0,2,10,10,10,1\n\n[Events]\nFormat: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\nDialogue: 0,0:00:00.00,0:00:00.01,Default,,0,0,0,, \n")
	case "srt":
		return []byte("1\n00:00:00,000 --> 00:00:00,001\n \n")
	case "vtt":
		return []byte("WEBVTT\n\n00:00.000 --> 00:00.001\n \n")
	default:
		return []byte("")
	}
}
