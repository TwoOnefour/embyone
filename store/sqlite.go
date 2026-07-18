package store

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// Store provides SQLite-based persistence for sync status, media resources, and sources.
type Store struct {
	db *sql.DB
}

// SyncStatusRecord represents a persisted sync status entry.
type SyncStatusRecord struct {
	Key      string    `json:"key"`
	SyncTime time.Time `json:"sync_time"`
	Result   string    `json:"result"`
}

// MediaResourceRecord represents a unique media resource (deduplicated across servers).
type MediaResourceRecord struct {
	ResourceID string `json:"resource_id"`
	RelPath    string `json:"rel_path"`
	Name       string `json:"name"`
	Type       string `json:"type"`
	MatchKey   string `json:"match_key"`
}

// ResourceSourceRecord represents a source for a media resource on a specific server.
type ResourceSourceRecord struct {
	ResourceID  string `json:"resource_id"`
	ServerGroup string `json:"server_group"`
	EmbyItemID  string `json:"emby_item_id"`
	MediaURL    string `json:"media_url"`
	Status      string `json:"status"` // "active", "unavailable"
}

// SubtitleRecord represents subtitle metadata for a media resource.
type SubtitleRecord struct {
	ResourceID    string `json:"resource_id"`
	SubtitleIndex int    `json:"subtitle_index"`
	Language      string `json:"language"`
	Codec         string `json:"codec"`
	DisplayTitle  string `json:"display_title"`
	MediaSourceID string `json:"media_source_id"`
	Downloaded    bool   `json:"downloaded"`
}

// New creates a new Store with the given SQLite database path.
func New(dbPath string) (*Store, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	if _, err := db.Exec("PRAGMA journal_mode=WAL"); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to set WAL mode: %w", err)
	}

	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to migrate database: %w", err)
	}

	log.Printf("[Store] SQLite database initialized: %s", dbPath)
	return s, nil
}

// Close closes the database connection.
func (s *Store) Close() error {
	return s.db.Close()
}

// migrate creates the necessary tables if they don't exist.
func (s *Store) migrate() error {
	migrations := []string{
		// Sync status (per server group)
		`CREATE TABLE IF NOT EXISTS sync_status (
			key        TEXT PRIMARY KEY,
			sync_time  DATETIME NOT NULL,
			result     TEXT NOT NULL DEFAULT '{}'
		)`,
		// Unique media resources (deduplicated across servers)
		`CREATE TABLE IF NOT EXISTS media_resources (
			resource_id  TEXT PRIMARY KEY,
			rel_path     TEXT NOT NULL,
			name         TEXT NOT NULL DEFAULT '',
			type         TEXT NOT NULL DEFAULT '',
			match_key    TEXT NOT NULL,
			synced_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_media_resources_match_key ON media_resources(match_key)`,
		`CREATE INDEX IF NOT EXISTS idx_media_resources_rel_path ON media_resources(rel_path)`,
		// Sources for each resource (which servers have it)
		`CREATE TABLE IF NOT EXISTS resource_sources (
			resource_id    TEXT NOT NULL,
			server_group   TEXT NOT NULL,
			emby_item_id   TEXT NOT NULL,
			media_url      TEXT NOT NULL DEFAULT '',
			status         TEXT NOT NULL DEFAULT 'active',
			last_checked   DATETIME,
			PRIMARY KEY (resource_id, server_group)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_resource_sources_server_group ON resource_sources(server_group)`,
		`CREATE INDEX IF NOT EXISTS idx_resource_sources_status ON resource_sources(status)`,
		// Subtitle metadata for lazy loading
		`CREATE TABLE IF NOT EXISTS resource_subtitles (
			resource_id     TEXT NOT NULL,
			subtitle_index  INTEGER NOT NULL,
			language        TEXT NOT NULL DEFAULT '',
			codec           TEXT NOT NULL DEFAULT '',
			display_title   TEXT NOT NULL DEFAULT '',
			media_source_id TEXT NOT NULL DEFAULT '',
			downloaded      INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (resource_id, subtitle_index)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_resource_subtitles_resource_id ON resource_subtitles(resource_id)`,
		`CREATE INDEX IF NOT EXISTS idx_resource_subtitles_downloaded ON resource_subtitles(downloaded)`,
	}

	for _, m := range migrations {
		if _, err := s.db.Exec(m); err != nil {
			return fmt.Errorf("migration failed: %w", err)
		}
	}

	// Incremental migrations (idempotent ALTER TABLE additions)
	alterMigrations := []string{
		`ALTER TABLE media_resources ADD COLUMN metadata_synced INTEGER NOT NULL DEFAULT 0`,
	}
	for _, m := range alterMigrations {
		s.db.Exec(m) // Ignore errors (column may already exist)
	}

	return nil
}

// --- Sync Status Operations ---

// SaveSyncStatus saves or updates a sync status record.
func (s *Store) SaveSyncStatus(key string, syncTime time.Time, resultJSON string) error {
	_, err := s.db.Exec(
		`INSERT OR REPLACE INTO sync_status (key, sync_time, result) VALUES (?, ?, ?)`,
		key, syncTime.UTC().Format(time.RFC3339), resultJSON,
	)
	return err
}

// GetSyncStatus retrieves a sync status record by key.
func (s *Store) GetSyncStatus(key string) (*SyncStatusRecord, error) {
	row := s.db.QueryRow(`SELECT key, sync_time, result FROM sync_status WHERE key = ?`, key)

	var rec SyncStatusRecord
	var syncTimeStr string
	if err := row.Scan(&rec.Key, &syncTimeStr, &rec.Result); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}

	t, err := parseTime(syncTimeStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse sync_time '%s': %w", syncTimeStr, err)
	}
	rec.SyncTime = t

	return &rec, nil
}

// DeleteSyncStatus removes a sync status record by key.
func (s *Store) DeleteSyncStatus(key string) error {
	_, err := s.db.Exec(`DELETE FROM sync_status WHERE key = ?`, key)
	return err
}

// GetLastSyncTime retrieves the last sync time for a given key.
func (s *Store) GetLastSyncTime(key string) (time.Time, error) {
	rec, err := s.GetSyncStatus(key)
	if err != nil {
		return time.Time{}, err
	}
	if rec == nil {
		return time.Time{}, nil
	}
	return rec.SyncTime, nil
}

// --- Media Resources Operations ---

// UpsertMediaResource inserts or updates a media resource.
func (s *Store) UpsertMediaResource(resourceID, relPath, name, itemType, matchKey string) error {
	_, err := s.db.Exec(
		`INSERT OR REPLACE INTO media_resources (resource_id, rel_path, name, type, match_key, synced_at) VALUES (?, ?, ?, ?, ?, ?)`,
		resourceID, relPath, name, itemType, matchKey, time.Now().UTC().Format(time.RFC3339),
	)
	return err
}

// GetMediaResourceByMatchKey finds a resource by its match key.
func (s *Store) GetMediaResourceByMatchKey(matchKey string) (*MediaResourceRecord, error) {
	row := s.db.QueryRow(`SELECT resource_id, rel_path, name, type, match_key FROM media_resources WHERE match_key = ?`, matchKey)

	var rec MediaResourceRecord
	if err := row.Scan(&rec.ResourceID, &rec.RelPath, &rec.Name, &rec.Type, &rec.MatchKey); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &rec, nil
}

// GetMediaResourceByID finds a resource by its resource_id.
func (s *Store) GetMediaResourceByID(resourceID string) (*MediaResourceRecord, error) {
	row := s.db.QueryRow(`SELECT resource_id, rel_path, name, type, match_key FROM media_resources WHERE resource_id = ?`, resourceID)

	var rec MediaResourceRecord
	if err := row.Scan(&rec.ResourceID, &rec.RelPath, &rec.Name, &rec.Type, &rec.MatchKey); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &rec, nil
}

// GetMediaResourceByRelPath finds a resource by its relative path.
func (s *Store) GetMediaResourceByRelPath(relPath string) (*MediaResourceRecord, error) {
	candidates := []string{relPath}
	alt := alternatePathSeparators(relPath)
	if alt != relPath {
		candidates = append(candidates, alt)
	}

	for _, candidate := range candidates {
		row := s.db.QueryRow(`SELECT resource_id, rel_path, name, type, match_key FROM media_resources WHERE rel_path = ?`, candidate)

		var rec MediaResourceRecord
		if err := row.Scan(&rec.ResourceID, &rec.RelPath, &rec.Name, &rec.Type, &rec.MatchKey); err != nil {
			if err == sql.ErrNoRows {
				continue
			}
			return nil, err
		}
		return &rec, nil
	}

	return nil, nil
}

// GetAllResourceRelPaths returns a set of all tracked relative paths.
func (s *Store) GetAllResourceRelPaths() (map[string]bool, error) {
	rows, err := s.db.Query(`SELECT rel_path FROM media_resources`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string]bool)
	for rows.Next() {
		var relPath string
		if err := rows.Scan(&relPath); err != nil {
			return nil, err
		}
		result[relPath] = true
	}
	return result, rows.Err()
}

// GetAllResourceMatchKeys returns a map of matchKey -> ResourceRecord.
func (s *Store) GetAllResourceMatchKeys() (map[string]MediaResourceRecord, error) {
	rows, err := s.db.Query(`SELECT resource_id, rel_path, name, type, match_key FROM media_resources`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string]MediaResourceRecord)
	for rows.Next() {
		var rec MediaResourceRecord
		if err := rows.Scan(&rec.ResourceID, &rec.RelPath, &rec.Name, &rec.Type, &rec.MatchKey); err != nil {
			return nil, err
		}
		result[rec.MatchKey] = rec
	}
	return result, rows.Err()
}

// DeleteMediaResource removes a media resource, its sources, and its subtitles.
func (s *Store) DeleteMediaResource(resourceID string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`DELETE FROM resource_sources WHERE resource_id = ?`, resourceID); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM resource_subtitles WHERE resource_id = ?`, resourceID); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_resources WHERE resource_id = ?`, resourceID); err != nil {
		return err
	}
	return tx.Commit()
}

// --- Resource Sources Operations ---

// UpsertResourceSource inserts or updates a resource source.
func (s *Store) UpsertResourceSource(resourceID, serverGroup, embyItemID, mediaURL string) error {
	_, err := s.db.Exec(
		`INSERT OR REPLACE INTO resource_sources (resource_id, server_group, emby_item_id, media_url, status, last_checked) VALUES (?, ?, ?, ?, 'active', ?)`,
		resourceID, serverGroup, embyItemID, mediaURL, time.Now().UTC().Format(time.RFC3339),
	)
	return err
}

// GetResourceSources returns all sources for a resource, ordered by status (active first).
func (s *Store) GetResourceSources(resourceID string) ([]ResourceSourceRecord, error) {
	rows, err := s.db.Query(
		`SELECT resource_id, server_group, emby_item_id, media_url, status FROM resource_sources WHERE resource_id = ? ORDER BY CASE status WHEN 'active' THEN 0 ELSE 1 END`,
		resourceID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []ResourceSourceRecord
	for rows.Next() {
		var rec ResourceSourceRecord
		if err := rows.Scan(&rec.ResourceID, &rec.ServerGroup, &rec.EmbyItemID, &rec.MediaURL, &rec.Status); err != nil {
			return nil, err
		}
		result = append(result, rec)
	}
	return result, rows.Err()
}

// GetActiveResourceSources returns only active sources for a resource.
func (s *Store) GetActiveResourceSources(resourceID string) ([]ResourceSourceRecord, error) {
	rows, err := s.db.Query(
		`SELECT resource_id, server_group, emby_item_id, media_url, status FROM resource_sources WHERE resource_id = ? AND status = 'active'`,
		resourceID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []ResourceSourceRecord
	for rows.Next() {
		var rec ResourceSourceRecord
		if err := rows.Scan(&rec.ResourceID, &rec.ServerGroup, &rec.EmbyItemID, &rec.MediaURL, &rec.Status); err != nil {
			return nil, err
		}
		result = append(result, rec)
	}
	return result, rows.Err()
}

// SetSourceStatus updates the status of a resource source.
func (s *Store) SetSourceStatus(resourceID, serverGroup, status string) error {
	_, err := s.db.Exec(
		`UPDATE resource_sources SET status = ?, last_checked = ? WHERE resource_id = ? AND server_group = ?`,
		status, time.Now().UTC().Format(time.RFC3339), resourceID, serverGroup,
	)
	return err
}

// SetAllSourcesForGroup updates status for all sources from a given server group.
func (s *Store) SetAllSourcesForGroup(serverGroup, status string) error {
	_, err := s.db.Exec(
		`UPDATE resource_sources SET status = ?, last_checked = ? WHERE server_group = ?`,
		status, time.Now().UTC().Format(time.RFC3339), serverGroup,
	)
	return err
}

// DeleteSourcesForGroup removes all sources from a given server group.
func (s *Store) DeleteSourcesForGroup(serverGroup string) error {
	_, err := s.db.Exec(`DELETE FROM resource_sources WHERE server_group = ?`, serverGroup)
	return err
}

// GetOrphanedResources returns resources that have no active sources.
func (s *Store) GetOrphanedResources() ([]MediaResourceRecord, error) {
	rows, err := s.db.Query(`
		SELECT r.resource_id, r.rel_path, r.name, r.type, r.match_key 
		FROM media_resources r 
		WHERE NOT EXISTS (
			SELECT 1 FROM resource_sources s WHERE s.resource_id = r.resource_id AND s.status = 'active'
		)
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []MediaResourceRecord
	for rows.Next() {
		var rec MediaResourceRecord
		if err := rows.Scan(&rec.ResourceID, &rec.RelPath, &rec.Name, &rec.Type, &rec.MatchKey); err != nil {
			return nil, err
		}
		result = append(result, rec)
	}
	return result, rows.Err()
}

// --- Metadata Sync Operations ---

// SetMetadataSynced marks a resource's metadata as synced (or not).
func (s *Store) SetMetadataSynced(resourceID string, synced bool) error {
	val := 0
	if synced {
		val = 1
	}
	_, err := s.db.Exec(`UPDATE media_resources SET metadata_synced = ? WHERE resource_id = ?`, val, resourceID)
	return err
}

// ResetAllMetadataSynced resets metadata_synced to 0 for all resources.
func (s *Store) ResetAllMetadataSynced() (int64, error) {
	result, err := s.db.Exec(`UPDATE media_resources SET metadata_synced = 0`)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// GetResourcesNeedingMetadataSync returns all resources where metadata_synced = 0.
func (s *Store) GetResourcesNeedingMetadataSync() ([]MediaResourceRecord, error) {
	rows, err := s.db.Query(`SELECT resource_id, rel_path, name, type, match_key FROM media_resources WHERE metadata_synced = 0`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []MediaResourceRecord
	for rows.Next() {
		var rec MediaResourceRecord
		if err := rows.Scan(&rec.ResourceID, &rec.RelPath, &rec.Name, &rec.Type, &rec.MatchKey); err != nil {
			return nil, err
		}
		result = append(result, rec)
	}
	return result, rows.Err()
}

// GetAllMediaResources returns all media resources.
func (s *Store) GetAllMediaResources() ([]MediaResourceRecord, error) {
	rows, err := s.db.Query(`SELECT resource_id, rel_path, name, type, match_key FROM media_resources`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []MediaResourceRecord
	for rows.Next() {
		var rec MediaResourceRecord
		if err := rows.Scan(&rec.ResourceID, &rec.RelPath, &rec.Name, &rec.Type, &rec.MatchKey); err != nil {
			return nil, err
		}
		result = append(result, rec)
	}
	return result, rows.Err()
}

// --- Subtitle Operations ---

// UpsertSubtitle inserts or updates a subtitle record for a resource.
func (s *Store) UpsertSubtitle(resourceID string, subtitleIndex int, language, codec, displayTitle, mediaSourceID string) error {
	_, err := s.db.Exec(
		`INSERT OR REPLACE INTO resource_subtitles (resource_id, subtitle_index, language, codec, display_title, media_source_id, downloaded)
		 VALUES (?, ?, ?, ?, ?, ?, COALESCE((SELECT downloaded FROM resource_subtitles WHERE resource_id = ? AND subtitle_index = ?), 0))`,
		resourceID, subtitleIndex, language, codec, displayTitle, mediaSourceID, resourceID, subtitleIndex,
	)
	return err
}

// GetSubtitles returns all subtitle records for a resource.
func (s *Store) GetSubtitles(resourceID string) ([]SubtitleRecord, error) {
	rows, err := s.db.Query(
		`SELECT resource_id, subtitle_index, language, codec, display_title, media_source_id, downloaded
		 FROM resource_subtitles WHERE resource_id = ? ORDER BY subtitle_index`,
		resourceID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []SubtitleRecord
	for rows.Next() {
		var rec SubtitleRecord
		var downloaded int
		if err := rows.Scan(&rec.ResourceID, &rec.SubtitleIndex, &rec.Language, &rec.Codec, &rec.DisplayTitle, &rec.MediaSourceID, &downloaded); err != nil {
			return nil, err
		}
		rec.Downloaded = downloaded == 1
		result = append(result, rec)
	}
	return result, rows.Err()
}

// GetUndownloadedSubtitles returns subtitle records that haven't been downloaded yet for a resource.
func (s *Store) GetUndownloadedSubtitles(resourceID string) ([]SubtitleRecord, error) {
	rows, err := s.db.Query(
		`SELECT resource_id, subtitle_index, language, codec, display_title, media_source_id, downloaded
		 FROM resource_subtitles WHERE resource_id = ? AND downloaded = 0 ORDER BY subtitle_index`,
		resourceID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []SubtitleRecord
	for rows.Next() {
		var rec SubtitleRecord
		var downloaded int
		if err := rows.Scan(&rec.ResourceID, &rec.SubtitleIndex, &rec.Language, &rec.Codec, &rec.DisplayTitle, &rec.MediaSourceID, &downloaded); err != nil {
			return nil, err
		}
		rec.Downloaded = downloaded == 1
		result = append(result, rec)
	}
	return result, rows.Err()
}

// SetSubtitleDownloaded marks a subtitle as downloaded.
func (s *Store) SetSubtitleDownloaded(resourceID string, subtitleIndex int, downloaded bool) error {
	val := 0
	if downloaded {
		val = 1
	}
	_, err := s.db.Exec(
		`UPDATE resource_subtitles SET downloaded = ? WHERE resource_id = ? AND subtitle_index = ?`,
		val, resourceID, subtitleIndex,
	)
	return err
}

// DeleteSubtitlesForResource removes all subtitle records for a resource.
func (s *Store) DeleteSubtitlesForResource(resourceID string) error {
	_, err := s.db.Exec(`DELETE FROM resource_subtitles WHERE resource_id = ?`, resourceID)
	return err
}

// ResetAllSubtitleDownloaded resets downloaded flag to 0 for all subtitles.
func (s *Store) ResetAllSubtitleDownloaded() (int64, error) {
	result, err := s.db.Exec(`UPDATE resource_subtitles SET downloaded = 0`)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// --- Helpers ---

func parseTime(s string) (time.Time, error) {
	formats := []string{
		time.RFC3339,
		"2006-01-02T15:04:05Z",
		"2006-01-02 15:04:05+00:00",
		"2006-01-02 15:04:05",
	}
	for _, f := range formats {
		if t, err := time.Parse(f, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse time: %s", s)
}

func alternatePathSeparators(value string) string {
	if strings.Contains(value, `\`) {
		return strings.ReplaceAll(value, `\`, "/")
	}
	return strings.ReplaceAll(value, "/", `\`)
}

// MarshalResult serializes a result object to JSON string.
func MarshalResult(v interface{}) string {
	data, err := json.Marshal(v)
	if err != nil {
		return "{}"
	}
	return string(data)
}

// UnmarshalResult deserializes a JSON string into a result object.
func UnmarshalResult(data string, v interface{}) error {
	return json.Unmarshal([]byte(data), v)
}
