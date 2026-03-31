package strm

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"time"
)

// MediaItem represents a media item from an Emby library.
type MediaItem struct {
	ID       string // Emby item ID
	Name     string // Display name
	Type     string // Movie, Episode, etc.
	Path     string // Original path on server
	MediaURL string // The streaming URL path (e.g., /emby/Videos/{id}/stream.mp4)
	Year     int    // Production year

	// Series/Episode info (populated by ListItems for folder organization)
	SeriesName    string // Series name (for episodes)
	SeasonNumber  int    // Season number (for episodes)
	EpisodeNumber int    // Episode number (for episodes)

	// Metadata (for NFO generation)
	Metadata *ItemMetadata

	// External subtitles
	Subtitles []SubtitleInfo

	// Image URLs (relative to server)
	PosterURL string // /emby/Items/{id}/Images/Primary
	FanartURL string // /emby/Items/{id}/Images/Backdrop
}

// MatchKey returns a deduplication key for matching the same media across different servers.
// Movies:   "movie:{sanitized_name}:{year}"
// Episodes: "episode:{sanitized_series}:s{season}e{episode}"
func (m *MediaItem) MatchKey() string {
	if m.Type == "Episode" && m.SeriesName != "" {
		return fmt.Sprintf("episode:%s:s%de%d",
			strings.ToLower(sanitizeForMatch(m.SeriesName)),
			m.SeasonNumber,
			m.EpisodeNumber,
		)
	}
	return fmt.Sprintf("movie:%s:%d",
		strings.ToLower(sanitizeForMatch(m.Name)),
		m.Year,
	)
}

// ResourceID generates a stable unique ID for this media resource based on MatchKey.
func (m *MediaItem) ResourceID() string {
	hash := sha256.Sum256([]byte(m.MatchKey()))
	return fmt.Sprintf("%x", hash[:10]) // 20-char hex
}

// sanitizeForMatch removes extra whitespace and special chars for matching.
func sanitizeForMatch(s string) string {
	s = strings.TrimSpace(s)
	// Collapse multiple spaces
	var prev rune
	var builder strings.Builder
	for _, r := range s {
		if r == ' ' && prev == ' ' {
			continue
		}
		builder.WriteRune(r)
		prev = r
	}
	return builder.String()
}

// ItemMetadata holds detailed metadata for NFO generation.
type ItemMetadata struct {
	Title          string
	OriginalTitle  string
	SortTitle      string
	Year           int
	PremiereDate   string
	Overview       string
	Tagline        string
	Rating         float64 // CommunityRating
	OfficialRating string  // e.g., "PG-13"
	Runtime        int     // in minutes
	Genres         []string
	Studios        []string
	Tags           []string
	People         []PersonInfo
	IMDBID         string
	TMDBID         string
	TVDBID         string

	// Episode specific
	SeriesName    string
	SeasonNumber  int
	EpisodeNumber int
}

// PersonInfo represents a cast/crew member.
type PersonInfo struct {
	Name string
	Role string
	Type string // Actor, Director, Writer, etc.
}

// SubtitleInfo represents an external subtitle track.
type SubtitleInfo struct {
	Index         int
	Language      string // e.g., "chi", "eng"
	DisplayTitle  string // e.g., "Chinese (Simplified)"
	Codec         string // e.g., "srt", "ass"
	IsExternal    bool
	MediaSourceID string
}

// Provider is the interface for generating .strm files.
type Provider interface {
	// ListLibraries returns available media libraries from the Emby server.
	ListLibraries() ([]Library, error)

	// ListItems returns all media items in a given library.
	ListItems(libraryID string) ([]MediaItem, error)

	// ListItemsSince returns media items added or modified since the given time.
	ListItemsSince(libraryID string, since time.Time) ([]MediaItem, error)

	// GetItemDetails fetches full metadata, subtitle info, and image info for an item.
	GetItemDetails(itemID string) (*MediaItem, error)

	// GenerateSTRM generates .strm files for the given media items.
	// Uses resource_id in the URL for routing.
	// mode: "302" for redirect, "proxy" for reverse proxy streaming.
	GenerateSTRM(items []MediaItem, proxyBaseURL string, outputDir string, urlHashID string, mode string) error

	// DownloadSubtitle downloads a subtitle file and saves it locally.
	DownloadSubtitle(itemID, mediaSourceID string, subtitleIndex int, codec, outputPath string) error

	// DownloadImage downloads an image and saves it locally.
	DownloadImage(imageURL, outputPath string) error
}

// Library represents an Emby media library.
type Library struct {
	ID   string
	Name string
	Type string // movies, tvshows, music, etc.
}
