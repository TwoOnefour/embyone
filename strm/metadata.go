package strm

import (
	"encoding/xml"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// --- Kodi NFO XML structures ---

// MovieNFO represents a Kodi movie NFO file.
type MovieNFO struct {
	XMLName       xml.Name    `xml:"movie"`
	Title         string      `xml:"title"`
	OriginalTitle string      `xml:"originaltitle,omitempty"`
	SortTitle     string      `xml:"sorttitle,omitempty"`
	Year          int         `xml:"year,omitempty"`
	Premiered     string      `xml:"premiered,omitempty"`
	Plot          string      `xml:"plot,omitempty"`
	Tagline       string      `xml:"tagline,omitempty"`
	Rating        float64     `xml:"rating,omitempty"`
	MPAA          string      `xml:"mpaa,omitempty"`
	Runtime       int         `xml:"runtime,omitempty"`
	Genres        []string    `xml:"genre,omitempty"`
	Studios       []string    `xml:"studio,omitempty"`
	Tags          []string    `xml:"tag,omitempty"`
	Actors        []ActorNFO  `xml:"actor,omitempty"`
	Directors     []string    `xml:"director,omitempty"`
	UniqueIDs     []UniqueID  `xml:"uniqueid,omitempty"`
}

// EpisodeNFO represents a Kodi episode NFO file.
type EpisodeNFO struct {
	XMLName       xml.Name    `xml:"episodedetails"`
	Title         string      `xml:"title"`
	ShowTitle     string      `xml:"showtitle,omitempty"`
	Season        int         `xml:"season"`
	Episode       int         `xml:"episode"`
	Year          int         `xml:"year,omitempty"`
	Premiered     string      `xml:"premiered,omitempty"`
	Plot          string      `xml:"plot,omitempty"`
	Rating        float64     `xml:"rating,omitempty"`
	MPAA          string      `xml:"mpaa,omitempty"`
	Runtime       int         `xml:"runtime,omitempty"`
	Actors        []ActorNFO  `xml:"actor,omitempty"`
	Directors     []string    `xml:"director,omitempty"`
	UniqueIDs     []UniqueID  `xml:"uniqueid,omitempty"`
}

// ActorNFO represents an actor in NFO format.
type ActorNFO struct {
	Name  string `xml:"name"`
	Role  string `xml:"role,omitempty"`
}

// UniqueID represents an external ID (IMDB, TMDB, TVDB).
type UniqueID struct {
	XMLName xml.Name `xml:"uniqueid"`
	Type    string   `xml:"type,attr"`
	Default bool     `xml:"default,attr,omitempty"`
	Value   string   `xml:",chardata"`
}

// GenerateNFO creates a Kodi-compatible NFO file for the given media item.
func GenerateNFO(item *MediaItem, outputDir string) error {
	if item.Metadata == nil {
		return nil // No metadata to write
	}

	relPath := BuildRelativePath(*item)
	nfoPath := filepath.Join(outputDir, relPath+".nfo")

	// Ensure directory exists
	if err := os.MkdirAll(filepath.Dir(nfoPath), 0755); err != nil {
		return fmt.Errorf("failed to create directory: %w", err)
	}

	var nfoData []byte
	var err error

	if item.Type == "Episode" {
		nfoData, err = generateEpisodeNFO(item)
	} else {
		nfoData, err = generateMovieNFO(item)
	}

	if err != nil {
		return fmt.Errorf("failed to generate NFO XML: %w", err)
	}

	// Write with XML header
	content := []byte(xml.Header)
	content = append(content, nfoData...)

	if err := os.WriteFile(nfoPath, content, 0644); err != nil {
		return fmt.Errorf("failed to write NFO file %s: %w", nfoPath, err)
	}

	return nil
}

func generateMovieNFO(item *MediaItem) ([]byte, error) {
	meta := item.Metadata
	nfo := MovieNFO{
		Title:         meta.Title,
		OriginalTitle: meta.OriginalTitle,
		SortTitle:     meta.SortTitle,
		Year:          meta.Year,
		Premiered:     meta.PremiereDate,
		Plot:          meta.Overview,
		Tagline:       meta.Tagline,
		Rating:        meta.Rating,
		MPAA:          meta.OfficialRating,
		Runtime:       meta.Runtime,
		Genres:        meta.Genres,
		Studios:       meta.Studios,
		Tags:          meta.Tags,
	}

	// People
	for _, p := range meta.People {
		switch p.Type {
		case "Actor":
			nfo.Actors = append(nfo.Actors, ActorNFO{Name: p.Name, Role: p.Role})
		case "Director":
			nfo.Directors = append(nfo.Directors, p.Name)
		}
	}

	// External IDs
	if meta.IMDBID != "" {
		nfo.UniqueIDs = append(nfo.UniqueIDs, UniqueID{Type: "imdb", Default: true, Value: meta.IMDBID})
	}
	if meta.TMDBID != "" {
		nfo.UniqueIDs = append(nfo.UniqueIDs, UniqueID{Type: "tmdb", Value: meta.TMDBID})
	}
	if meta.TVDBID != "" {
		nfo.UniqueIDs = append(nfo.UniqueIDs, UniqueID{Type: "tvdb", Value: meta.TVDBID})
	}

	return xml.MarshalIndent(nfo, "", "  ")
}

func generateEpisodeNFO(item *MediaItem) ([]byte, error) {
	meta := item.Metadata
	nfo := EpisodeNFO{
		Title:     meta.Title,
		ShowTitle: meta.SeriesName,
		Season:    meta.SeasonNumber,
		Episode:   meta.EpisodeNumber,
		Year:      meta.Year,
		Premiered: meta.PremiereDate,
		Plot:      meta.Overview,
		Rating:    meta.Rating,
		MPAA:      meta.OfficialRating,
		Runtime:   meta.Runtime,
	}

	// People
	for _, p := range meta.People {
		switch p.Type {
		case "Actor":
			nfo.Actors = append(nfo.Actors, ActorNFO{Name: p.Name, Role: p.Role})
		case "Director":
			nfo.Directors = append(nfo.Directors, p.Name)
		}
	}

	// External IDs
	if meta.IMDBID != "" {
		nfo.UniqueIDs = append(nfo.UniqueIDs, UniqueID{Type: "imdb", Default: true, Value: meta.IMDBID})
	}
	if meta.TMDBID != "" {
		nfo.UniqueIDs = append(nfo.UniqueIDs, UniqueID{Type: "tmdb", Value: meta.TMDBID})
	}
	if meta.TVDBID != "" {
		nfo.UniqueIDs = append(nfo.UniqueIDs, UniqueID{Type: "tvdb", Value: meta.TVDBID})
	}

	return xml.MarshalIndent(nfo, "", "  ")
}

// SubtitleExtension returns the file extension for a subtitle codec.
func SubtitleExtension(codec string) string {
	codec = strings.ToLower(codec)
	switch codec {
	case "srt", "subrip":
		return "srt"
	case "ass", "ssa":
		return "ass"
	case "vtt", "webvtt":
		return "vtt"
	case "sub":
		return "sub"
	case "pgs", "pgssub":
		return "sup"
	default:
		return codec
	}
}

// SubtitleLanguageTag returns a standardized language tag for subtitle filenames.
func SubtitleLanguageTag(language string) string {
	if language == "" {
		return "und"
	}
	// Map common 3-letter codes to 2-letter for filenames
	langMap := map[string]string{
		"chi": "zh",
		"zho": "zh",
		"eng": "en",
		"jpn": "ja",
		"kor": "ko",
		"fre": "fr",
		"fra": "fr",
		"ger": "de",
		"deu": "de",
		"spa": "es",
		"por": "pt",
		"rus": "ru",
		"ita": "it",
		"tha": "th",
		"vie": "vi",
		"ara": "ar",
		"hin": "hi",
		"ind": "id",
		"may": "ms",
		"msa": "ms",
		"tur": "tr",
		"pol": "pl",
		"dut": "nl",
		"nld": "nl",
		"swe": "sv",
		"dan": "da",
		"nor": "no",
		"fin": "fi",
		"hun": "hu",
		"ces": "cs",
		"cze": "cs",
		"ron": "ro",
		"rum": "ro",
		"ukr": "uk",
		"heb": "he",
	}

	if short, ok := langMap[strings.ToLower(language)]; ok {
		return short
	}
	return strings.ToLower(language)
}
