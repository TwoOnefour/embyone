package strm

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/time/rate"
)

// EmbyProvider implements the Provider interface using Emby API.
type EmbyProvider struct {
	serverURL   string
	apiKey      string
	httpClient  *http.Client
	rateLimiter *rate.Limiter
}

func NewEmbyProvider(serverURL, apiKey string, rateLimiter *rate.Limiter) *EmbyProvider {
	return &EmbyProvider{
		serverURL: strings.TrimRight(serverURL, "/"),
		apiKey:    apiKey,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
		rateLimiter: rateLimiter,
	}
}

// doGet performs a rate-limited HTTP GET request.
func (p *EmbyProvider) doGet(url string) (*http.Response, error) {
	if p.rateLimiter != nil {
		if err := p.rateLimiter.Wait(context.Background()); err != nil {
			return nil, fmt.Errorf("rate limiter wait failed: %w", err)
		}
	}
	return p.httpClient.Get(url)
}

// embyItemsResponse represents the Emby API response for library items.
type embyItemsResponse struct {
	Items []struct {
		ID                string `json:"Id"`
		Name              string `json:"Name"`
		Type              string `json:"Type"`
		Path              string `json:"Path"`
		ProductionYear    int    `json:"ProductionYear"`
		SeriesName        string `json:"SeriesName"`
		ParentIndexNumber int    `json:"ParentIndexNumber"` // Season number
		IndexNumber       int    `json:"IndexNumber"`       // Episode number
		MediaSources      []struct {
			ID        string `json:"Id"`
			Container string `json:"Container"`
		} `json:"MediaSources"`
	} `json:"Items"`
	TotalRecordCount int `json:"TotalRecordCount"`
}

// embyItemDetailResponse represents the full Emby item detail response.
type embyItemDetailResponse struct {
	ID              string   `json:"Id"`
	Name            string   `json:"Name"`
	OriginalTitle   string   `json:"OriginalTitle"`
	SortName        string   `json:"SortName"`
	Type            string   `json:"Type"`
	Path            string   `json:"Path"`
	Overview        string   `json:"Overview"`
	Taglines        []string `json:"Taglines"`
	CommunityRating float64  `json:"CommunityRating"`
	OfficialRating  string   `json:"OfficialRating"`
	ProductionYear  int      `json:"ProductionYear"`
	PremiereDate    string   `json:"PremiereDate"`
	RunTimeTicks    int64    `json:"RunTimeTicks"`
	Genres          []string `json:"Genres"`
	Studios         []struct {
		Name string `json:"Name"`
	} `json:"Studios"`
	Tags   []string `json:"Tags"`
	People []struct {
		Name string `json:"Name"`
		Role string `json:"Role"`
		Type string `json:"Type"`
	} `json:"People"`
	ProviderIds struct {
		Imdb string `json:"Imdb"`
		Tmdb string `json:"Tmdb"`
		Tvdb string `json:"Tvdb"`
	} `json:"ProviderIds"`
	// Episode specific
	SeriesName        string `json:"SeriesName"`
	ParentIndexNumber int    `json:"ParentIndexNumber"` // Season number
	IndexNumber       int    `json:"IndexNumber"`       // Episode number

	// Image tags for checking availability
	ImageTags struct {
		Primary string `json:"Primary"`
	} `json:"ImageTags"`
	BackdropImageTags []string `json:"BackdropImageTags"`

	// Media sources with streams (for subtitle info)
	MediaSources []struct {
		ID           string `json:"Id"`
		Container    string `json:"Container"`
		MediaStreams []struct {
			Index        int    `json:"Index"`
			Type         string `json:"Type"` // "Video", "Audio", "Subtitle"
			Language     string `json:"Language"`
			DisplayTitle string `json:"DisplayTitle"`
			Codec        string `json:"Codec"`
			IsExternal   bool   `json:"IsExternal"`
		} `json:"MediaStreams"`
	} `json:"MediaSources"`
}

func (p *EmbyProvider) ListLibraries() ([]Library, error) {
	url := fmt.Sprintf("%s/emby/Library/VirtualFolders?api_key=%s", p.serverURL, p.apiKey)

	resp, err := p.doGet(url)
	if err != nil {
		return nil, fmt.Errorf("failed to list libraries: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("list libraries returned status %d: %s", resp.StatusCode, string(body))
	}

	var items []struct {
		Name           string `json:"Name"`
		CollectionType string `json:"CollectionType"`
		ItemId         string `json:"ItemId"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&items); err != nil {
		return nil, fmt.Errorf("failed to decode libraries response: %w", err)
	}

	var libraries []Library
	for _, item := range items {
		libraries = append(libraries, Library{
			ID:   item.ItemId,
			Name: item.Name,
			Type: item.CollectionType,
		})
	}

	return libraries, nil
}

func (p *EmbyProvider) ListItems(libraryID string) ([]MediaItem, error) {
	return p.listItemsWithFilter(libraryID, "")
}

func (p *EmbyProvider) ListItemsSince(libraryID string, since time.Time) ([]MediaItem, error) {
	filter := "&MinDateCreated=" + since.UTC().Format("2006-01-02T15:04:05.0000000Z")
	return p.listItemsWithFilter(libraryID, filter)
}

func (p *EmbyProvider) listItemsWithFilter(libraryID string, extraFilter string) ([]MediaItem, error) {
	var allItems []MediaItem
	startIndex := 0
	limit := 100

	for {
		url := fmt.Sprintf(
			"%s/emby/Items?ParentId=%s&Recursive=true&IncludeItemTypes=Movie,Episode&Fields=Path,MediaSources,SeriesName,ParentIndexNumber,IndexNumber,ProductionYear&StartIndex=%d&Limit=%d&api_key=%s%s",
			p.serverURL, libraryID, startIndex, limit, p.apiKey, extraFilter,
		)

		resp, err := p.doGet(url)
		if err != nil {
			return nil, fmt.Errorf("failed to list items: %w", err)
		}

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			return nil, fmt.Errorf("list items returned status %d: %s", resp.StatusCode, string(body))
		}

		var itemsResp embyItemsResponse
		if err := json.NewDecoder(resp.Body).Decode(&itemsResp); err != nil {
			resp.Body.Close()
			return nil, fmt.Errorf("failed to decode items response: %w", err)
		}
		resp.Body.Close()

		for _, item := range itemsResp.Items {
			container := "mp4"
			if len(item.MediaSources) > 0 && item.MediaSources[0].Container != "" {
				container = item.MediaSources[0].Container
			}

			mediaURL := fmt.Sprintf("/emby/Videos/%s/original.%s", item.ID, container)

			allItems = append(allItems, MediaItem{
				ID:            item.ID,
				Name:          item.Name,
				Type:          item.Type,
				Path:          item.Path,
				Year:          item.ProductionYear,
				MediaURL:      mediaURL,
				SeriesName:    item.SeriesName,
				SeasonNumber:  item.ParentIndexNumber,
				EpisodeNumber: item.IndexNumber,
			})
		}

		startIndex += limit
		if startIndex >= itemsResp.TotalRecordCount {
			break
		}
	}

	return allItems, nil
}

// GetItemDetails fetches full metadata, subtitle info, and image info for an item.
// Uses /emby/Items?Ids={id} (query parameter) instead of /emby/Items/{id} (path parameter)
// to avoid issues with reverse proxies that intercept /emby/Items/{numeric_id} paths.
func (p *EmbyProvider) GetItemDetails(itemID string) (*MediaItem, error) {
	url := fmt.Sprintf(
		"%s/emby/Items?Ids=%s&Fields=Overview,People,Genres,Studios,Tags,MediaSources,ProviderIds,SortName,Taglines,DateCreated,PremiereDate,OfficialRating,CommunityRating&api_key=%s",
		p.serverURL, itemID, p.apiKey,
	)

	resp, err := p.doGet(url)
	if err != nil {
		return nil, fmt.Errorf("failed to get item details: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("get item details returned status %d: %s", resp.StatusCode, string(body))
	}

	// Response is {"Items": [...], "TotalRecordCount": N} when using Ids query parameter
	var wrapper struct {
		Items            []embyItemDetailResponse `json:"Items"`
		TotalRecordCount int                      `json:"TotalRecordCount"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&wrapper); err != nil {
		return nil, fmt.Errorf("failed to decode item details: %w", err)
	}

	if len(wrapper.Items) == 0 {
		return nil, fmt.Errorf("item %s not found", itemID)
	}

	detail := wrapper.Items[0]

	// Build MediaItem with full details
	container := "mp4"
	if len(detail.MediaSources) > 0 && detail.MediaSources[0].Container != "" {
		container = detail.MediaSources[0].Container
	}

	item := &MediaItem{
		ID:            detail.ID,
		Name:          detail.Name,
		Type:          detail.Type,
		Path:          detail.Path,
		Year:          detail.ProductionYear,
		MediaURL:      fmt.Sprintf("/emby/Videos/%s/original.%s", detail.ID, container),
		SeriesName:    detail.SeriesName,
		SeasonNumber:  detail.ParentIndexNumber,
		EpisodeNumber: detail.IndexNumber,
	}

	// Metadata
	tagline := ""
	if len(detail.Taglines) > 0 {
		tagline = detail.Taglines[0]
	}

	premiereDate := ""
	if detail.PremiereDate != "" {
		// Extract just the date part (YYYY-MM-DD)
		if len(detail.PremiereDate) >= 10 {
			premiereDate = detail.PremiereDate[:10]
		}
	}

	studios := make([]string, 0, len(detail.Studios))
	for _, s := range detail.Studios {
		studios = append(studios, s.Name)
	}

	people := make([]PersonInfo, 0, len(detail.People))
	for _, p := range detail.People {
		people = append(people, PersonInfo{
			Name: p.Name,
			Role: p.Role,
			Type: p.Type,
		})
	}

	item.Metadata = &ItemMetadata{
		Title:          detail.Name,
		OriginalTitle:  detail.OriginalTitle,
		SortTitle:      detail.SortName,
		Year:           detail.ProductionYear,
		PremiereDate:   premiereDate,
		Overview:       detail.Overview,
		Tagline:        tagline,
		Rating:         detail.CommunityRating,
		OfficialRating: detail.OfficialRating,
		Runtime:        int(detail.RunTimeTicks / 600000000), // ticks to minutes
		Genres:         detail.Genres,
		Studios:        studios,
		Tags:           detail.Tags,
		People:         people,
		IMDBID:         detail.ProviderIds.Imdb,
		TMDBID:         detail.ProviderIds.Tmdb,
		TVDBID:         detail.ProviderIds.Tvdb,
		SeriesName:     detail.SeriesName,
		SeasonNumber:   detail.ParentIndexNumber,
		EpisodeNumber:  detail.IndexNumber,
	}

	// External subtitles
	if len(detail.MediaSources) > 0 {
		ms := detail.MediaSources[0]
		for _, stream := range ms.MediaStreams {
			if stream.Type == "Subtitle" && stream.IsExternal {
				item.Subtitles = append(item.Subtitles, SubtitleInfo{
					Index:         stream.Index,
					Language:      stream.Language,
					DisplayTitle:  stream.DisplayTitle,
					Codec:         stream.Codec,
					IsExternal:    true,
					MediaSourceID: ms.ID,
				})
			}
		}
	}

	// Image URLs
	if detail.ImageTags.Primary != "" {
		item.PosterURL = fmt.Sprintf("/emby/Items/%s/Images/Primary", detail.ID)
	}
	if len(detail.BackdropImageTags) > 0 {
		item.FanartURL = fmt.Sprintf("/emby/Items/%s/Images/Backdrop", detail.ID)
	}

	return item, nil
}

// DownloadSubtitle downloads a subtitle file from the Emby server.
func (p *EmbyProvider) DownloadSubtitle(itemID, mediaSourceID string, subtitleIndex int, codec, outputPath string) error {
	ext := SubtitleExtension(codec)
	url := fmt.Sprintf(
		"%s/emby/Videos/%s/%s/Subtitles/%d/Stream.%s?api_key=%s",
		p.serverURL, itemID, mediaSourceID, subtitleIndex, ext, p.apiKey,
	)

	return p.downloadFile(url, outputPath)
}

// DownloadImage downloads an image from the Emby server.
func (p *EmbyProvider) DownloadImage(imageURL, outputPath string) error {
	url := fmt.Sprintf("%s%s?api_key=%s", p.serverURL, imageURL, p.apiKey)
	return p.downloadFile(url, outputPath)
}

// FetchURL fetches the content of a URL and returns it as bytes.
// Used for on-demand subtitle proxying.
func (p *EmbyProvider) FetchURL(url string) ([]byte, error) {
	resp, err := p.doGet(url)
	if err != nil {
		return nil, fmt.Errorf("fetch failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch returned status %d", resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	return data, nil
}

// downloadFile downloads a file from the given URL and saves it to outputPath.
func (p *EmbyProvider) downloadFile(url, outputPath string) error {
	// Ensure directory exists
	if err := os.MkdirAll(filepath.Dir(outputPath), 0755); err != nil {
		return fmt.Errorf("failed to create directory: %w", err)
	}

	resp, err := p.doGet(url)
	if err != nil {
		return fmt.Errorf("download failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download returned status %d", resp.StatusCode)
	}

	file, err := os.Create(outputPath)
	if err != nil {
		return fmt.Errorf("failed to create file %s: %w", outputPath, err)
	}
	defer file.Close()

	if _, err := io.Copy(file, resp.Body); err != nil {
		return fmt.Errorf("failed to write file: %w", err)
	}

	return nil
}

// BuildRelativePath returns the relative path (without extension) for a media item,
// following Emby naming conventions.
// For movies:   电影/{Name} ({Year})/{Name} ({Year})
// For episodes: 剧集/{SeriesName}/Season {XX}/{SeriesName} S{XX}E{XX} - {EpisodeName}
func BuildRelativePath(item MediaItem) string {
	safeName := sanitizeFilename(item.Name)

	if item.Type == "Episode" && item.SeriesName != "" {
		seriesDir := sanitizeFilename(item.SeriesName)
		seasonDir := fmt.Sprintf("Season %02d", item.SeasonNumber)
		episodeFile := fmt.Sprintf("%s S%02dE%02d", seriesDir, item.SeasonNumber, item.EpisodeNumber)
		return filepath.Join("剧集", seriesDir, seasonDir, episodeFile)
	}

	// Movie: put in its own subfolder with year
	movieDir := safeName
	movieFile := safeName
	if item.Year > 0 {
		movieDir = fmt.Sprintf("%s (%d)", safeName, item.Year)
		movieFile = fmt.Sprintf("%s (%d)", safeName, item.Year)
	}
	return filepath.Join("电影", movieDir, movieFile)
}

func (p *EmbyProvider) GenerateSTRM(items []MediaItem, proxyBaseURL string, outputDir string, urlHashID string, mode string) error {
	proxyBase := strings.TrimRight(proxyBaseURL, "/")

	for _, item := range items {
		relPath := BuildRelativePath(item)
		strmPath := filepath.Join(outputDir, relPath+".strm")

		dir := filepath.Dir(strmPath)
		if err := os.MkdirAll(dir, 0755); err != nil {
			return fmt.Errorf("failed to create directory %s: %w", dir, err)
		}

		resourceID := item.ResourceID()
		var content string

		switch mode {
		case "proxy":
			// Proxy mode: proxy server streams the content itself (zero-copy reverse proxy)
			// URL format: {proxyBase}/p/{resourceID}/stream
			content = fmt.Sprintf("%s/p/%s/stream\n", proxyBase, resourceID)
		default:
			// 302 mode (default): proxy 302 redirects to source Emby server
			// URL format: {proxyBase}/{hashID}/resource/{resourceID}/stream
			if urlHashID != "" {
				content = fmt.Sprintf("%s/%s/resource/%s/stream\n", proxyBase, urlHashID, resourceID)
			} else {
				content = fmt.Sprintf("%s/resource/%s/stream\n", proxyBase, resourceID)
			}
		}

		if err := os.WriteFile(strmPath, []byte(content), 0644); err != nil {
			return fmt.Errorf("failed to write strm file %s: %w", strmPath, err)
		}

		log.Printf("[STRMProvider] Generated (%s): %s", mode, strmPath)
	}

	return nil
}

// ExistingSTRMFiles scans the output directory and returns a set of strm relative paths (without extension).
// The keys are relative paths like "SeriesName/Season 01/S01E01 - Episode" or "MovieName".
func ExistingSTRMFiles(outputDir string) (map[string]bool, error) {
	result := make(map[string]bool)

	err := filepath.Walk(outputDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() && strings.HasSuffix(strings.ToLower(info.Name()), ".strm") {
			// Get relative path from outputDir, without the .strm extension
			relPath, relErr := filepath.Rel(outputDir, path)
			if relErr != nil {
				return relErr
			}
			relPath = strings.TrimSuffix(relPath, filepath.Ext(relPath))
			result[relPath] = true
		}
		return nil
	})

	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}

	return result, nil
}

// RemoveSTRMFile removes a .strm file by its relative path (without extension).
func RemoveSTRMFile(outputDir, relativePath string) error {
	path := filepath.Join(outputDir, relativePath+".strm")
	return os.Remove(path)
}

// sanitizeFilename removes characters that are not safe for filenames
// and truncates to avoid exceeding filesystem limits (255 bytes).
func sanitizeFilename(name string) string {
	// Remove control characters (ASCII 0-31) such as tab, newline, etc.
	var builder strings.Builder
	for _, r := range name {
		if r >= 32 {
			builder.WriteRune(r)
		}
	}
	cleaned := strings.TrimSpace(builder.String())

	replacer := strings.NewReplacer(
		"/", "_",
		"\\", "_",
		":", "_",
		"*", "_",
		"?", "_",
		"\"", "_",
		"<", "_",
		">", "_",
		"|", "_",
	)
	result := replacer.Replace(cleaned)

	// Truncate if the filename exceeds safe byte length.
	// Most filesystems (NTFS, ext4) limit filenames to 255 bytes.
	// Reserve 50 bytes for extension (.strm, subtitles, etc.) and safety margin.
	const maxBytes = 200
	if len(result) > maxBytes {
		runes := []rune(result)
		for len([]byte(string(runes))) > maxBytes {
			runes = runes[:len(runes)-1]
		}
		result = strings.TrimSpace(string(runes))
	}

	return result
}
