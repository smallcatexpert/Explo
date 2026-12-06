package downloader

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	cfg "explo/src/config"
	"explo/src/models"
	"explo/src/util"

	"golang.org/x/sync/singleflight"
)

type Lidarr struct {
	Headers     map[string]string
	DownloadDir string
	HttpClient  *util.HttpClient
	Cfg         cfg.Lidarr
	AlbumCache  map[string]*AlbumMetadata
	CacheMu     sync.RWMutex
	RootFolder  RootFolder
	moveMu      sync.Mutex
}

// Share in-flight requests between playlists using the same Lidarr server.
var lidarrRequests singleflight.Group

type AlbumMetadata struct {
	AlbumID 		 string
	ArtistID 		 string

	MainArtist       string
	Name             string
	ReleaseYear      int
	ReleaseGroupMBID string
	ArtistMBID 		 string
	Moved            bool

	Tracks  func()   []LidarrTrack
	Files map[int]AlbumFile
}

type AlbumFile struct {
	Path string
	Track LidarrTrack
}

type LidarrAlbum struct {
	ID             int    `json:"id"`
	Title          string `json:"title"`
	Disambiguation string `json:"disambiguation"`
	ArtistID       int    `json:"artistId"`
	ForeignAlbumID string `json:"foreignAlbumId"`
	Artist         LidarrAlbumArtist `json:"artist"`
	ReleaseDate    time.Time       	 `json:"releaseDate"`
	Releases       []LidarrReleases `json:"releases"`
}

type LidarrAlbumArtist struct {
	ForeignArtistID string `json:"foreignArtistId"`
	ArtistName      string `json:"artistName"`

}

type LidarrReleases struct {
	ID               int      `json:"id"`
	AlbumID          int      `json:"albumId"`
	ForeignReleaseID string   `json:"foreignReleaseId"`
	Title            string   `json:"title"`
	Status           string   `json:"status"`
	Duration         int      `json:"duration"`
	TrackCount       int      `json:"trackCount"`
	MediumCount      int      `json:"mediumCount"`
	Disambiguation   string   `json:"disambiguation"`
	Country          []string `json:"country"`
	Label            []string `json:"label"`
	Format           string   `json:"format"`
}

type LidarrTrack struct {
	ArtistID            int    `json:"artistId"`
	ForeignTrackID      string `json:"foreignTrackId"`
	ForeignRecordingID  string `json:"foreignRecordingId"`
	TrackFileID         int    `json:"trackFileId"`
	AlbumID             int    `json:"albumId"`
	Explicit            bool   `json:"explicit"`
	AbsoluteTrackNumber int    `json:"absoluteTrackNumber"`
	TrackNumber         string `json:"trackNumber"`
	Title               string `json:"title"`
	Duration            int    `json:"duration"` // In milliseconds
	MediumNumber        int    `json:"mediumNumber"`
	HasFile             bool   `json:"hasFile"`
	ID                  int    `json:"id"`
}

type LidarrQueue struct {
	TotalRecords int               `json:"totalRecords"`
	Records      []LidarrQueueItem `json:"records"`
}

type LidarrQueueItem struct {
	ArtistID                int         `json:"artistId"`
	AlbumID                 int         `json:"albumId"`
	Size                    int64       `json:"size"`
	Title                   string      `json:"title"`
	SizeLeft                int64       `json:"sizeleft"`
	TimeLeft                string      `json:"timeleft"` // duration string like "00:00:00"
	EstimatedCompletionTime time.Time   `json:"estimatedCompletionTime"`
	Added                   time.Time   `json:"added"`
	Status                  string      `json:"status"`
	TrackedDownloadState    string      `json:"trackedDownloadState"`
	ID                      int         `json:"id"`
	Album                   LidarrAlbum `json:"album"`
}

func (item LidarrQueueItem) failed() bool {
	switch strings.ToLower(item.TrackedDownloadState) {
	case "downloadfailed", "downloadfailedpending", "importfailed":
		return true
	}
	return strings.EqualFold(item.Status, "failed") || strings.EqualFold(item.Status, "errored")
}

type LidarrHistory struct {
	Page          int            `json:"page"`
	PageSize      int            `json:"pageSize"`
	SortKey       string         `json:"sortKey"`
	SortDirection string         `json:"sortDirection"`
	TotalRecords  int            `json:"totalRecords"`
	Records       []LidarrRecord `json:"records"`
}

type LidarrRecord struct {
	AlbumID             int         `json:"albumId"`
	ArtistID            int         `json:"artistId"`
	TrackID             int         `json:"trackId"`
	SourceTitle         string      `json:"sourceTitle"`
	QualityCutoffNotMet bool        `json:"qualityCutoffNotMet"`
	Data                Data        `json:"data"`
	Track               LidarrTrack `json:"track"`
	ID                  int         `json:"id"`
}

type Data struct {
	FileID         string `json:"fileId"`
	DroppedPath    string `json:"droppedPath"`
	ImportedPath   string `json:"importedPath"`
	DownloadClient string `json:"downloadClient"`
	ReleaseGroup   any    `json:"releaseGroup"`
	Size           string `json:"size"`
	IndexerFlags   string `json:"indexerFlags"`
}

type RootFolder struct {
	Name                     string `json:"name"`
	Path                     string `json:"path"`
	DefaultMetadataProfileId int    `json:"defaultMetadataProfileId"`
	DefaultQualityProfileId  int    `json:"defaultQualityProfileId"`
}

type AddOptions struct {
	SearchForNewAlbum bool `json:"searchForNewAlbum"`
}

type lidarrCommand struct {
	Name   string       `json:"name"`
	Body   CommandsBody `json:"body"`
	Status string       `json:"status"`
	ID     int          `json:"id"`
}

type CommandsBody struct {
	AlbumIds []int `json:"albumIds"`
}

func NewLidarr(cfg cfg.Lidarr, downloadDir string) *Lidarr { // init downloader cfg for lidarr
	return &Lidarr{
		Cfg:         cfg,
		HttpClient:  util.NewHttp(util.HttpClientConfig{Timeout: cfg.Timeout}),
		DownloadDir: downloadDir,
		AlbumCache: make(map[string]*AlbumMetadata),
	}
}

func (c *Lidarr) AddHeader() {
	if c.Headers == nil {
		c.Headers = make(map[string]string)
	}
	c.Headers["X-API-Key"] = c.Cfg.APIKey
}

func (c *Lidarr) GetConf() (MonitorConfig, error) {
	return MonitorConfig{
		CheckInterval:   time.Duration(c.Cfg.MonitorConfig.Interval) * time.Minute,
		StallDuration: time.Duration(c.Cfg.MonitorConfig.StallDuration) * time.Minute,
		MaxDuration:     time.Duration(c.Cfg.MonitorConfig.MaxDuration) * time.Minute,
		MigrateDownload: c.Cfg.MigrateDL,
		ToDir:           c.DownloadDir,
		FromDir:         c.Cfg.LidarrDir,
		Service:         "Lidarr",
	}, nil
}

func (c *Lidarr) QueryTrack(track *models.Track) error {
	slog.Info("initiating search", "track", fmt.Sprintf("%s - %s", track.Title, track.Artist))

	if !c.populateFromCache(track) {
		if track.MusicBrainzReleaseGroupID == "" && track.AlbumID == "" {
			if err := c.getReleaseGroupId(track); err != nil {
				return fmt.Errorf("failed to get release group id for %s - %s: %w", track.Title, track.Artist, err)
			}
		}
		if track.AlbumID == "" {
			album, err := c.libraryAlbum(track.MusicBrainzReleaseGroupID)
			if err != nil || album.ID == 0 {
				return err
			}
			setLidarrAlbum(track, album)
		}
		c.cacheAlbum(track)
	}
	return c.findTrackID(track)
}

func (c *Lidarr) libraryAlbum(releaseGroupID string) (LidarrAlbum, error) {
	queryURL := c.Cfg.URL + "/api/v1/album?foreignAlbumId=" + url.QueryEscape(strings.ToLower(releaseGroupID))
	body, err := c.HttpClient.MakeRequest("GET", queryURL, nil, c.Headers)
	if err != nil {
		return LidarrAlbum{}, fmt.Errorf("failed to check library for album: %w", err)
	}
	var albums []LidarrAlbum
	if err := util.ParseResp(body, &albums); err != nil {
		return LidarrAlbum{}, err
	}
	if len(albums) == 0 {
		return LidarrAlbum{}, nil
	}
	return albums[0], nil
}

func setLidarrAlbum(track *models.Track, album LidarrAlbum) {
	track.AlbumID = strconv.Itoa(album.ID)
	track.MainArtistID = strconv.Itoa(album.ArtistID)
	track.OriginalYear = album.ReleaseDate.Year()
	if album.ForeignAlbumID != "" {
		track.MusicBrainzReleaseGroupID = album.ForeignAlbumID
	}
	if album.Artist.ForeignArtistID != "" {
		track.MusicBrainzArtistID = album.Artist.ForeignArtistID
	}
}

func (c *Lidarr) GetTrack(track *models.Track) error {
	return c.getTrack(track, nil)
}

func (c *Lidarr) playlistTrackGetter() func(*models.Track) error {
	// Share successful requests for this playlist. Later runs can retry.
	var searched sync.Map
	return func(track *models.Track) error {
		return c.getTrack(track, &searched)
	}
}

func (c *Lidarr) getTrack(track *models.Track, searched *sync.Map) error {
	if track.Present {
		return nil
	}
	c.populateFromCache(track)

	if track.AlbumID == "" {
		if track.MusicBrainzReleaseGroupID == "" {
			if err := c.getReleaseGroupId(track); err != nil {
				return err
			}
		}
		releaseGroupID := strings.ToLower(track.MusicBrainzReleaseGroupID)
		album, err, _ := lidarrRequests.Do(c.Cfg.URL+"/album/"+releaseGroupID, func() (any, error) {
			// Another track or playlist may have added the album since QueryTrack.
			album, err := c.libraryAlbum(releaseGroupID)
			if err != nil || album.ID != 0 {
				return album, err
			}
			if track.MusicBrainzArtistID == "" {
				if err := c.getReleaseGroupId(track); err != nil {
					return LidarrAlbum{}, err
				}
			}
			album, err = c.addNewAlbum(track)
			if err != nil {
				// Lidarr may reject an add when another process has already added it.
				if existing, lookupErr := c.libraryAlbum(releaseGroupID); lookupErr == nil && existing.ID != 0 {
					return existing, nil
				}
			}
			return album, err
		})
		if err != nil {
			return fmt.Errorf("failed to add album: %w", err)
		}
		setLidarrAlbum(track, album.(LidarrAlbum))
	}
	albumID, err := strconv.Atoi(track.AlbumID)
	if err != nil || albumID <= 0 {
		return fmt.Errorf("invalid lidarr album ID %q", track.AlbumID)
	}
	track.AlbumID = strconv.Itoa(albumID)
	album := c.cacheAlbum(track)

	// Lidarr refreshes an album's track metadata asynchronously after adding it.
	if len(album.Tracks()) == 0 {
		return fmt.Errorf("no tracks loaded for Lidarr album %d", albumID)
	}
	matchErr := c.findTrackID(track)
	if track.Present {
		return nil
	}

	search := func() error {
		_, err, _ := lidarrRequests.Do(c.Cfg.URL+"/search/"+track.AlbumID, func() (any, error) {
			return nil, c.requestAlbumSearch(albumID, track.MusicBrainzReleaseGroupID)
		})
		return err
	}
	if searched == nil {
		err = search()
	} else {
		request := &albumSearch{run: sync.OnceValue(search)}
		actual, _ := searched.LoadOrStore(albumID, request)
		err = actual.(*albumSearch).run()
		if err != nil {
			searched.CompareAndDelete(albumID, actual)
		}
	}
	if err != nil {
		return fmt.Errorf("album search failed: %w", err)
	}

	track.File = track.CleanTitle
	return matchErr
}

type albumSearch struct {
	run func() error
}

func (c *Lidarr) addNewAlbum(track *models.Track) (LidarrAlbum, error) {
	payload := map[string]any{
		"foreignAlbumId": strings.ToLower(track.MusicBrainzReleaseGroupID),
		"monitored":      true,
		"anyReleaseOk":   true,
		"artist": map[string]any{
			"qualityProfileId":  c.RootFolder.DefaultQualityProfileId,
			"metadataProfileId": c.RootFolder.DefaultMetadataProfileId,
			"foreignArtistId":   track.MusicBrainzArtistID,
			"rootFolderPath":    c.RootFolder.Path,
		},
		"addOptions": AddOptions{SearchForNewAlbum: false},
	}
	payloadBody, err := json.Marshal(payload)
	if err != nil {
		return LidarrAlbum{}, err
	}
	body, err := c.HttpClient.MakeRequest("POST", c.Cfg.URL+"/api/v1/album", bytes.NewReader(payloadBody), c.Headers)
	if err != nil {
		return LidarrAlbum{}, err
	}
	var album LidarrAlbum
	err = util.ParseResp(body, &album)
	return album, err
}

func (c *Lidarr) requestAlbumSearch(albumID int, releaseGroupID string) error {
	body, err := c.HttpClient.MakeRequest("GET", c.Cfg.URL+"/api/v1/command", nil, c.Headers)
	if err != nil {
		return err
	}
	var commands []lidarrCommand
	if err := util.ParseResp(body, &commands); err != nil {
		return err
	}

	queues, err := c.getQueue()
	if err != nil {
		return err
	}
	for _, queue := range queues {
		for _, record := range queue.Records {
			if record.failed() {
				continue
			}
			if record.AlbumID == albumID || (releaseGroupID != "" && strings.EqualFold(record.Album.ForeignAlbumID, releaseGroupID)) {
				return nil
			}
		}
	}
	for _, command := range commands {
		if command.Name == "AlbumSearch" && slices.Contains(command.Body.AlbumIds, albumID) {
			switch command.Status {
			case "queued", "started", "running":
				return c.searchStatus(command.ID)
			}
		}
	}

	commandID, err := c.triggerAlbumSearch(albumID)
	if err != nil {
		return err
	}
	return c.searchStatus(commandID)
}

func (c *Lidarr) triggerAlbumSearch(albumID int) (int, error) {
	payload := map[string]any{
		"name":     "AlbumSearch",
		"albumIds": []int{albumID},
	}
	payloadBody, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	body, err := c.HttpClient.MakeRequest("POST", c.Cfg.URL+"/api/v1/command", bytes.NewReader(payloadBody), c.Headers)
	if err != nil {
		return 0, err
	}
	var command lidarrCommand
	err = util.ParseResp(body, &command)
	return command.ID, err
}

func (c *Lidarr) getAlbumTracks(albumID string, artistID string) []LidarrTrack {
	queryURL := fmt.Sprintf("%s/api/v1/track?albumId=%s&artistId=%s", c.Cfg.URL, albumID, artistID)
	for attempt := 1; attempt <= c.Cfg.Retry; attempt++ {
		body, err := c.HttpClient.MakeRequest("GET", queryURL, nil, c.Headers)
		if err == nil {
			var tracks []LidarrTrack
			if err = util.ParseResp(body, &tracks); err == nil && len(tracks) != 0 {
				return tracks
			} else if len(tracks) == 0 {
				err = fmt.Errorf("no tracks loaded after retries")
			}
		}
		slog.Debug("no album tracks loaded", "albumID", albumID, "artistID", artistID, "attempt", attempt, "maxAttempts", c.Cfg.Retry)
		if attempt == c.Cfg.Retry {
			slog.Error("failed loading album tracks", "albumID", albumID, "artistID", artistID, "err", err)
		}
		if attempt < c.Cfg.Retry {
			time.Sleep(time.Second * 15)
		}
	}
	return nil
}

func (c *Lidarr) albumTracks(albumID, artistID string) func() []LidarrTrack {
	var mu sync.Mutex
	var tracks []LidarrTrack
	return func() []LidarrTrack {
		mu.Lock()
		defer mu.Unlock()
		if len(tracks) == 0 {
			tracks = c.getAlbumTracks(albumID, artistID)
		}
		return tracks
	}
}

func (c *Lidarr) findTrackID(track *models.Track) error {
	c.CacheMu.RLock()
	a := c.cachedAlbum(track)
	c.CacheMu.RUnlock()

	if a == nil {
		return fmt.Errorf("album not cached")
	}

	alnumTrackTitle := util.AlnumOnly(track.CleanTitle)
	for _, t := range a.Tracks() {
		mbIDMatch := (track.MusicBrainzReleaseTrackID != "" && track.MusicBrainzReleaseTrackID == t.ForeignTrackID) ||
			(track.MusicBrainzTrackID != "" && track.MusicBrainzTrackID == t.ForeignRecordingID)
		alnumLidarrTitle := util.AlnumOnly(t.Title)
		titleMatch := util.ContainsFold(alnumLidarrTitle, alnumTrackTitle)

		if mbIDMatch || titleMatch {
			if t.HasFile {
				track.Present = true
				slog.Info("track already present in Lidarr", "track", track.CleanTitle, "album", track.Album, "artist", track.MainArtist)
			}
			track.MusicBrainzTrackID = t.ForeignRecordingID
			track.MusicBrainzReleaseTrackID = t.ForeignTrackID

			track.ID = strconv.Itoa(t.ID)
			return nil
		}
	}
	return fmt.Errorf("could not find track '%s' from Album: %s", track.CleanTitle, track.Album)
}

// Wait for the specific command so an older search cannot mask its result.
func (c *Lidarr) searchStatus(commandID int) error {
	if commandID <= 0 {
		return fmt.Errorf("invalid Lidarr command ID %d", commandID)
	}
	req := fmt.Sprintf("%s/api/v1/command/%d", c.Cfg.URL, commandID)
	for attempt := 1; attempt <= c.Cfg.Retry; attempt++ {
		body, err := c.HttpClient.MakeRequest("GET", req, nil, c.Headers)
		if err != nil {
			return err
		}
		var command lidarrCommand
		if err := util.ParseResp(body, &command); err != nil {
			return err
		}
		switch command.Status {
		case "completed":
			return nil
		case "failed", "aborted", "cancelled", "orphaned":
			return fmt.Errorf("index search %s, skipping command %d", command.Status, commandID)
		}
		if attempt < c.Cfg.Retry {
			slog.Debug("waiting for Lidarr album search", "commandID", commandID, "attempt", attempt, "maxAttempts", c.Cfg.Retry)
			time.Sleep(15 * time.Second)
		}
	}
	return fmt.Errorf("search wasn't completed after %d retries, skipping command %d", c.Cfg.Retry, commandID)
}

const invalidAlbumID = "invalid"
func (c *Lidarr) GetDownloadStatus(tracks []*models.Track) (map[string]FileStatus, error) {

	albums := make(map[string][]*models.Track)

	for _, track := range tracks {
		if track.ID == "" && track.AlbumID != invalidAlbumID {
			// check the track cache for potentially missed tracks
			if err := c.findTrackID(track); err != nil {
				track.AlbumID = invalidAlbumID
			}
		}
		if track.ID == "" || track.AlbumID == "" || track.AlbumID == invalidAlbumID || track.Present {
			continue
		}
		albums[track.AlbumID] = append(albums[track.AlbumID], track)
	}
	statuses := make(map[string]FileStatus)
	queues, err := c.getQueue()
	if err != nil {
		slog.Warn("[lidarr] failed to check queue", "err", err)
	}

	queueMap := make(map[int]LidarrQueueItem)
	queueByReleaseGroup := make(map[string]LidarrQueueItem)
	for _, queue := range queues {
		for _, record := range queue.Records {
			if record.AlbumID != 0 {
				queueMap[record.AlbumID] = record
			}
			if record.Album.ForeignAlbumID != "" {
				queueByReleaseGroup[strings.ToLower(record.Album.ForeignAlbumID)] = record
			}
		}
	}

	// check for completed downloads and build map of tracks that might be in queue
	for albumID, albumTracks := range albums {

		history, err := c.getHistory(albumID)
		if err != nil {
			slog.Warn("[lidarr] failed to check download history", "err", err)
		}

		c.CacheMu.RLock()
		cache := c.cachedAlbum(albumTracks[0])
		c.CacheMu.RUnlock()
		for _, r := range history.Records {
			if r.Data.ImportedPath == "" {
				continue
			}
			historyTrackID := strconv.Itoa(r.TrackID)

			if cache != nil {
				c.CacheMu.Lock()
				cache.Files[r.TrackID] = AlbumFile{Path: r.Data.ImportedPath, Track: r.Track}
				c.CacheMu.Unlock()
			}

			for _, track := range albumTracks {
				if _, exists := statuses[track.ID]; exists {
					continue
				}

				trackIDMatch := track.ID == historyTrackID

				mbIDMatch :=
					(track.MusicBrainzTrackID != "" &&
						track.MusicBrainzTrackID == r.Track.ForeignRecordingID) ||
						(track.MusicBrainzReleaseTrackID != "" &&
							track.MusicBrainzReleaseTrackID == r.Track.ForeignTrackID)

				if trackIDMatch || mbIDMatch {
					statuses[track.ID] = FileStatus{
						ID:               track.ID,
						Filename:         r.Data.ImportedPath,
						State:            "Succeeded",
						BytesTransferred: 1,
						BytesRemaining:   0,
						PercentComplete:  100,
						QueueID:          "",
					}
				}
			}
		}

		id, _ := strconv.Atoi(albumID)
		record, ok := queueMap[id]
		if !ok {
			record, ok = queueByReleaseGroup[strings.ToLower(albumTracks[0].MusicBrainzReleaseGroupID)]
		}
		if !ok {
			continue
		}
		for _, track := range albumTracks {
			if _, e := statuses[track.ID]; e {
				continue
			}
			// assign all tracks in an album the same state
			statuses[track.ID] = FileStatus{
				ID:               track.ID,
				State:            record.Status,
				BytesRemaining:   int(record.SizeLeft),
				BytesTransferred: int(record.Size - record.SizeLeft),
				PercentComplete:  percent(record.Size, record.SizeLeft),
				QueueID:          strconv.Itoa(record.ID),
			}
		}
	}
	return statuses, nil
}

func (c *Lidarr) getQueue() ([]LidarrQueue, error) {

	var totalPages = 1
	pageSize := 50
	var queues []LidarrQueue
	for page := 1; page <= totalPages; page++ {
		req := fmt.Sprintf("/api/v1/queue?pageSize=%d&page=%d&includeAlbum=true", pageSize, page)

		body, err := c.HttpClient.MakeRequest("GET", c.Cfg.URL+req, nil, c.Headers)
		if err != nil {
			return nil, err
		}

		var queue LidarrQueue
		if err := util.ParseResp(body, &queue); err != nil {
			return nil, err
		}
		queues = append(queues, queue)
		if page == 1 {
			totalPages = (queue.TotalRecords + pageSize - 1) / pageSize
		}
	}
	return queues, nil
}

// Queries Lidarr history for specified album
func (c *Lidarr) getHistory(albumID string) (LidarrHistory, error) {

	req := fmt.Sprintf("/api/v1/history?albumId=%s&includeTrack=true&pageSize=1111", albumID)
	body, err := c.HttpClient.MakeRequest("GET", c.Cfg.URL+req, nil, c.Headers)
	if err != nil {
		return LidarrHistory{}, err
	}
	var history LidarrHistory
	if err := util.ParseResp(body, &history); err != nil {
		return LidarrHistory{}, err
	}

	return history, nil
}

func (c *Lidarr) getRootDirectory() error {
	// Get the defaults from the root dir
	queryURL := fmt.Sprintf("%s/api/v1/rootfolder", c.Cfg.URL)
	body, err := c.HttpClient.MakeRequest("GET", queryURL, nil, c.Headers)
	if err != nil {
		return fmt.Errorf("failed to lookup root folder: %w", err)
	}

	var rootFolders []RootFolder
	if err = util.ParseResp(body, &rootFolders); err != nil {
		return fmt.Errorf("failed to unmarshal query root folder: %w", err)
	}

	if len(rootFolders) == 0 {
		return fmt.Errorf("no root folders found in Lidarr")
	}
	for _, folder := range rootFolders {
		if folder.Name == c.Cfg.RootFolder {
			c.RootFolder = folder
			return nil
		}
	}

	slog.Warn("specified root folder not found, please create one in Lidarr or point explo to a correct folder, falling back to first available folder", "expectedRootFolder", c.Cfg.RootFolder)
	c.RootFolder = rootFolders[0]

	return nil
}

func (c *Lidarr) getReleaseGroupId(track *models.Track) error {
	if track.MusicBrainzReleaseGroupID != "" && track.MusicBrainzArtistID != "" {
		return nil
	}

	escQuery := url.PathEscape(fmt.Sprintf("%s - %s", track.Album, track.MainArtist))
	queryURL := fmt.Sprintf("%s/api/v1/album/lookup?term=%s", c.Cfg.URL, escQuery)

	body, err := c.HttpClient.MakeRequest("GET", queryURL, nil, c.Headers)
	if err != nil {
		return fmt.Errorf("failed to lookup album: %w", err)
	}

	var albums []LidarrAlbum
	if err = util.ParseResp(body, &albums); err != nil {
		return fmt.Errorf("failed to unmarshal lookup response: %w", err)
	}

	if track.MusicBrainzReleaseGroupID != "" {
		albums = slices.DeleteFunc(albums, func(album LidarrAlbum) bool {
			return !strings.EqualFold(album.ForeignAlbumID, track.MusicBrainzReleaseGroupID)
		})
	}
	releaseMBID, artistMBID := c.filterAlbumSearch(track.Album, track.MainArtist, albums)
	if releaseMBID == "" || artistMBID == "" {
		return fmt.Errorf("could not find album for track: %s - %s", track.Title, track.MainArtist)
	}

	track.MusicBrainzReleaseGroupID = releaseMBID
	track.MusicBrainzArtistID = artistMBID
	return nil
}

func (c *Lidarr) filterAlbumSearch(albumName, mainArtist string, albums []LidarrAlbum) (string, string) {
	cleanAlbum := util.AlnumOnly(albumName)
	cleanArtist := util.AlnumOnly(mainArtist)

	bestScore := -1
	var bestAlbum *LidarrAlbum
	for i := range albums {
		album := &albums[i]

		cleanAlbumTitle := util.AlnumOnly(album.Title)
		cleanArtistName := util.AlnumOnly(album.Artist.ArtistName)
		albumMatch := util.ContainsFold(cleanAlbumTitle, cleanAlbum) || util.ContainsFold(cleanAlbum, cleanAlbumTitle)
		artistMatch := util.ContainsFold(cleanArtistName, cleanArtist) || util.ContainsFold(cleanArtist, cleanArtistName)

		if !albumMatch || !artistMatch {
			continue
		}
		albumScore := 0
		for _, release := range album.Releases {
			score := 0
			if release.Format == "Digital Media" {
				score++
			}
			if slices.Contains(release.Country, "[Worldwide]") {
				score++
			}
			if strings.EqualFold(release.Status, "official") {
				score++
			}

			if score > albumScore { 
				
				albumScore = score
			}
		}
		if albumScore > bestScore {
			bestScore = albumScore
			bestAlbum = album
		}

	}

	if bestAlbum != nil {
		return bestAlbum.ForeignAlbumID, bestAlbum.Artist.ForeignArtistID
	}
	return "", ""
}

func percent(total, remaining int64) float64 {
	if total == 0 {
		return 0
	}
	return float64(total-remaining) / float64(total) * 100
}

func (c *Lidarr) deleteDownload(ID string) error {
	reqParams := fmt.Sprintf("/api/v1/queue/%s", ID)

	time.Sleep(1 * time.Second)
	if _, err := c.HttpClient.MakeRequest("DELETE", c.Cfg.URL+reqParams+"?removeFromClient=true", nil, c.Headers); err != nil {
		return fmt.Errorf("hard delete failed: %w", err)
	}
	return nil
}

func (c *Lidarr) Cleanup(track models.Track, queueID string) error {
	if track.Present { // dont clear downloaded files from download client
		return nil
	}
	if err := c.deleteDownload(queueID); err != nil {
		slog.Info("[lidarr] failed to delete download", "err", err)
	}
	return nil
}

// cachedAlbum requires CacheMu to be held.
func (c *Lidarr) cachedAlbum(track *models.Track) *AlbumMetadata {
	if track.AlbumID != "" {
		if album := c.AlbumCache["id:"+track.AlbumID]; album != nil {
			return album
		}
	}
	if track.MusicBrainzReleaseGroupID != "" {
		album := c.AlbumCache["mbid:"+strings.ToLower(track.MusicBrainzReleaseGroupID)]
		if album != nil && (track.AlbumID == "" || album.AlbumID == track.AlbumID) {
			return album
		}
	}
	if track.AlbumID == "" && track.MusicBrainzReleaseGroupID == "" {
		return c.AlbumCache["name:"+track.MainArtist+"|"+track.Album]
	}
	return nil
}

func (c *Lidarr) cacheAlbum(track *models.Track) *AlbumMetadata {
	c.CacheMu.Lock()
	defer c.CacheMu.Unlock()

	albumID, artistID := track.AlbumID, track.MainArtistID
	album := c.AlbumCache["id:"+albumID]
	if album == nil {
		album = &AlbumMetadata{
			ReleaseGroupMBID: track.MusicBrainzReleaseGroupID,
			ArtistMBID:       track.MusicBrainzArtistID,
			Name:             track.Album,
			MainArtist:       track.MainArtist,
			AlbumID:          albumID,
			ArtistID:         artistID,
			ReleaseYear:      track.OriginalYear,
			Tracks:           c.albumTracks(albumID, artistID),
			Files:            make(map[int]AlbumFile),
		}
		c.AlbumCache["id:"+albumID] = album
	}
	if track.MusicBrainzReleaseGroupID != "" {
		c.AlbumCache["mbid:"+strings.ToLower(track.MusicBrainzReleaseGroupID)] = album
	}
	c.AlbumCache["name:"+track.MainArtist+"|"+track.Album] = album
	return album
}

func (c *Lidarr) populateFromCache(track *models.Track) bool {
	c.CacheMu.RLock()
	album := c.cachedAlbum(track)
	c.CacheMu.RUnlock()
	if album == nil {
		return false
	}

	if track.MusicBrainzReleaseGroupID == "" {
		track.MusicBrainzReleaseGroupID = album.ReleaseGroupMBID
	}
	if track.MusicBrainzArtistID == "" {
		track.MusicBrainzArtistID = album.ArtistMBID
	}
	track.AlbumID = album.AlbumID
	track.MainArtistID = album.ArtistID
	track.OriginalYear = album.ReleaseYear
	return true
}

func (c *Lidarr) MoveDownload(srcDir, destDir, albumPath string, track *models.Track) error {

	c.moveMu.Lock()
	defer c.moveMu.Unlock()

	c.CacheMu.RLock()
	album := c.cachedAlbum(track)
	if album == nil {
		c.CacheMu.RUnlock()
		return fmt.Errorf("album not cached")
	}
	if album.Moved {
		c.CacheMu.RUnlock()
		return nil
	}

	albumFiles := maps.Clone(album.Files)
	albumMeta := *album
	c.CacheMu.RUnlock()
	if len(albumFiles) == 0 {
		return fmt.Errorf("no downloaded files found for album")
	}

	slog.Info("moving album", "artist", track.MainArtist, "album", track.Album, "id", track.AlbumID)
	var srcFile string
	for _, file := range albumFiles {
		relPath, err := filepath.Rel(c.RootFolder.Path, file.Path)
		if err != nil || relPath == ".." || strings.HasPrefix(relPath, ".."+string(os.PathSeparator)) {
			slog.Warn("track path does not belong to Lidarr RootFolder, skipping", "trackPath", file.Path, "rootFolder", c.RootFolder.Path)
			continue
		}

		srcFile = filepath.Join(srcDir, relPath)

		albumTrack := c.addMetadatafromCache(albumMeta, file)

		if err := moveTrack(srcFile, destDir, &albumTrack, c.Cfg.PathTemplate, c.Cfg.KeepPermissions); err != nil {
			return fmt.Errorf("failed to move track: %w", err)
		}
	}
	c.CacheMu.Lock()
	album.Moved = true
	c.CacheMu.Unlock()

	return nil
}

// Add metadata to album tracks from cache to use in path templating
func (c *Lidarr) addMetadatafromCache(album AlbumMetadata, file AlbumFile) models.Track {

	return models.Track {
		CleanTitle: file.Track.Title,
		Album: album.Name,
		MainArtist: album.MainArtist,
		OriginalYear: album.ReleaseYear,
		TrackNumber: file.Track.AbsoluteTrackNumber,
		DiscNumber: file.Track.MediumNumber,
		File: filepath.Base(file.Path),
	}
}