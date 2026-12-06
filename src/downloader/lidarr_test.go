package downloader

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	cfg "explo/src/config"
	"explo/src/models"
)

const testReleaseGroup = "147cf9cb-46c1-4f62-a7fa-006cae97e19b"

var testAlbum = LidarrAlbum{ID: 42, ArtistID: 7, ForeignAlbumID: testReleaseGroup}
var testTracks = []LidarrTrack{{ID: 101, AlbumID: 42, Title: "First"}, {ID: 102, AlbumID: 42, Title: "Second"}}

func lidarrTestTrack(title string) *models.Track {
	return &models.Track{
		Title: title, CleanTitle: title, Album: "The Album", MainArtist: "The Artist",
		MusicBrainzReleaseGroupID: testReleaseGroup, MusicBrainzArtistID: "artist-mbid",
	}
}

func writeLidarrJSON(t *testing.T, w http.ResponseWriter, value any) {
	t.Helper()
	if err := json.NewEncoder(w).Encode(value); err != nil {
		t.Error(err)
	}
}

func TestLidarrAlbumSearch(t *testing.T) {
	cases := []struct {
		name       string
		queue      []LidarrQueueItem
		secondPage bool
		commands   []lidarrCommand
		newStatus  string
		wantPosts  int32
		wantErr    bool
	}{
		{name: "queue by Lidarr ID", queue: []LidarrQueueItem{{AlbumID: 42, Status: "downloading"}}},
		{name: "queue by release group on a later page", queue: []LidarrQueueItem{{Album: testAlbum, Status: "queued"}}, secondPage: true},
		{name: "queued search", commands: []lidarrCommand{{ID: 8, Name: "AlbumSearch", Body: CommandsBody{AlbumIds: []int{31, 42}}, Status: "queued"}}},
		{name: "running search", commands: []lidarrCommand{{ID: 8, Name: "AlbumSearch", Body: CommandsBody{AlbumIds: []int{42}}, Status: "started"}}},
		{name: "failed download can retry", queue: []LidarrQueueItem{{AlbumID: 42, Status: "failed"}}, wantPosts: 1},
		{name: "failed import can retry", queue: []LidarrQueueItem{{AlbumID: 42, Status: "completed", TrackedDownloadState: "importFailed"}}, wantPosts: 1},
		{name: "failed search can retry", commands: []lidarrCommand{{ID: 8, Name: "AlbumSearch", Body: CommandsBody{AlbumIds: []int{42}}, Status: "failed"}}, wantPosts: 1},
		{name: "older success cannot mask new failure", commands: []lidarrCommand{{ID: 8, Name: "AlbumSearch", Body: CommandsBody{AlbumIds: []int{42}}, Status: "completed"}}, newStatus: "failed", wantPosts: 1, wantErr: true},
		{name: "another album's active search", commands: []lidarrCommand{{ID: 8, Name: "AlbumSearch", Body: CommandsBody{AlbumIds: []int{31}}, Status: "started"}}, wantPosts: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "GET /api/v1/album":
					writeLidarrJSON(t, w, []LidarrAlbum{testAlbum})
				case "GET /api/v1/track":
					writeLidarrJSON(t, w, testTracks)
				case "GET /api/v1/queue":
					if tc.secondPage && r.URL.Query().Get("page") == "1" {
						writeLidarrJSON(t, w, LidarrQueue{TotalRecords: 51})
						return
					}
					writeLidarrJSON(t, w, LidarrQueue{Records: tc.queue})
				case "GET /api/v1/command":
					writeLidarrJSON(t, w, tc.commands)
				case "POST /api/v1/command":
					posts.Add(1)
					writeLidarrJSON(t, w, lidarrCommand{ID: 9})
				case "GET /api/v1/command/8":
					writeLidarrJSON(t, w, lidarrCommand{ID: 8, Status: "completed"})
				case "GET /api/v1/command/9":
					status := tc.newStatus
					if status == "" {
						status = "completed"
					}
					writeLidarrJSON(t, w, lidarrCommand{ID: 9, Status: status})
				default:
					t.Errorf("unexpected Lidarr request %s %s", r.Method, r.URL)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			lidarr := NewLidarr(cfg.Lidarr{URL: server.URL, Retry: 1}, "")
			track := lidarrTestTrack("First")
			if err := lidarr.QueryTrack(track); err != nil {
				t.Fatal(err)
			}
			if err := lidarr.GetTrack(track); (err != nil) != tc.wantErr {
				t.Fatalf("GetTrack error = %v, want error %v", err, tc.wantErr)
			}
			if track.ID != "101" || track.AlbumID != "42" {
				t.Fatalf("track IDs = %q, %q", track.ID, track.AlbumID)
			}
			if got := posts.Load(); got != tc.wantPosts {
				t.Fatalf("AlbumSearch posts = %d, want %d", got, tc.wantPosts)
			}
		})
	}
}

func TestLidarrPlaylistSearchCanRetry(t *testing.T) {
	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v1/track":
			writeLidarrJSON(t, w, testTracks)
		case "GET /api/v1/queue":
			writeLidarrJSON(t, w, LidarrQueue{})
		case "GET /api/v1/command":
			writeLidarrJSON(t, w, []lidarrCommand{})
		case "POST /api/v1/command":
			writeLidarrJSON(t, w, lidarrCommand{ID: int(posts.Add(1))})
		case "GET /api/v1/command/1":
			writeLidarrJSON(t, w, lidarrCommand{ID: 1, Status: "failed"})
		case "GET /api/v1/command/2", "GET /api/v1/command/3":
			writeLidarrJSON(t, w, lidarrCommand{Status: "completed"})
		default:
			t.Errorf("unexpected Lidarr request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	lidarr := NewLidarr(cfg.Lidarr{URL: server.URL, Retry: 1}, "")

	var searched sync.Map
	first := lidarrTestTrack("First")
	first.AlbumID = "42"
	if err := lidarr.getTrack(first, &searched); err == nil {
		t.Fatal("expected the first search to fail")
	}
	second := lidarrTestTrack("Second")
	second.AlbumID = "42"
	second.MusicBrainzReleaseGroupID = ""
	if err := lidarr.getTrack(second, &searched); err != nil {
		t.Fatal(err)
	}
	if err := lidarr.getTrack(first, &searched); err != nil {
		t.Fatal(err)
	}
	if got := posts.Load(); got != 2 {
		t.Fatalf("AlbumSearch posts in playlist = %d, want 2", got)
	}
	var laterPlaylist sync.Map
	if err := lidarr.getTrack(second, &laterPlaylist); err != nil {
		t.Fatal(err)
	}
	if got := posts.Load(); got != 3 {
		t.Fatalf("AlbumSearch posts after later playlist = %d, want 3", got)
	}
}

func TestLidarrConcurrentPlaylists(t *testing.T) {
	from, to := t.TempDir(), t.TempDir()
	root := t.TempDir()
	for _, name := range []string{"first.flac", "second.flac"} {
		if err := os.MkdirAll(filepath.Join(from, "album"), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(from, "album", name), []byte(name), 0644); err != nil {
			t.Fatal(err)
		}
	}
	var adds, searches atomic.Int32
	var tracksLoaded atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v1/album":
			if r.URL.Query().Get("foreignAlbumId") != testReleaseGroup {
				t.Errorf("wrong MusicBrainz release group in %s", r.URL)
			}
			if adds.Load() == 0 {
				writeLidarrJSON(t, w, []LidarrAlbum{})
			} else {
				writeLidarrJSON(t, w, []LidarrAlbum{testAlbum})
			}
		case "POST /api/v1/album":
			var payload struct {
				ForeignAlbumID string     `json:"foreignAlbumId"`
				AddOptions     AddOptions `json:"addOptions"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Error(err)
			}
			if payload.AddOptions.SearchForNewAlbum || payload.ForeignAlbumID != testReleaseGroup {
				t.Errorf("unexpected album payload: %+v", payload)
			}
			adds.Add(1)
			writeLidarrJSON(t, w, testAlbum)
		case "GET /api/v1/track":
			tracksLoaded.Store(true)
			writeLidarrJSON(t, w, testTracks)
		case "GET /api/v1/queue":
			queue := LidarrQueue{}
			if searches.Load() > 0 {
				queue = LidarrQueue{TotalRecords: 1, Records: []LidarrQueueItem{{AlbumID: 42, Status: "downloading", ID: 77}}}
			}
			writeLidarrJSON(t, w, queue)
		case "GET /api/v1/command":
			writeLidarrJSON(t, w, []lidarrCommand{})
		case "POST /api/v1/command":
			if !tracksLoaded.Load() {
				t.Error("album search started before Lidarr track metadata loaded")
			}
			searches.Add(1)
			writeLidarrJSON(t, w, lidarrCommand{ID: 20})
		case "GET /api/v1/command/20":
			writeLidarrJSON(t, w, lidarrCommand{ID: 20, Status: "completed"})
		case "GET /api/v1/history":
			writeLidarrJSON(t, w, LidarrHistory{Records: []LidarrRecord{
				{TrackID: 101, Track: testTracks[0], Data: Data{ImportedPath: filepath.Join(root, "album", "first.flac")}},
				{TrackID: 102, Track: testTracks[1], Data: Data{ImportedPath: filepath.Join(root, "album", "second.flac")}},
			}})
		default:
			t.Errorf("unexpected Lidarr request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	lidarr := NewLidarr(cfg.Lidarr{URL: server.URL, Retry: 1}, to)
	lidarr.RootFolder.Path = root
	first := lidarrTestTrack("First")
	second := lidarrTestTrack("Second")
	second.Album = "The Album (alternate tag)"
	second.MusicBrainzReleaseGroupID = "147CF9CB-46C1-4F62-A7FA-006CAE97E19B"
	playlists := [][]*models.Track{{first, lidarrTestTrack("Second")}, {second}}
	var group sync.WaitGroup
	for _, tracks := range playlists {
		getTrack := lidarr.playlistTrackGetter()
		for _, track := range tracks {
			group.Go(func() {
				if err := lidarr.QueryTrack(track); err != nil {
					t.Errorf("query %q: %v", track.Title, err)
					return
				}
				if err := getTrack(track); err != nil {
					t.Errorf("request %q: %v", track.Title, err)
				}
			})
		}
	}
	group.Wait()

	for _, tracks := range playlists {
		group.Go(func() {
			statuses, err := lidarr.GetDownloadStatus(tracks)
			if err != nil {
				t.Error(err)
				return
			}
			for _, track := range tracks {
				if statuses[track.ID].State != "Succeeded" {
					t.Errorf("status for %q = %+v", track.Title, statuses[track.ID])
					continue
				}
				if err := lidarr.MoveDownload(from, to, "", track); err != nil {
					t.Errorf("migrate %q: %v", track.Title, err)
				}
			}
		})
	}
	group.Wait()

	if adds.Load() != 1 || searches.Load() != 1 {
		t.Fatalf("album adds = %d, searches = %d, want one of each", adds.Load(), searches.Load())
	}
	for i, name := range []string{"first.flac", "second.flac"} {
		for _, track := range playlists[i] {
			if track.AlbumID != "42" || track.ID == "" {
				t.Fatalf("playlist %d track is missing its album or track ID: %+v", i, track)
			}
		}
		if contents, err := os.ReadFile(filepath.Join(to, name)); err != nil || string(contents) != name {
			t.Fatalf("migrated track %q = %q, %v", name, contents, err)
		}
	}
}
