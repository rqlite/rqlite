package backup

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/rqlite/rqlite/v10/db/humanize"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/internal/progress"
	"github.com/rqlite/rqlite/v10/metrics"
)

// StorageClient is an interface for uploading data to a storage service.
type StorageClient interface {
	// Upload uploads the data from the given reader to the storage service.
	// id is an identifier for the data, and will be stored along with
	// the data in the storage service.
	Upload(ctx context.Context, reader io.Reader, id string) error

	// CurrentID returns the ID of the data in the Storage service.
	// It is always read from the Storage service, and a cached
	// value is never returned.
	CurrentID(ctx context.Context) (string, error)

	fmt.Stringer
}

// DataProvider is an interface for providing data to be uploaded. The Uploader
// service will call Provide() to have the data-for-upload written to the
// given writer.
type DataProvider interface {
	// LastIndex returns the cluster-wide index the data managed by the DataProvider was
	// last modified at.
	LastIndex() (uint64, error)

	// Provide writes the data-for-upload to the writer. A failed call may
	// leave partial data in the writer.
	Provide(w io.Writer) error
}

var (
	stats = metrics.NewMap("uploader")

	numUploadsOK        = stats.Counter("num_uploads_ok", metrics.Count, "Successful backup uploads.")
	numUploadsFail      = stats.Counter("num_uploads_fail", metrics.Count, "Upload attempts that returned an error from storage.")
	numUploadsSkipped   = stats.Counter("num_uploads_skipped", metrics.Count, "Uploads skipped because the local index had not advanced.")
	numUploadsSkippedID = stats.Counter("num_uploads_skipped_id", metrics.Count, "Uploads skipped because the stored backup already had the current index.")
	numSumGetFail       = stats.Counter("num_sum_get_fail", metrics.Count, "Failed lookups of the stored backup ID.")
	totalUploadBytes    = stats.Counter("total_upload_bytes", metrics.Bytes, "Bytes read by storage during successful uploads.")
	lastUploadBytes     = stats.Gauge("last_upload_bytes", metrics.Bytes, "Bytes read by storage during the last successful upload.")
)

// ResetStats resets the expvar stats for this module. Mostly for test purposes.
func ResetStats() {
	stats.Reset()
}

// Uploader is a service that periodically uploads data to a storage service.
type Uploader struct {
	storageClient StorageClient
	dataProvider  DataProvider
	interval      time.Duration

	nRetries      int           // Number of times to retry a failed Provide.
	retryInterval time.Duration // Time to wait between Provide attempts.

	logger             *log.Logger
	lastUploadTime     time.Time
	lastUploadDuration time.Duration

	// The index of the data most-recently uploaded by this system, not necessarily this specific node.
	lastUploadIndex uint64
}

// NewUploader creates a new Uploader service.
func NewUploader(storageClient StorageClient, dataProvider DataProvider, interval time.Duration) *Uploader {
	return &Uploader{
		storageClient: storageClient,
		dataProvider:  dataProvider,
		interval:      interval,
		nRetries:      10,
		retryInterval: 500 * time.Millisecond,
		logger:        log.New(os.Stderr, "[uploader] ", log.LstdFlags),
	}
}

// Start starts the Uploader service.
func (u *Uploader) Start(ctx context.Context, isUploadEnabled func() bool) chan struct{} {
	doneCh := make(chan struct{})
	if isUploadEnabled == nil {
		isUploadEnabled = func() bool { return true }
	}

	u.logger.Printf("starting upload to %s every %s", u.storageClient, u.interval)
	ticker := time.NewTicker(u.interval)
	go func() {
		defer ticker.Stop()
		defer close(doneCh)
		for {
			select {
			case <-ctx.Done():
				u.logger.Println("upload service shutting down")
				return
			case <-ticker.C:
				if !isUploadEnabled() {
					continue
				}
				if err := u.upload(ctx); err != nil {
					u.logger.Printf("failed to upload to %s: %v", u.storageClient, err)
				}
			}
		}
	}()
	return doneCh
}

// Stats returns the stats for the Uploader service.
func (u *Uploader) Stats() (map[string]any, error) {
	status := map[string]any{
		"upload_destination":   u.storageClient.String(),
		"upload_interval":      u.interval.String(),
		"last_upload_time":     u.lastUploadTime.Format(time.RFC3339),
		"last_upload_duration": u.lastUploadDuration.String(),
		"last_index":           strconv.FormatUint(u.lastUploadIndex, 10),
	}
	return status, nil
}

func (u *Uploader) upload(ctx context.Context) error {
	// At what index was the data on this node last modified?
	lastDPIndex, err := u.dataProvider.LastIndex()
	if err != nil {
		return err
	}

	// Did we already handle this modification?
	if u.lastUploadIndex >= lastDPIndex {
		numUploadsSkipped.Add(1)
		return nil
	}

	if u.lastUploadIndex == 0 {
		// No last index, so this must be the first upload attempt since this
		// uploader started. Double-check that we really need to upload, as it
		// the current data may have been uploaded by an earlier node.
		currID, err := u.storageClient.CurrentID(ctx)
		if err != nil {
			numSumGetFail.Add(1)
			u.logger.Printf("failed to get current ID from %s: %v (will retry)", u.storageClient, err)
		} else if currID == strconv.FormatUint(lastDPIndex, 10) {
			numUploadsSkippedID.Add(1)

			// Since we're confirmed that the latest data on this system is actually present
			// in the storage client, mark it as uploaded.
			u.lastUploadIndex = lastDPIndex
			return nil
		}
	}

	// Write the data to be uploaded to a temporary file. Each attempt gets
	// a new file, so a failed attempt cannot leave partial data behind for
	// a later, smaller, attempt to upload.
	var fd *os.File
	for n := 0; ; n++ {
		fd, err = tempFD()
		if err != nil {
			return err
		}
		err = u.dataProvider.Provide(fd)
		if err == nil {
			break
		}
		fd.Close()
		fsutil.Remove(fd.Name())
		if n >= u.nRetries {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(u.retryInterval):
		}
	}
	defer fsutil.Remove(fd.Name())
	defer fd.Close()

	if _, err := fd.Seek(0, io.SeekStart); err != nil {
		return err
	}
	cr := progress.NewCountingReader(fd)
	startTime := time.Now()
	err = u.storageClient.Upload(ctx, cr, strconv.FormatUint(lastDPIndex, 10))
	if err != nil {
		numUploadsFail.Add(1)
		return err
	}

	// Successful upload!
	u.lastUploadIndex = lastDPIndex
	numUploadsOK.Add(1)
	totalUploadBytes.Add(cr.Count())
	lastUploadBytes.Set(cr.Count())
	u.lastUploadTime = time.Now()
	u.lastUploadDuration = time.Since(startTime)
	u.logger.Printf("completed auto upload of %s to %s in %s",
		humanize.Bytes(uint64(cr.Count())), u.storageClient, u.lastUploadDuration)
	return nil
}

func tempFD() (*os.File, error) {
	return os.CreateTemp("", "rqlite-upload")
}
