package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/mkideal/cli"
	httpcl "github.com/rqlite/rqlite/v10/cmd/rqlite/http"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

// backupTimeout is the minimum time allowed for a backup or dump to complete.
// Receiving a whole database can take far longer than a normal request, so
// these requests get at least this long, even if the HTTP timeout is shorter.
const backupTimeout = 120 * time.Second

type restoreResponse struct {
	Results []*Result `json:"results"`
}

type sqliteStatus struct {
	FkConstraint string `json:"fk_constraints"`
}

type store struct {
	SqliteStatus sqliteStatus `json:"sqlite3"`
}

type statusResponse struct {
	Store *store `json:"store"`
}

func backup(ctx *cli.Context, client *httpcl.Client, filename string) error {
	u := fmt.Sprintf("%sdb/backup", client.Prefix)
	resp, err := client.WithMinTimeout(backupTimeout).Get(u)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		return fmt.Errorf("unauthorized")
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("server responded with: %s", resp.Status)
	}

	if err := writeFileAtomic(filename, resp.Body); err != nil {
		return err
	}

	ctx.String("backup file written successfully\n")
	return nil
}

func dump(ctx *cli.Context, client *httpcl.Client, filename string, tables []string) error {
	queryStr := url.Values{}
	queryStr.Set("fmt", "sql")
	if len(tables) > 0 {
		queryStr.Set("tables", strings.Join(tables, ","))
	}
	u := fmt.Sprintf("%sdb/backup?%s", client.Prefix, queryStr.Encode())

	resp, err := client.WithMinTimeout(backupTimeout).Get(u)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		return fmt.Errorf("unauthorized")
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("server responded with: %s", resp.Status)
	}

	if err := writeFileAtomic(filename, resp.Body); err != nil {
		return err
	}

	ctx.String("SQL text file written successfully\n")
	return nil
}

// writeFileAtomic streams r to a temporary file in the same directory as
// filename, and moves the temporary file over filename only once all of r
// has been written and synced to disk. If anything fails before then any
// existing file at filename is left untouched, and the temporary file is
// removed.
func writeFileAtomic(filename string, r io.Reader) (retErr error) {
	tmpPath := fmt.Sprintf("%s.tmp-%d", filename, rand.Uint64())
	fd, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0644)
	if err != nil {
		return err
	}
	defer func() {
		if retErr != nil {
			fd.Close()
			fsutil.Remove(tmpPath)
		}
	}()

	// Moving the temporary file into place replaces any existing file, so
	// carry over the permissions of the file being replaced.
	if fi, err := os.Stat(filename); err == nil {
		if err := fd.Chmod(fi.Mode().Perm()); err != nil {
			return err
		}
	}

	if _, err := io.Copy(fd, r); err != nil {
		return err
	}
	if err := fd.Sync(); err != nil {
		return err
	}
	if err := fd.Close(); err != nil {
		return err
	}
	return fsutil.Rename(tmpPath, filename)
}

func validSQLiteFile(path string) bool {
	file, err := os.Open(path)
	if err != nil {
		return false
	}
	defer file.Close()
	b := make([]byte, 16)
	_, err = file.Read(b)
	if err != nil {
		return false
	}
	return validSQLiteData(b)
}

func validSQLiteData(b []byte) bool {
	return len(b) > 13 && string(b[0:13]) == "SQLite format"
}

func restore(ctx *cli.Context, client *httpcl.Client, filename string) error {
	statusRet, err := checkStatus(client)
	if err != nil {
		return err
	}

	restoreFile, err := os.ReadFile(filename)
	if err != nil {
		return err
	}

	if !validSQLiteData(restoreFile) {
		fkEnabled := statusRet.Store.SqliteStatus.FkConstraint == "enabled"
		if fkEnabled {
			restoreFile = append(restoreFile, []byte("PRAGMA foreign_keys=ON;")...)
		} else {
			restoreFile = append(restoreFile, []byte("PRAGMA foreign_keys=OFF;")...)
		}
	}

	contentType := "text/plain"
	if validSQLiteData(restoreFile) {
		contentType = "application/octet-stream"
	}

	// Restoring uploads the whole file and waits for the node to load it, which
	// can take far longer than a normal request, so use a client without an
	// overall request timeout to avoid aborting the upload mid-transfer.
	u := fmt.Sprintf("%sdb/load", client.Prefix)
	headers := http.Header{"Content-Type": {contentType}}
	resp, err := client.WithoutTimeout().PostWithHeaders(u, bytes.NewReader(restoreFile), headers)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		return fmt.Errorf("unauthorized")
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("server responded with: %s", resp.Status)
	}

	response, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	restoreRet := &restoreResponse{}
	if err := parseResponse(response, &restoreRet); err != nil {
		return err
	}
	if !validSQLiteData(restoreFile) {
		if len(restoreRet.Results) < 1 {
			return fmt.Errorf("unexpected results length: %d", len(restoreRet.Results))
		}
		if resultError := restoreRet.Results[0].Error; resultError != "" {
			ctx.String("Error: %s\n", resultError)
			return nil
		}
		ctx.String("last inserted ID: %d\n", restoreRet.Results[0].LastInsertID)
		ctx.String("rows affected: %d\n", restoreRet.Results[0].RowsAffected)
	}

	ctx.String("Database restored successfully.\n")
	return nil
}

func boot(ctx *cli.Context, client *httpcl.Client, filename string) error {
	if _, err := checkStatus(client); err != nil {
		return err
	}

	if !validSQLiteFile(filename) {
		return fmt.Errorf("%s is not a valid SQLite file", filename)
	}

	fd, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer fd.Close()

	// Booting streams a potentially large SQLite file, and the node must finish
	// loading it before responding, so this can take far longer than a normal
	// request. Use a client without an overall request timeout to avoid aborting
	// the upload mid-transfer.
	u := fmt.Sprintf("%sboot", client.Prefix)
	resp, err := client.WithoutTimeout().Post(u, fd)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		return fmt.Errorf("unauthorized")
	}
	if resp.StatusCode != http.StatusOK {
		errMsg := fmt.Sprintf("boot failed, status code: %s", resp.Status)
		if len(body) > 0 {
			errMsg += fmt.Sprintf(", %s", string(body))
		}
		return errors.New(errMsg)
	}

	ctx.String("Node booted successfully.\n")
	return nil
}

func checkStatus(client *httpcl.Client) (*statusResponse, error) {
	u := fmt.Sprintf("%sstatus", client.Prefix)
	resp, err := client.Get(u)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		return nil, fmt.Errorf("unauthorized")
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	statusRet := &statusResponse{}
	if err := parseResponse(body, &statusRet); err != nil {
		return nil, err
	}
	if statusRet.Store == nil {
		return nil, fmt.Errorf("unexpected server response: store status not found")
	}

	return statusRet, nil
}
