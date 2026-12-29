package restore

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"
)

func TestDownloader_Do(t *testing.T) {
	tests := []struct {
		name           string
		mockClientData []byte
		compress       bool
		expectError    error
	}{
		{
			name:           "Successful download",
			mockClientData: []byte("test data"),
			expectError:    nil,
		},
		{
			name:           "Successful download of compressed data",
			mockClientData: []byte("test data"),
			compress:       true,
			expectError:    nil,
		},
		{
			name:        "Download error",
			expectError: errors.New("download error"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockClient := &mockStorageClient{
				data:  tt.mockClientData,
				error: tt.expectError,
			}
			if tt.compress {
				mockClient.Compress()
			}
			downloader := NewDownloader(mockClient)

			f := new(bytes.Buffer)
			err := downloader.Do(context.Background(), f, 5*time.Second)
			if tt.expectError != nil {
				if err == nil {
					t.Errorf("Expected error, but got none")
				}
				if err.Error() != tt.expectError.Error() {
					t.Errorf("Expected error %v, but got %v", tt.expectError, err)
				}
			} else {
				if err != nil {
					t.Errorf("Unexpected error: %v", err)
				}
				if !bytes.Equal(tt.mockClientData, f.Bytes()) {
					t.Errorf("Expected output data %v, but got %v", tt.mockClientData, f.Bytes())
				}
			}
		})
	}
}

// Test_CountingWriterAtConcurrent verifies that concurrent writes preserve
// their contents and contribute all written bytes to the count.
func Test_CountingWriterAtConcurrent(t *testing.T) {
	const workers, writes = 8, 512
	f, err := os.CreateTemp(t.TempDir(), "counting-writer")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	cw := &countingWriterAt{writerAt: f}
	start := make(chan struct{})
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			data := []byte{byte(i + 1)}
			for j := 0; j < writes; j++ {
				n, err := cw.WriteAt(data, int64(i*writes+j))
				if err != nil || n != len(data) {
					errs <- fmt.Errorf("write returned %d bytes: %v", n, err)
					return
				}
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	if got, want := cw.count.Load(), int64(workers*writes); got != want {
		t.Errorf("count = %d, want %d", got, want)
	}
	data, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < workers; i++ {
		want := bytes.Repeat([]byte{byte(i + 1)}, writes)
		if len(data) < (i+1)*writes || !bytes.Equal(data[i*writes:(i+1)*writes], want) {
			t.Fatalf("unexpected contents for writer %d", i)
		}
	}
}

type mockStorageClient struct {
	data  []byte
	error error
}

func (m *mockStorageClient) Download(ctx context.Context, writer io.WriterAt) error {
	if m.error != nil {
		return m.error
	}
	n, err := writer.WriteAt(m.data, 0)
	if n != len(m.data) || err != nil {
		return fmt.Errorf("failed to write data: %w", err)
	}
	return nil
}

func (m *mockStorageClient) Compress() error {
	var compressedData bytes.Buffer
	gzipWriter := gzip.NewWriter(&compressedData)

	_, err := gzipWriter.Write(m.data)
	if err != nil {
		return err
	}

	err = gzipWriter.Close()
	if err != nil {
		return err
	}

	m.data = compressedData.Bytes()
	return nil
}

func (m *mockStorageClient) String() string {
	return "mockStorageClient"
}
