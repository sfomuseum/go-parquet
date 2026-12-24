//go:build !wasmjs

package parquet

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	parquet_go "github.com/parquet-go/parquet-go"
)

type findRecord struct {
	Id   int64  `parquet:"id"`
	Key  string `parquet:"key,dict"`
	Body []byte `parquet:"body"`
}

// findFile returns a Parquet file with several row groups, each with many pages. Bodies are
// random so that the file is much larger than a range request.
func findFile(t *testing.T, count int) []byte {

	var buf bytes.Buffer

	wr := parquet_go.NewGenericWriter[findRecord](&buf,
		parquet_go.PageBufferSize(1024),
		parquet_go.MaxRowsPerRowGroup(int64(count/4)),
	)

	rnd := rand.NewChaCha8([32]byte{})

	for i := range count {

		body := make([]byte, 512)
		rnd.Read(body)

		_, err := wr.Write([]findRecord{{Id: int64(i), Key: fmt.Sprintf("key-%06d", i), Body: body}})

		if err != nil {
			t.Fatalf("Failed to write record, %v", err)
		}
	}

	err := wr.Close()

	if err != nil {
		t.Fatalf("Failed to close writer, %v", err)
	}

	return buf.Bytes()
}

type countingWriter struct {
	http.ResponseWriter
	sent *atomic.Int64
}

func (w countingWriter) Write(p []byte) (int, error) {
	w.sent.Add(int64(len(p)))
	return w.ResponseWriter.Write(p)
}

// serveFile serves 'body', with or without support for range requests, counting the bytes sent.
func serveFile(t *testing.T, body []byte, ranges bool) (string, *atomic.Int64) {

	sent := new(atomic.Int64)

	s := httptest.NewServer(http.HandlerFunc(func(rsp http.ResponseWriter, req *http.Request) {

		wr := countingWriter{ResponseWriter: rsp, sent: sent}

		if ranges {
			http.ServeContent(wr, req, "test.parquet", time.Time{}, bytes.NewReader(body))
			return
		}

		rsp.Header().Set("Content-Length", fmt.Sprint(len(body)))
		wr.Write(body)
	}))

	t.Cleanup(s.Close)
	return s.URL, sent
}

func TestFindRecordRemote(t *testing.T) {

	count := 8000
	body := findFile(t, count)

	for _, ranges := range []bool{true, false} {

		t.Run(fmt.Sprintf("ranges=%t", ranges), func(t *testing.T) {

			uri, sent := serveFile(t, body, ranges)

			// First and last rows, and either side of a row group boundary
			for _, id := range []int{0, 1999, 2000, 4321, count - 1} {

				r, err := FindRecordById[findRecord](uri, int64(id))

				if err != nil {
					t.Fatalf("Failed to find %d, %v", id, err)
				}

				if r.Id != int64(id) || r.Key != fmt.Sprintf("key-%06d", id) {
					t.Fatalf("Unexpected record for %d: %d %s", id, r.Id, r.Key)
				}
			}

			rsp, err := FindRecordByIdAll[findRecord](uri, int64(count))

			if err != nil {
				t.Fatalf("Failed to query missing ID, %v", err)
			}

			if len(rsp) != 0 {
				t.Fatalf("Expected no results, got %d", len(rsp))
			}

			sent.Store(0)

			_, err = FindRecordById[findRecord](uri, int64(4321))

			if err != nil {
				t.Fatalf("Failed to find record, %v", err)
			}

			if ranges && sent.Load() >= int64(len(body))*3/4 {
				t.Fatalf("Expected a partial read, got %d of %d bytes", sent.Load(), len(body))
			}
		})
	}
}

func TestFindRecordStringId(t *testing.T) {

	type record struct {
		Id string `parquet:"id"`
	}

	var buf bytes.Buffer

	wr := parquet_go.NewGenericWriter[record](&buf, parquet_go.PageBufferSize(256))

	for i := range 1000 {

		_, err := wr.Write([]record{{Id: fmt.Sprintf("id-%06d", i)}})

		if err != nil {
			t.Fatalf("Failed to write record, %v", err)
		}
	}

	err := wr.Close()

	if err != nil {
		t.Fatalf("Failed to close writer, %v", err)
	}

	uri, _ := serveFile(t, buf.Bytes(), true)

	r, err := FindRecordById[record](uri, "id-000777")

	if err != nil {
		t.Fatalf("Failed to find record, %v", err)
	}

	if r.Id != "id-000777" {
		t.Fatalf("Unexpected record: %s", r.Id)
	}
}

func TestOpenURIWithOptions(t *testing.T) {

	body := findFile(t, 4000)

	t.Run("download limit", func(t *testing.T) {

		uri, _ := serveFile(t, body, false)

		_, _, err := OpenURIWithOptions(context.Background(), uri, &OpenOptions{MaxDownloadBytes: 1024})

		if err == nil {
			t.Fatalf("Expected size limit error")
		}
	})

	t.Run("read and cancel", func(t *testing.T) {

		uri, _ := serveFile(t, body, true)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		r, sz, err := OpenURIWithOptions(ctx, uri, nil)

		if err != nil {
			t.Fatalf("Failed to open, %v", err)
		}

		defer r.Close()

		if sz != int64(len(body)) {
			t.Fatalf("Unexpected size: %d", sz)
		}

		// A read spanning two blocks, and one running past the end of the file
		for _, off := range []int64{rangeBlockSize - 10, sz - 10} {

			p := make([]byte, 20)
			n, err := r.ReadAt(p, off)

			if err != nil && err != io.EOF {
				t.Fatalf("Failed to read at %d, %v", off, err)
			}

			if !bytes.Equal(p[:n], body[off:min(off+20, sz)]) {
				t.Fatalf("Unexpected bytes at %d", off)
			}
		}

		cancel()

		// A block which has not been read, so is not cached
		_, err = r.ReadAt(make([]byte, 20), 2*rangeBlockSize)

		if err == nil {
			t.Fatalf("Expected error after cancelling context")
		}
	})

	t.Run("file changes", func(t *testing.T) {

		var etag atomic.Value
		etag.Store(`"one"`)

		s := httptest.NewServer(http.HandlerFunc(func(rsp http.ResponseWriter, req *http.Request) {
			rsp.Header().Set("ETag", etag.Load().(string))
			http.ServeContent(rsp, req, "test.parquet", time.Time{}, bytes.NewReader(body))
		}))

		defer s.Close()

		r, _, err := OpenURI(s.URL)

		if err != nil {
			t.Fatalf("Failed to open, %v", err)
		}

		defer r.Close()
		etag.Store(`"two"`)

		_, err = r.ReadAt(make([]byte, 20), 0)

		if err == nil {
			t.Fatalf("Expected error for changed file")
		}
	})
}
