package parquet

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	parquet_go "github.com/parquet-go/parquet-go"
)

type testRecord struct {
	Id   int64  `parquet:"id"`
	Name string `parquet:"name,dict,zstd"`
	Body []byte `parquet:"body,zstd"`
}

func testRecords(count int) []testRecord {

	records := make([]testRecord, count)

	for i := range records {
		records[i] = testRecord{
			Id:   int64(i),
			Name: fmt.Sprintf("name-%d", i%7),
			Body: fmt.Appendf(nil, "body-%d", i),
		}
	}

	return records
}

// writeTestFile writes 'count' records to 'path', calling Flush halfway through, and returns the
// number of row groups in the resulting file.
func writeTestFile(t *testing.T, path string, count int) int {

	ctx := context.Background()

	wr, err := NewWriter[testRecord](ctx, path)

	if err != nil {
		t.Fatalf("Failed to create writer, %v", err)
	}

	for i, r := range testRecords(count) {

		n, err := wr.WriteRow(r)

		if err != nil {
			t.Fatalf("Failed to write record, %v", err)
		}

		if n != 1 {
			t.Fatalf("Expected to write 1 row, wrote %d", n)
		}

		if i == count/2 {

			err := wr.Flush()

			if err != nil {
				t.Fatalf("Failed to flush, %v", err)
			}
		}
	}

	err = wr.Close()

	if err != nil {
		t.Fatalf("Failed to close writer, %v", err)
	}

	return countRowGroups(t, path)
}

func countRowGroups(t *testing.T, path string) int {

	r, sz, err := OpenURI(path)

	if err != nil {
		t.Fatalf("Failed to open %s, %v", path, err)
	}

	defer r.Close()

	pf, err := parquet_go.OpenFile(r, sz)

	if err != nil {
		t.Fatalf("Failed to read %s, %v", path, err)
	}

	return len(pf.RowGroups())
}

// checkRecords reads 'uri', keeping every record, and compares them with 'count' test records.
func checkRecords(t *testing.T, uri string, count int) {

	var records []*testRecord

	for r, err := range Iterate[testRecord](context.Background(), uri) {

		if err != nil {
			t.Fatalf("Failed to iterate %s, %v", uri, err)
		}

		records = append(records, r)
	}

	if len(records) != count {
		t.Fatalf("Expected %d records, got %d", count, len(records))
	}

	for i, expected := range testRecords(count) {

		r := records[i]

		if r.Id != expected.Id || r.Name != expected.Name || string(r.Body) != string(expected.Body) {
			t.Fatalf("Unexpected record at %d: %d %s %s", i, r.Id, r.Name, r.Body)
		}
	}
}

func TestFlushAndIterate(t *testing.T) {

	path := filepath.Join(t.TempDir(), "test.parquet")
	count := DefaultReadBatchSize*5 + 3

	row_groups := writeTestFile(t, path, count)

	if row_groups != 2 {
		t.Fatalf("Expected 2 row groups, got %d", row_groups)
	}

	checkRecords(t, path, count)
}

func TestOverwriteTruncates(t *testing.T) {

	path := filepath.Join(t.TempDir(), "test.parquet")

	writeTestFile(t, path, 5000)
	writeTestFile(t, path, 10)

	checkRecords(t, path, 10)
}

func TestWriterOptions(t *testing.T) {

	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.parquet")

	wr, err := NewWriter[testRecord](ctx, path, parquet_go.MaxRowsPerRowGroup(10))

	if err != nil {
		t.Fatalf("Failed to create writer, %v", err)
	}

	wr.SetBatchSize(1)

	for _, r := range testRecords(25) {

		_, err := wr.WriteRow(r)

		if err != nil {
			t.Fatalf("Failed to write record, %v", err)
		}
	}

	err = wr.Close()

	if err != nil {
		t.Fatalf("Failed to close writer, %v", err)
	}

	row_groups := countRowGroups(t, path)

	if row_groups != 3 {
		t.Fatalf("Expected 3 row groups, got %d", row_groups)
	}

	checkRecords(t, path, 25)
}

func TestIterateHTTP(t *testing.T) {

	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "test.parquet"), 10)

	server := httptest.NewServer(http.FileServer(http.Dir(root)))
	defer server.Close()

	checkRecords(t, server.URL+"/test.parquet", 10)

	_, _, err := OpenURI(server.URL + "/missing.parquet")

	if err == nil {
		t.Fatalf("Expected an error for a missing file")
	}
}
