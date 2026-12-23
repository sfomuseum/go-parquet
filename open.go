//go:build !wasmjs

package parquet

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"time"
)

// DefaultHTTPTimeout is the time limit for receiving response headers when fetching a remote URI.
// Zero means no limit.
var DefaultHTTPTimeout = 30 * time.Second

// OpenURI opens the local file or HTTP(S) URL 'uri' and returns it along with its size.
func OpenURI(uri string) (ReadCloserAt, int64, error) {

	var r ReadCloserAt
	var sz int64

	u, err := url.Parse(uri)

	if err != nil {
		return nil, 0, err
	}

	switch u.Scheme {
	case "http", "https":

		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.ResponseHeaderTimeout = DefaultHTTPTimeout

		client := &http.Client{Transport: transport}

		rsp, err := client.Get(uri)

		if err != nil {
			return nil, 0, err
		}

		if rsp.StatusCode != http.StatusOK {
			rsp.Body.Close()
			return nil, 0, fmt.Errorf("Unexpected status code for %s: %s", uri, rsp.Status)
		}

		if rsp.ContentLength < 0 {
			rsp.Body.Close()
			return nil, 0, fmt.Errorf("Unknown content length for %s", uri)
		}

		r = NewCachedReaderAt(rsp.Body)
		sz = rsp.ContentLength

	default:

		f, err := os.Open(uri)

		if err != nil {
			return nil, 0, err
		}

		info, err := f.Stat()

		if err != nil {
			f.Close()
			return nil, 0, err
		}

		r = f
		sz = info.Size()
	}

	return r, sz, nil
}
