package swift

import (
	"context"
	"crypto/md5"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
)

type lazySeekContextKey struct{}

type lazySeekTransport struct {
	data     string
	known    bool
	badHash  bool
	requests []string
	contexts []interface{}
	fail     int
}

func (tr *lazySeekTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	tr.requests = append(tr.requests, req.Header.Get("Range"))
	tr.contexts = append(tr.contexts, req.Context().Value(lazySeekContextKey{}))
	code, start := http.StatusOK, 0
	if tr.fail != 0 {
		code = tr.fail
	} else if r := req.Header.Get("Range"); r != "" {
		code = http.StatusPartialContent
		if _, err := fmt.Sscanf(r, "bytes=%d-", &start); err != nil {
			return nil, err
		}
		if start >= len(tr.data) {
			code = http.StatusRequestedRangeNotSatisfiable
		}
	}
	data := tr.data
	if code == http.StatusPartialContent {
		data = data[start:]
	}
	h := http.Header{}
	if tr.known {
		h.Set("Content-Length", strconv.Itoa(len(data)))
	}
	sum := fmt.Sprintf("%x", md5.Sum([]byte(tr.data)))
	if tr.badHash {
		sum = "wrong"
	}
	h.Set("Etag", sum)
	return &http.Response{StatusCode: code, Status: http.StatusText(code), Header: h,
		Body: io.NopCloser(strings.NewReader(data)), Request: req}, nil
}

func openLazySeekFile(t *testing.T, known, badHash bool) (*ObjectOpenFile, *lazySeekTransport) {
	t.Helper()
	tr := &lazySeekTransport{data: "abcdef", known: known, badHash: badHash}
	conn := &Connection{StorageUrl: "http://seek.invalid/v1", AuthToken: "fixture", Transport: tr}
	ctx := context.WithValue(context.Background(), lazySeekContextKey{}, "open")
	f, _, err := conn.ObjectOpen(ctx, "container", "object", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	return f, tr
}

func TestObjectOpenLazySeekSizeProbe(t *testing.T) {
	for _, initial := range []int{0, 2} {
		for _, badHash := range []bool{false, true} {
			t.Run(fmt.Sprintf("initial=%d/badHash=%v", initial, badHash), func(t *testing.T) {
				f, tr := openLazySeekFile(t, true, badHash)
				defer func() {
					if err := f.resp.Body.Close(); err != nil {
						t.Error(err)
					}
				}()
				if _, err := io.ReadFull(f, make([]byte, initial)); err != nil {
					t.Fatal(err)
				}
				if pos, err := f.Seek(context.Background(), 0, io.SeekEnd); err != nil || pos != 6 {
					t.Fatalf("end: %d %v", pos, err)
				}
				if _, err := f.Seek(context.Background(), int64(initial), io.SeekStart); err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(f)
				if err != nil || string(data) != tr.data[initial:] {
					t.Fatalf("read %q %v", data, err)
				}
				if len(tr.requests) != 1 || f.seeked || !f.checkHash {
					t.Fatalf("probe reopened or disabled checksum: requests=%v seeked=%v checkHash=%v", tr.requests, f.seeked, f.checkHash)
				}
				err = f.Close()
				if badHash && err != ObjectCorrupted {
					t.Fatalf("corrupt hash: %v", err)
				}
				if !badHash && err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestObjectOpenLazySeekMultiple(t *testing.T) {
	f, tr := openLazySeekFile(t, true, false)
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	ctx := context.WithValue(context.Background(), lazySeekContextKey{}, "seek")
	for _, offset := range []int64{2, 1, 3} {
		if _, err := f.Seek(ctx, offset, io.SeekStart); err != nil {
			t.Fatal(err)
		}
	}
	if len(tr.requests) != 1 {
		t.Fatalf("seek issued requests: %v", tr.requests)
	}
	data, err := io.ReadAll(f)
	if err != nil || string(data) != "def" {
		t.Fatalf("read %q %v", data, err)
	}
	if len(tr.requests) != 2 || tr.requests[1] != "bytes=3-" || tr.contexts[1] != "open" || !f.seeked || f.checkHash {
		t.Fatalf("reopen requests=%v contexts=%v seeked=%v checkHash=%v", tr.requests, tr.contexts, f.seeked, f.checkHash)
	}
	if pos, err := f.Seek(ctx, 0, io.SeekCurrent); pos != 6 || err != nil {
		t.Fatalf("position: %d %v", pos, err)
	}
}

func TestObjectOpenLazySeekBounds(t *testing.T) {
	for _, known := range []bool{false, true} {
		for _, whence := range []int{io.SeekStart, io.SeekCurrent} {
			t.Run(fmt.Sprintf("known=%v/whence=%d", known, whence), func(t *testing.T) {
				f, tr := openLazySeekFile(t, known, false)
				defer func() {
					if err := f.Close(); err != nil {
						t.Error(err)
					}
				}()
				if _, err := f.Seek(context.Background(), 9, whence); err != nil {
					t.Fatal(err)
				}
				if len(tr.requests) != 1 {
					t.Fatalf("seek issued request: %v", tr.requests)
				}
				if n, err := f.Read(make([]byte, 1)); n != 0 || err != io.EOF {
					t.Fatalf("read beyond end: %d %v", n, err)
				}
				if known && len(tr.requests) != 1 {
					t.Fatal("known EOF reopened")
				}
				if pos, err := f.Seek(context.Background(), -10, io.SeekCurrent); err == nil || pos != 9 {
					t.Fatalf("negative seek: %d %v", pos, err)
				}
				if pos, err := f.Seek(context.Background(), 0, io.SeekCurrent); pos != 9 || err != nil {
					t.Fatalf("failed seek changed position: %d %v", pos, err)
				}
				if _, err := f.Seek(context.Background(), 0, io.SeekStart); err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(f)
				if err != nil || string(data) != tr.data {
					t.Fatalf("read after EOF: %q %v", data, err)
				}
			})
		}
	}
}

func TestObjectOpenLazySeekReopenError(t *testing.T) {
	f, tr := openLazySeekFile(t, true, false)
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	tr.fail = http.StatusNotFound
	if _, err := f.Seek(context.Background(), 2, io.SeekStart); err != nil {
		t.Fatalf("seek made request: %v", err)
	}
	if _, err := f.Read(make([]byte, 1)); err != ObjectNotFound {
		t.Fatalf("read should report404: %v", err)
	}
	tr.fail = 0
	if _, err := f.Seek(context.Background(), 0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(f)
	if err != nil || string(data) != tr.data {
		t.Fatalf("original body after failed reopen: %q %v", data, err)
	}
	if f.seeked || !f.checkHash {
		t.Fatal("failed reopen discarded checksum")
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestObjectOpenLazySeekUnknownEnd(t *testing.T) {
	f, tr := openLazySeekFile(t, false, false)
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	if pos, err := f.Seek(context.Background(), 0, io.SeekEnd); pos != 0 || err == nil {
		t.Fatalf("unknown end: %d %v", pos, err)
	}
	if len(tr.requests) != 1 {
		t.Fatal("unknown-end seek issued request")
	}
}
