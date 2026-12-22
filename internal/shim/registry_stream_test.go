package shim

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"runtime"
	"testing"
	"time"
)

const (
	registryStreamSize = 1 << 30
	registryStreamHeap = 16 << 20
)

// generated reads as size bytes that differ from block to block. After the
// first MiB it waits for resume: its reader must have passed that much on.
type generated struct {
	size, off int64
	resume    <-chan struct{}
	sum       uint32 // of what was read so far
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func (g *generated) Read(p []byte) (int, error) {
	const first = 1 << 20
	if g.off == g.size {
		return 0, io.EOF
	}
	if g.off == first {
		select {
		case <-g.resume:
		case <-time.After(20 * time.Second):
			return 0, fmt.Errorf("the first MiB did not arrive while the rest was held back")
		}
	}
	left := g.size - g.off
	if g.off < first {
		left = first - g.off
	}
	n := int(min(int64(len(p)), left))
	for i := 0; i+8 <= n; i += 512 {
		binary.LittleEndian.PutUint64(p[i:], uint64(g.off)+uint64(i))
	}
	g.off += int64(n)
	g.sum = crc32.Update(g.sum, castagnoli, p[:n])
	return n, nil
}

// checkedCopy reads r to its end, closing resume after the first MiB, and
// returns its length and checksum.
func checkedCopy(r io.Reader, resume chan<- struct{}) (int64, uint32, error) {
	sum := crc32.New(castagnoli)
	n, err := io.CopyN(sum, r, 1<<20)
	if err != nil {
		return n, 0, err
	}
	close(resume)
	m, err := io.CopyBuffer(sum, struct{ io.Reader }{r}, make([]byte, 64<<10))
	return n + m, sum.Sum32(), err
}

// heapPeak samples the heap until stop, which returns its largest growth.
func heapPeak() (stop func() uint64) {
	var m runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m)
	base, peak := m.HeapAlloc, uint64(0)
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			runtime.ReadMemStats(&m)
			if m.HeapAlloc > base {
				peak = max(peak, m.HeapAlloc-base)
			}
			select {
			case <-quit:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()
	return func() uint64 {
		close(quit)
		<-done
		return peak
	}
}

// The heap measured is the whole test's: client, proxy and fakes.
func TestRegistryProxyStreams(t *testing.T) {
	type result struct {
		n   int64
		sum uint32
		err error
	}
	check := func(t *testing.T, sent *generated, got result, peak uint64) {
		t.Helper()
		t.Logf("peak heap growth %.1f MiB", float64(peak)/(1<<20))
		if got.err != nil || got.n != registryStreamSize || got.sum != sent.sum {
			t.Errorf("received %d bytes, sum %x, %v; want sum %x", got.n, got.sum, got.err, sent.sum)
		}
		if peak >= registryStreamHeap {
			t.Errorf("heap grew by %d MiB", peak>>20)
		}
	}
	t.Run("push", func(t *testing.T) {
		f := newRegistryFakes(t)
		resume, received := make(chan struct{}), make(chan result, 1)
		f.handleECR(func(w http.ResponseWriter, r *http.Request) {
			n, sum, err := checkedCopy(r.Body, resume)
			received <- result{n, sum, err}
			w.WriteHeader(201)
		})
		body := &generated{size: registryStreamSize, resume: resume}
		stop := heapPeak()
		req, _ := http.NewRequest("PATCH", f.url+"/v2/team/app/blobs/uploads/id1", body)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 201 {
			t.Fatalf("status %d", res.StatusCode)
		}
		check(t, body, <-received, stop())
	})
	t.Run("pull", func(t *testing.T) {
		f := newRegistryFakes(t)
		resume := make(chan struct{})
		body := &generated{size: registryStreamSize, resume: resume}
		sent := make(chan error, 1)
		f.handleS3(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", fmt.Sprint(registryStreamSize))
			_, err := io.CopyBuffer(struct{ io.Writer }{w}, body, make([]byte, 64<<10))
			sent <- err
		})
		stop := heapPeak()
		res, err := http.Get(f.url + "/v2/team/app/blobs/" + testDigest)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		n, sum, err := checkedCopy(res.Body, resume)
		peak := stop()
		if err := <-sent; err != nil {
			t.Error(err)
		}
		check(t, body, result{n, sum, err}, peak)
	})
}
