package synchroapi

import (
	"bytes"
	"compress/gzip"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

const jsonCompressionThreshold = 4096

var jsonGzipWriterPool = sync.Pool{
	New: func() any {
		writer, err := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		if err != nil {
			panic(err)
		}
		return writer
	},
}

// parseEncodingQuality parses an RFC 9110 qvalue into thousandths (0..1000).
func parseEncodingQuality(value string) (int, bool) {
	value = strings.TrimSpace(value)
	whole, fraction, hasFraction := strings.Cut(value, ".")
	if whole != "0" && whole != "1" {
		return 0, false
	}
	if !hasFraction {
		if whole == "1" {
			return 1000, true
		}
		return 0, true
	}
	if len(fraction) > 3 {
		return 0, false
	}
	quality := 0
	multiplier := 100
	for i := 0; i < len(fraction); i++ {
		digit := fraction[i]
		if digit < '0' || digit > '9' {
			return 0, false
		}
		quality += int(digit-'0') * multiplier
		multiplier /= 10
	}
	if whole == "1" {
		if quality != 0 {
			return 0, false
		}
		return 1000, true
	}
	return quality, true
}

func encodingQuality(entry string) (coding string, quality int, valid bool) {
	coding, params, hasParams := strings.Cut(entry, ";")
	coding = strings.TrimSpace(coding)
	if coding == "" {
		return "", 0, false
	}
	if !hasParams {
		return coding, 1000, true
	}
	if strings.Contains(params, ";") {
		return coding, 0, false
	}
	name, value, found := strings.Cut(params, "=")
	if !found || !strings.EqualFold(strings.TrimSpace(name), "q") {
		return coding, 0, false
	}
	quality, valid = parseEncodingQuality(value)
	return coding, quality, valid
}

// acceptsGzip honors explicit gzip preferences before wildcard preferences.
// An explicit gzip;q=0 refusal overrides wildcards.
func acceptsGzip(r *http.Request) bool {
	if r == nil {
		return false
	}
	var gzipPresent bool
	var gzipAllowed bool
	var wildcardAllowed bool

	for _, header := range r.Header.Values("Accept-Encoding") {
		for _, entry := range strings.Split(header, ",") {
			coding, quality, valid := encodingQuality(entry)
			switch {
			case strings.EqualFold(coding, "gzip"), strings.EqualFold(coding, "x-gzip"):
				gzipPresent = true
				if !valid || quality == 0 {
					return false
				}
				gzipAllowed = true
			case coding == "*":
				if valid && quality > 0 {
					wildcardAllowed = true
				}
			}
		}
	}
	if gzipPresent {
		return gzipAllowed
	}
	return wildcardAllowed
}

func addAcceptEncodingVary(header http.Header) {
	for _, value := range header.Values("Vary") {
		for _, field := range strings.Split(value, ",") {
			field = strings.TrimSpace(field)
			if field == "*" || strings.EqualFold(field, "Accept-Encoding") {
				return
			}
		}
	}
	header.Add("Vary", "Accept-Encoding")
}

func compressJSON(data []byte) ([]byte, bool) {
	var buf bytes.Buffer
	writer := jsonGzipWriterPool.Get().(*gzip.Writer)
	writer.Reset(&buf)

	n, writeErr := writer.Write(data)
	closeErr := writer.Close()

	// Do not retain the response buffer through the pooled writer.
	writer.Reset(io.Discard)
	jsonGzipWriterPool.Put(writer)

	if writeErr != nil || closeErr != nil || n != len(data) {
		return data, false
	}
	if buf.Len() >= len(data) {
		return data, false
	}
	return buf.Bytes(), true
}

// writeNegotiatedJSON writes a complete buffered JSON response, compressing
// payloads above 4 KiB when the caller accepts gzip and compression reduces
// the payload size. Streaming endpoints (including SSE) must not call this.
// Returns true if the body was sent gzip-compressed.
func writeNegotiatedJSON(w http.ResponseWriter, r *http.Request, status int, data []byte) bool {
	header := w.Header()
	addAcceptEncodingVary(header)
	header.Set("Content-Type", "application/json")
	header.Del("Content-Encoding")

	body := data
	compressedBody := false
	if len(data) > jsonCompressionThreshold && acceptsGzip(r) {
		if compressed, ok := compressJSON(data); ok {
			body = compressed
			compressedBody = true
			header.Set("Content-Encoding", "gzip")
		}
	}

	header.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	if r != nil && r.Method == http.MethodHead {
		return compressedBody
	}
	n, err := w.Write(body)
	if err != nil {
		log.Printf("[synchro] writeNegotiatedJSON error: wrote %d/%d bytes, err=%v", n, len(body), err)
	} else if n != len(body) {
		log.Printf("[synchro] writeNegotiatedJSON partial write: wrote %d/%d bytes", n, len(body))
	}
	return compressedBody
}
