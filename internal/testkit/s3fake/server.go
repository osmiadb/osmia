// Package s3fake provides a deterministic in-process S3 HTTP server for tests.
// It supports virtual-hosted and path-style routing, configurable
// If-None-Match: * handling, Range reads, ListObjectsV2 pagination, multipart
// uploads with resumable listing and abort, dynamic fault injection, and full
// connection draining on Close.
package s3fake

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// RoutingStyle records how a request addressed the bucket.
type RoutingStyle string

const (
	RoutingPathStyle     RoutingStyle = "path"
	RoutingVirtualHosted RoutingStyle = "virtual-hosted"
)

// ConditionalCreateMode controls how PutObject handles If-None-Match: *.
type ConditionalCreateMode uint8

const (
	Conditional412 ConditionalCreateMode = iota
	Conditional409
	Conditional501
	Conditional405
	Conditional400
	ConditionalIgnore
)

// FaultAction decides how the server handles a single matched HTTP request.
type FaultAction struct {
	// Status, when non-zero, responds with that HTTP status and S3 XML error.
	Status int
	// Code is the S3 XML Error Code used when Status is non-zero.
	Code string
	// Message is the S3 XML Error Message used when Status is non-zero.
	Message string
	// CloseConn hijacks and immediately closes the TCP connection.
	CloseConn bool
	// TearBodyBytes, when positive on a PUT with CloseConn set, reads at most
	// TearBodyBytes bytes from the request body before closing the connection,
	// simulating a mid-body torn upload without storing the object.
	TearBodyBytes int
}

// FaultFunc inspects a request before normal S3 handling. Returning a zero
// FaultAction lets the request proceed normally.
type FaultFunc func(r *http.Request) FaultAction

const (
	minMultipartPartSize int64 = 5 << 20
	maxSinglePutBytes    int64 = 5 << 30
)

// RecordedRequest captures observable metadata for one handled request.
type RecordedRequest struct {
	Method      string
	Host        string
	Path        string
	RawQuery    string
	Routing     RoutingStyle
	Key         string
	IfNoneMatch string
	Range       string
	AuthHeader  string
	Header      http.Header
	Status      int
}

// Options configures a fake S3 server.
type Options struct {
	Bucket          string
	ConditionalMode ConditionalCreateMode
	MaxListKeys     int
	MaxListParts    int
	MaxListUploads  int
}

type uploadPart struct {
	data []byte
	etag string
}

type multipartUpload struct {
	key      string
	uploadID string
	parts    map[int32]uploadPart
}

// Server is a deterministic S3 HTTP test server.
type Server struct {
	bucket          string
	maxListKeys     int
	maxListParts    int
	maxListUploads  int
	httpServer      *httptest.Server
	bucketHostLower string

	mu          sync.Mutex
	condMode    ConditionalCreateMode
	faultFn     FaultFunc
	objects     map[string][]byte
	uploads     map[string]*multipartUpload
	nextUpload  uint64
	requests    []RecordedRequest
	clearGen    uint64
	deleted     []string
	transports  []*http.Transport
	closedState bool
	closeErr    error
}

// New starts a deterministic fake S3 HTTP server on 127.0.0.1:0.
func New(opts Options) *Server {
	if opts.Bucket == "" {
		opts.Bucket = "test-bucket"
	}
	if opts.MaxListKeys <= 0 {
		opts.MaxListKeys = 1000
	}
	if opts.MaxListParts <= 0 {
		opts.MaxListParts = 1000
	}
	if opts.MaxListUploads <= 0 {
		opts.MaxListUploads = 1000
	}
	s := &Server{
		bucket:          opts.Bucket,
		maxListKeys:     opts.MaxListKeys,
		maxListParts:    opts.MaxListParts,
		maxListUploads:  opts.MaxListUploads,
		bucketHostLower: strings.ToLower(opts.Bucket) + ".",
		condMode:        opts.ConditionalMode,
		objects:         map[string][]byte{},
		uploads:         map[string]*multipartUpload{},
	}
	s.httpServer = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	return s
}

// URL returns the base endpoint URL (http://127.0.0.1:<port>).
func (s *Server) URL() string { return s.httpServer.URL }

// Addr returns the listener host:port.
func (s *Server) Addr() string { return s.httpServer.Listener.Addr().String() }

// Bucket returns the configured bucket name.
func (s *Server) Bucket() string { return s.bucket }

// SetConditionalMode changes If-None-Match handling dynamically.
func (s *Server) SetConditionalMode(mode ConditionalCreateMode) {
	s.mu.Lock()
	s.condMode = mode
	s.mu.Unlock()
}

// SetFault installs or clears (when fn is nil) a request fault injector.
func (s *Server) SetFault(fn FaultFunc) {
	s.mu.Lock()
	s.faultFn = fn
	s.mu.Unlock()
}

// Requests returns a snapshot of recorded requests in arrival order.
func (s *Server) Requests() []RecordedRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// ClearRequests clears recorded request history.
func (s *Server) ClearRequests() {
	s.mu.Lock()
	s.requests = nil
	s.clearGen++
	s.mu.Unlock()
}

// DeletedKeys returns a snapshot of keys that existed and were removed by
// DeleteObject, in deletion order.
func (s *Server) DeletedKeys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.deleted)
}

// RawObject returns a copy of the stored object bytes at key, if present.
func (s *Server) RawObject(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.objects[key]
	if !ok {
		return nil, false
	}
	return bytes.Clone(b), true
}

// Keys returns all stored object keys in sorted order.
func (s *Server) Keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Sorted(maps.Keys(s.objects))
}

// IncompleteCount returns the number of active unfinished multipart uploads.
func (s *Server) IncompleteCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.uploads)
}

// Transport returns an *http.Transport that dials s.Addr() for every host
// (allowing DNS-free virtual-hosted bucket tests) and is drained by Close.
func (s *Server) Transport() *http.Transport {
	addr := s.Addr()
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	}
	s.mu.Lock()
	s.transports = append(s.transports, tr)
	s.mu.Unlock()
	return tr
}

// Close closes idle client connections, active server connections, and the
// HTTP listener.
func (s *Server) Close() {
	s.mu.Lock()
	if s.closedState {
		s.mu.Unlock()
		return
	}
	s.closedState = true
	trs := slices.Clone(s.transports)
	s.transports = nil
	s.mu.Unlock()
	for _, tr := range trs {
		tr.CloseIdleConnections()
	}
	s.httpServer.CloseClientConnections()
	s.httpServer.Close()
}

// CloseErr returns any error observed while forcibly closing a hijacked
// connection during fault injection.
func (s *Server) CloseErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeErr
}

func (s *Server) parseTarget(r *http.Request) (key string, routing RoutingStyle, ok bool) {
	host := r.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.ToLower(host)
	if strings.HasPrefix(host, s.bucketHostLower) {
		return strings.TrimPrefix(r.URL.Path, "/"), RoutingVirtualHosted, true
	}
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	bucket, rest, _ := strings.Cut(trimmed, "/")
	if bucket != s.bucket {
		return "", RoutingPathStyle, false
	}
	return rest, RoutingPathStyle, true
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	if sr.status == 0 {
		sr.status = code
	}
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Write(p []byte) (int, error) {
	if sr.status == 0 {
		sr.status = http.StatusOK
	}
	return sr.ResponseWriter.Write(p)
}

func (sr *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := sr.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("response writer does not implement http.Hijacker")
	}
	return hj.Hijack()
}

func (sr *statusRecorder) Unwrap() http.ResponseWriter {
	return sr.ResponseWriter
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	key, routing, bucketOK := s.parseTarget(r)

	s.mu.Lock()
	reqIdx := len(s.requests)
	reqGen := s.clearGen
	s.requests = append(s.requests, RecordedRequest{
		Method:      r.Method,
		Host:        r.Host,
		Path:        r.URL.Path,
		RawQuery:    r.URL.RawQuery,
		Routing:     routing,
		Key:         key,
		IfNoneMatch: r.Header.Get("If-None-Match"),
		Range:       r.Header.Get("Range"),
		AuthHeader:  r.Header.Get("Authorization"),
		Header:      r.Header.Clone(),
	})
	faultFn := s.faultFn
	s.mu.Unlock()

	rec := &statusRecorder{ResponseWriter: w}
	defer func() {
		s.mu.Lock()
		if s.clearGen == reqGen && reqIdx < len(s.requests) {
			s.requests[reqIdx].Status = rec.status
		}
		s.mu.Unlock()
	}()
	w = rec

	if faultFn != nil {
		action := faultFn(r)
		if action.CloseConn {
			if r.Method == http.MethodPut && action.TearBodyBytes > 0 {
				_, _ = io.CopyN(io.Discard, r.Body, int64(action.TearBodyBytes))
			}
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					if cerr := conn.Close(); cerr != nil {
						s.mu.Lock()
						s.closeErr = errors.Join(s.closeErr, cerr)
						s.mu.Unlock()
					}
					return
				}
			}
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if action.Status != 0 {
			code := cmp.Or(action.Code, "InternalError")
			msg := cmp.Or(action.Message, "injected fault")
			writeXMLError(w, action.Status, code, msg)
			return
		}
	}

	if !bucketOK {
		writeXMLError(w, http.StatusNotFound, "NoSuchBucket", "bucket does not exist")
		return
	}

	q := r.URL.Query()
	switch r.Method {
	case http.MethodGet:
		switch {
		case key == "" && q.Get("list-type") == "2":
			s.handleListObjectsV2(w, r)
		case key == "" && q.Has("uploads"):
			s.handleListMultipartUploads(w, r)
		case q.Has("uploadId"):
			s.handleListParts(w, r, key, q.Get("uploadId"))
		default:
			s.handleGetObject(w, r, key)
		}
	case http.MethodHead:
		s.handleHeadObject(w, key)
	case http.MethodPut:
		if q.Has("uploadId") && q.Has("partNumber") {
			s.handleUploadPart(w, r, key, q.Get("uploadId"), q.Get("partNumber"))
			return
		}
		s.handlePutObject(w, r, key)
	case http.MethodPost:
		switch {
		case q.Has("uploads"):
			s.handleCreateMultipart(w, key)
		case q.Has("uploadId"):
			s.handleCompleteMultipart(w, r, key, q.Get("uploadId"))
		default:
			writeXMLError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "unsupported POST operation")
		}
	case http.MethodDelete:
		if q.Has("uploadId") {
			s.handleAbortMultipart(w, key, q.Get("uploadId"))
			return
		}
		s.handleDeleteObject(w, key)
	default:
		writeXMLError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "unsupported method")
	}
}

func (s *Server) handlePutObject(w http.ResponseWriter, r *http.Request, key string) {
	if key == "" {
		writeXMLError(w, http.StatusBadRequest, "InvalidArgument", "missing object key")
		return
	}
	if r.ContentLength > maxSinglePutBytes {
		writeXMLError(w, http.StatusBadRequest, "EntityTooLarge", "object exceeds maximum single PUT size")
		return
	}
	data, err := io.ReadAll(r.Body)
	if err != nil {
		writeXMLError(w, http.StatusBadRequest, "InvalidRequest", "failed reading body")
		return
	}
	inm := r.Header.Get("If-None-Match")

	s.mu.Lock()
	mode := s.condMode
	_, exists := s.objects[key]
	if inm != "" {
		switch mode {
		case Conditional501:
			s.mu.Unlock()
			writeXMLError(w, http.StatusNotImplemented, "NotImplemented", "conditional create not implemented")
			return
		case Conditional405:
			s.mu.Unlock()
			writeXMLError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "conditional create not allowed")
			return
		case Conditional400:
			s.mu.Unlock()
			writeXMLError(w, http.StatusBadRequest, "InvalidArgument", "If-None-Match header is not supported")
			return
		case Conditional409:
			if exists {
				s.mu.Unlock()
				writeXMLError(w, http.StatusConflict, "ConditionalRequestConflict", "conflicting operation on object")
				return
			}
		case Conditional412:
			if exists {
				s.mu.Unlock()
				writeXMLError(w, http.StatusPreconditionFailed, "PreconditionFailed", "at least one precondition failed")
				return
			}
		case ConditionalIgnore:
		}
	}
	s.objects[key] = data
	s.mu.Unlock()

	w.Header().Set("ETag", computeETag(data))
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleGetObject(w http.ResponseWriter, r *http.Request, key string) {
	s.mu.Lock()
	data, ok := s.objects[key]
	if ok {
		data = bytes.Clone(data)
	}
	s.mu.Unlock()
	if !ok {
		writeXMLError(w, http.StatusNotFound, "NoSuchKey", "object does not exist")
		return
	}
	etag := computeETag(data)
	rng := r.Header.Get("Range")
	if rng == "" {
		w.Header().Set("ETag", etag)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
		return
	}
	start, end, valid := parseByteRange(rng, int64(len(data)))
	if !valid {
		writeXMLError(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "requested range not satisfiable")
		return
	}
	slice := data[start : end+1]
	w.Header().Set("ETag", etag)
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
	w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(slice)
}

func (s *Server) handleHeadObject(w http.ResponseWriter, key string) {
	s.mu.Lock()
	data, ok := s.objects[key]
	size := len(data)
	var etag string
	if ok {
		etag = computeETag(data)
	}
	s.mu.Unlock()
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("ETag", etag)
	w.Header().Set("Content-Length", strconv.Itoa(size))
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleDeleteObject(w http.ResponseWriter, key string) {
	s.mu.Lock()
	if _, existed := s.objects[key]; existed {
		delete(s.objects, key)
		s.deleted = append(s.deleted, key)
	}
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListObjectsV2(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	token := q.Get("continuation-token")
	maxKeys := s.maxListKeys
	if raw := q.Get("max-keys"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeXMLError(w, http.StatusBadRequest, "InvalidArgument", "invalid max-keys")
			return
		}
		maxKeys = min(maxKeys, n)
	}

	type item struct {
		Key  string `xml:"Key"`
		Size int64  `xml:"Size"`
		ETag string `xml:"ETag"`
	}
	type response struct {
		XMLName               xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListBucketResult"`
		Name                  string   `xml:"Name"`
		Prefix                string   `xml:"Prefix"`
		KeyCount              int      `xml:"KeyCount"`
		MaxKeys               int      `xml:"MaxKeys"`
		IsTruncated           bool     `xml:"IsTruncated"`
		ContinuationToken     string   `xml:"ContinuationToken,omitempty"`
		NextContinuationToken string   `xml:"NextContinuationToken,omitempty"`
		Contents              []item   `xml:"Contents"`
	}

	s.mu.Lock()
	keys := slices.Sorted(maps.Keys(s.objects))
	var matched []item
	for _, k := range keys {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		if token != "" && k <= token {
			continue
		}
		b := s.objects[k]
		matched = append(matched, item{Key: k, Size: int64(len(b)), ETag: computeETag(b)})
	}
	s.mu.Unlock()

	resp := response{
		Name:              s.bucket,
		Prefix:            prefix,
		MaxKeys:           maxKeys,
		ContinuationToken: token,
	}
	if maxKeys > 0 && len(matched) > maxKeys {
		resp.IsTruncated = true
		resp.Contents = matched[:maxKeys]
		resp.NextContinuationToken = matched[maxKeys-1].Key
	} else {
		resp.Contents = matched
	}
	resp.KeyCount = len(resp.Contents)
	writeXML(w, http.StatusOK, resp)
}

func (s *Server) handleCreateMultipart(w http.ResponseWriter, key string) {
	if key == "" {
		writeXMLError(w, http.StatusBadRequest, "InvalidArgument", "missing object key")
		return
	}
	s.mu.Lock()
	s.nextUpload++
	id := fmt.Sprintf("upload-%06d", s.nextUpload)
	s.uploads[id] = &multipartUpload{
		key:      key,
		uploadID: id,
		parts:    map[int32]uploadPart{},
	}
	s.mu.Unlock()

	type response struct {
		XMLName  xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ InitiateMultipartUploadResult"`
		Bucket   string   `xml:"Bucket"`
		Key      string   `xml:"Key"`
		UploadID string   `xml:"UploadId"`
	}
	writeXML(w, http.StatusOK, response{Bucket: s.bucket, Key: key, UploadID: id})
}

func (s *Server) handleUploadPart(w http.ResponseWriter, r *http.Request, key, uploadID, partNumStr string) {
	partNum, err := strconv.ParseInt(partNumStr, 10, 32)
	if err != nil || partNum < 1 || partNum > 10000 {
		writeXMLError(w, http.StatusBadRequest, "InvalidArgument", "invalid partNumber")
		return
	}
	if r.ContentLength > maxSinglePutBytes {
		writeXMLError(w, http.StatusBadRequest, "EntityTooLarge", "part exceeds maximum size")
		return
	}
	data, err := io.ReadAll(r.Body)
	if err != nil {
		writeXMLError(w, http.StatusBadRequest, "InvalidRequest", "failed reading part body")
		return
	}
	etag := computeETag(data)

	s.mu.Lock()
	up, ok := s.uploads[uploadID]
	if !ok || up.key != key {
		s.mu.Unlock()
		writeXMLError(w, http.StatusNotFound, "NoSuchUpload", "multipart upload does not exist")
		return
	}
	up.parts[int32(partNum)] = uploadPart{data: data, etag: etag}
	s.mu.Unlock()

	w.Header().Set("ETag", etag)
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleListParts(w http.ResponseWriter, r *http.Request, key, uploadID string) {
	q := r.URL.Query()
	var marker int32
	if raw := q.Get("part-number-marker"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || n < 0 || n > math.MaxInt32 {
			writeXMLError(w, http.StatusBadRequest, "InvalidArgument", "invalid part-number-marker")
			return
		}
		marker = int32(n)
	}
	maxParts := s.maxListParts
	if raw := q.Get("max-parts"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeXMLError(w, http.StatusBadRequest, "InvalidArgument", "invalid max-parts")
			return
		}
		maxParts = min(maxParts, n)
	}

	type partItem struct {
		PartNumber int32  `xml:"PartNumber"`
		ETag       string `xml:"ETag"`
		Size       int64  `xml:"Size"`
	}
	type response struct {
		XMLName              xml.Name   `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListPartsResult"`
		Bucket               string     `xml:"Bucket"`
		Key                  string     `xml:"Key"`
		UploadID             string     `xml:"UploadId"`
		PartNumberMarker     int32      `xml:"PartNumberMarker"`
		NextPartNumberMarker int32      `xml:"NextPartNumberMarker,omitempty"`
		MaxParts             int        `xml:"MaxParts"`
		IsTruncated          bool       `xml:"IsTruncated"`
		Parts                []partItem `xml:"Part"`
	}

	s.mu.Lock()
	up, ok := s.uploads[uploadID]
	if !ok || up.key != key {
		s.mu.Unlock()
		writeXMLError(w, http.StatusNotFound, "NoSuchUpload", "multipart upload does not exist")
		return
	}
	nums := slices.Sorted(maps.Keys(up.parts))
	var matched []partItem
	for _, num := range nums {
		if num <= marker {
			continue
		}
		p := up.parts[num]
		matched = append(matched, partItem{PartNumber: num, ETag: p.etag, Size: int64(len(p.data))})
	}
	s.mu.Unlock()

	resp := response{
		Bucket:           s.bucket,
		Key:              key,
		UploadID:         uploadID,
		PartNumberMarker: marker,
		MaxParts:         maxParts,
	}
	if maxParts > 0 && len(matched) > maxParts {
		resp.IsTruncated = true
		resp.Parts = matched[:maxParts]
		resp.NextPartNumberMarker = matched[maxParts-1].PartNumber
	} else {
		resp.Parts = matched
	}
	writeXML(w, http.StatusOK, resp)
}

func (s *Server) handleCompleteMultipart(w http.ResponseWriter, r *http.Request, key, uploadID string) {
	type reqPart struct {
		PartNumber int32  `xml:"PartNumber"`
		ETag       string `xml:"ETag"`
	}
	type request struct {
		Parts []reqPart `xml:"Part"`
	}
	var req request
	if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
		writeXMLError(w, http.StatusBadRequest, "MalformedXML", "invalid completion XML")
		return
	}
	if len(req.Parts) == 0 {
		writeXMLError(w, http.StatusBadRequest, "InvalidPart", "no parts provided")
		return
	}

	s.mu.Lock()
	up, ok := s.uploads[uploadID]
	if !ok || up.key != key {
		s.mu.Unlock()
		writeXMLError(w, http.StatusNotFound, "NoSuchUpload", "multipart upload does not exist")
		return
	}
	var buf bytes.Buffer
	var prev int32
	for i, rp := range req.Parts {
		if rp.PartNumber <= prev {
			s.mu.Unlock()
			writeXMLError(w, http.StatusBadRequest, "InvalidPartOrder", "parts must be strictly ascending")
			return
		}
		prev = rp.PartNumber
		p, exists := up.parts[rp.PartNumber]
		if !exists || strings.Trim(p.etag, "\"") != strings.Trim(rp.ETag, "\"") {
			s.mu.Unlock()
			writeXMLError(w, http.StatusBadRequest, "InvalidPart", "part missing or ETag mismatch")
			return
		}
		if i < len(req.Parts)-1 && int64(len(p.data)) < minMultipartPartSize {
			s.mu.Unlock()
			writeXMLError(w, http.StatusBadRequest, "EntityTooSmall", "non-final part is smaller than 5 MiB")
			return
		}
		buf.Write(p.data)
	}
	assembled := buf.Bytes()
	s.objects[key] = assembled
	delete(s.uploads, uploadID)
	s.mu.Unlock()

	type response struct {
		XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ CompleteMultipartUploadResult"`
		Bucket  string   `xml:"Bucket"`
		Key     string   `xml:"Key"`
		ETag    string   `xml:"ETag"`
	}
	writeXML(w, http.StatusOK, response{Bucket: s.bucket, Key: key, ETag: computeETag(assembled)})
}

func (s *Server) handleListMultipartUploads(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	keyMarker := q.Get("key-marker")
	idMarker := q.Get("upload-id-marker")
	maxUploads := s.maxListUploads
	if raw := q.Get("max-uploads"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeXMLError(w, http.StatusBadRequest, "InvalidArgument", "invalid max-uploads")
			return
		}
		maxUploads = min(maxUploads, n)
	}

	type uploadItem struct {
		Key      string `xml:"Key"`
		UploadID string `xml:"UploadId"`
	}
	type response struct {
		XMLName            xml.Name     `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListMultipartUploadsResult"`
		Bucket             string       `xml:"Bucket"`
		KeyMarker          string       `xml:"KeyMarker,omitempty"`
		UploadIDMarker     string       `xml:"UploadIdMarker,omitempty"`
		NextKeyMarker      string       `xml:"NextKeyMarker,omitempty"`
		NextUploadIDMarker string       `xml:"NextUploadIdMarker,omitempty"`
		Prefix             string       `xml:"Prefix"`
		MaxUploads         int          `xml:"MaxUploads"`
		IsTruncated        bool         `xml:"IsTruncated"`
		Uploads            []uploadItem `xml:"Upload"`
	}

	s.mu.Lock()
	var all []uploadItem
	for _, id := range slices.Sorted(maps.Keys(s.uploads)) {
		up := s.uploads[id]
		if !strings.HasPrefix(up.key, prefix) {
			continue
		}
		all = append(all, uploadItem{Key: up.key, UploadID: up.uploadID})
	}
	s.mu.Unlock()

	slices.SortFunc(all, func(a, b uploadItem) int {
		if c := cmp.Compare(a.Key, b.Key); c != 0 {
			return c
		}
		return cmp.Compare(a.UploadID, b.UploadID)
	})
	var matched []uploadItem
	for _, u := range all {
		if keyMarker != "" && (u.Key < keyMarker || (u.Key == keyMarker && u.UploadID <= idMarker)) {
			continue
		}
		matched = append(matched, u)
	}

	resp := response{
		Bucket:         s.bucket,
		KeyMarker:      keyMarker,
		UploadIDMarker: idMarker,
		Prefix:         prefix,
		MaxUploads:     maxUploads,
	}
	if maxUploads > 0 && len(matched) > maxUploads {
		resp.IsTruncated = true
		resp.Uploads = matched[:maxUploads]
		last := matched[maxUploads-1]
		resp.NextKeyMarker = last.Key
		resp.NextUploadIDMarker = last.UploadID
	} else {
		resp.Uploads = matched
	}
	writeXML(w, http.StatusOK, resp)
}

func (s *Server) handleAbortMultipart(w http.ResponseWriter, key, uploadID string) {
	s.mu.Lock()
	up, ok := s.uploads[uploadID]
	if !ok || up.key != key {
		s.mu.Unlock()
		writeXMLError(w, http.StatusNotFound, "NoSuchUpload", "multipart upload does not exist")
		return
	}
	delete(s.uploads, uploadID)
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func parseByteRange(hdr string, size int64) (start, end int64, ok bool) {
	spec, found := strings.CutPrefix(hdr, "bytes=")
	if !found || strings.Contains(spec, ",") {
		return 0, 0, false
	}
	startStr, endStr, found := strings.Cut(spec, "-")
	if !found || size == 0 {
		return 0, 0, false
	}
	if startStr == "" {
		suffix, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false
		}
		if suffix >= size {
			return 0, size - 1, true
		}
		return size - suffix, size - 1, true
	}
	s, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || s < 0 || s >= size {
		return 0, 0, false
	}
	if endStr == "" {
		return s, size - 1, true
	}
	e, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || e < s {
		return 0, 0, false
	}
	return s, min(e, size-1), true
}

func computeETag(data []byte) string {
	sum := sha256.Sum256(data)
	return `"` + hex.EncodeToString(sum[:16]) + `"`
}

func writeXML(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, xml.Header)
	_ = xml.NewEncoder(w).Encode(v)
}

func writeXMLError(w http.ResponseWriter, status int, code, msg string) {
	type errResp struct {
		XMLName xml.Name `xml:"Error"`
		Code    string   `xml:"Code"`
		Message string   `xml:"Message"`
	}
	writeXML(w, status, errResp{Code: code, Message: msg})
}
