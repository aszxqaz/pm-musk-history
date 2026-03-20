package main

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aszxqaz/appendlog"
	"github.com/aszxqaz/frac4"
	"github.com/aszxqaz/pmclient/clob"
	"github.com/aszxqaz/pmclient/gamma"
	"github.com/aszxqaz/pmclient/httpx"
	"github.com/aszxqaz/pmclient/ws"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	port := envDefault("PORT", "8080")
	addr := ":" + port

	dataDir := envDefault("DATA_DIR", "./data")
	appendlogDir := filepath.Join(dataDir, "appendlog")
	metaDir := filepath.Join(dataDir, "meta")

	chainID := envDefaultInt("CHAIN_ID", 137) // default: Polygon

	// Durability/visibility tradeoff: readers might see delayed writes if set to 0.
	syncEveryRecords := envDefaultUint64("SYNC_EVERY_RECORDS", 100)

	if err := os.MkdirAll(metaDir, 0o755); err != nil {
		log.Fatalf("mkdir meta dir: %v", err)
	}

	appendLog, err := appendlog.New(appendlog.Options{
		Dir: appendlogDir,
		Policy: appendlog.CommitPolicy{
			SyncEveryRecords: syncEveryRecords,
		},
		MaxRecordSize: 1024,
	})
	if err != nil {
		log.Fatalf("appendlog.New: %v", err)
	}

	manager := NewIngestManager(IngestManagerOptions{
		ChainID:              chainID,
		AppendLog:            appendLog,
		MetaDir:              metaDir,
		EventSlugKey:         "slug",
		RecordCodec:          BestBidAskCodec{},
		MaxOutcomesPerMarket: 16,
	})

	mux := http.NewServeMux()
	mux.HandleFunc("/ingest", manager.handleIngest)
	mux.HandleFunc("/data", manager.handleData)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()

	log.Printf("listening on http://localhost%s (DATA_DIR=%s)", addr, dataDir)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", err)
	}
}

func envDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envDefaultInt(key string, def int64) int64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	i, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return def
	}
	return i
}

func envDefaultUint64(key string, def uint64) uint64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	u, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return def
	}
	return u
}

// ---------------- Ingest manager ----------------

type IngestManagerOptions struct {
	ChainID int64

	AppendLog *appendlog.AppendLog
	MetaDir   string

	EventSlugKey string

	RecordCodec          BestBidAskCodec
	MaxOutcomesPerMarket int
}

type IngestManager struct {
	opts IngestManagerOptions

	mu     sync.Mutex
	active map[string]*IngestState
}

type IngestState struct {
	Slug string

	// tokenID -> where to append market-top records (plus stable outcome index).
	tokenIDToRef map[string]tokenRef

	// marketID -> appendlog filename (one file per market).
	marketIDToFilename map[string]string

	cancel context.CancelFunc
	done   chan struct{}

	recordCodec BestBidAskCodec
	reset       bool

	closedMu    sync.Mutex
	closedFiles map[string]struct{}
}

type tokenRef struct {
	Filename     string
	OutcomeIndex uint32
}

func NewIngestManager(opts IngestManagerOptions) *IngestManager {
	return &IngestManager{
		opts:   opts,
		active: make(map[string]*IngestState),
	}
}

func (m *IngestManager) handleIngest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	slug := strings.TrimSpace(r.URL.Query().Get(m.opts.EventSlugKey))
	if slug == "" {
		http.Error(w, "missing ?"+m.opts.EventSlugKey+"=", http.StatusBadRequest)
		return
	}

	reset := queryBool(r, "reset", false)

	// Important: do not tie ingestion lifetime to the request context.
	// The HTTP handler returns quickly, which would otherwise cancel the background ingest.
	_, status, err := m.startOrGet(context.Background(), slug, reset)
	if err != nil {
		http.Error(w, "start failed: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(status)
}

func (m *IngestManager) handleData(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	slug := strings.TrimSpace(r.URL.Query().Get(m.opts.EventSlugKey))
	if slug == "" {
		http.Error(w, "missing ?"+m.opts.EventSlugKey+"=", http.StatusBadRequest)
		return
	}

	limit := queryInt(r, "limit", 200)
	raw := queryBool(r, "raw", false)

	metaPath := filepath.Join(m.opts.MetaDir, slug+".json")
	meta, err := loadMeta(metaPath)
	if err != nil {
		http.Error(w, "no meta yet / load failed: "+err.Error(), http.StatusNotFound)
		return
	}

	type MarketData struct {
		MarketID   string `json:"marketId"`
		MarketSlug string `json:"marketSlug"`
		File       string `json:"file"`

		RecordLen   int `json:"recordLen"`
		RecordCount int `json:"recordCount"`

		Records     []Record `json:"records,omitempty"`
		BytesBase64 string   `json:"bytesBase64,omitempty"`
	}

	resp := struct {
		Slug  string       `json:"slug"`
		NowMs int64        `json:"nowMs"`
		Meta  EventMeta    `json:"meta"`
		Data  []MarketData `json:"data"`
	}{
		Slug:  slug,
		NowMs: time.Now().UnixMilli(),
		Meta:  meta,
	}

	for _, mk := range meta.Markets {
		payload, err := m.opts.AppendLog.Read(mk.Filename)
		if err != nil {
			http.Error(w, "appendlog.Read failed: "+err.Error(), http.StatusInternalServerError)
			return
		}

		td := MarketData{
			MarketID:    mk.MarketID,
			MarketSlug:  mk.MarketSlug,
			File:        mk.Filename,
			RecordLen:   meta.RecordSize,
			RecordCount: 0,
		}

		if raw {
			td.BytesBase64 = base64.StdEncoding.EncodeToString(payload)
			if meta.RecordSize > 0 {
				td.RecordCount = len(payload) / meta.RecordSize
			}
			resp.Data = append(resp.Data, td)
			continue
		}

		td.Records, err = decodeBestBidAskBytes(payload, m.opts.RecordCodec, limit)
		if err != nil {
			http.Error(w, "decode failed: "+err.Error(), http.StatusInternalServerError)
			return
		}
		td.RecordCount = len(payload) / meta.RecordSize
		resp.Data = append(resp.Data, td)
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (m *IngestManager) startOrGet(ctx context.Context, slug string, reset bool) (*IngestState, any, error) {
	m.mu.Lock()
	if st := m.active[slug]; st != nil {
		m.mu.Unlock()
		return st, map[string]any{"slug": slug, "status": "already-ingesting"}, nil
	}
	m.mu.Unlock()

	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	st := &IngestState{
		Slug:               slug,
		tokenIDToRef:       make(map[string]tokenRef),
		marketIDToFilename: make(map[string]string),
		cancel:             cancel,
		done:               done,
		recordCodec:        m.opts.RecordCodec,
		reset:              reset,
		closedFiles:        make(map[string]struct{}),
	}

	m.mu.Lock()
	m.active[slug] = st
	m.mu.Unlock()

	go func() {
		defer func() {
			close(done)
			m.mu.Lock()
			delete(m.active, slug)
			m.mu.Unlock()
		}()

		if err := m.ingestLoop(ctx, st); err != nil {
			log.Printf("[slug=%s] ingestLoop error: %v", slug, err)
		}
	}()

	// Wait a short time for meta to exist.
	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
	defer waitCancel()
	for {
		select {
		case <-waitCtx.Done():
			return st, map[string]any{"slug": slug, "status": "started-but-resolution-not-finished"}, nil
		default:
		}

		metaPath := filepath.Join(m.opts.MetaDir, slug+".json")
		if _, err := os.Stat(metaPath); err == nil {
			meta, err := loadMeta(metaPath)
			if err != nil {
				return st, map[string]any{"slug": slug, "status": "started-meta-load-failed", "err": err.Error()}, nil
			}
			return st, map[string]any{
				"slug":   slug,
				"status": "started",
				"tokenCount": func() int {
					n := 0
					for _, mk := range meta.Markets {
						n += len(mk.OutcomeTokens)
					}
					return n
				}(),
				"recordSize": meta.RecordSize,
			}, nil
		}
		time.Sleep(150 * time.Millisecond)
	}
}

func (m *IngestManager) ingestLoop(ctx context.Context, st *IngestState) error {
	log.Printf("[slug=%s] resolving Polymarket event markets...", st.Slug)
	resolved, err := resolveEventMarkets(ctx, m.opts.ChainID, st.Slug, m.opts.MaxOutcomesPerMarket)
	if err != nil {
		return err
	}
	if len(resolved.Markets) == 0 {
		return fmt.Errorf("no markets resolved for event slug %q (event->markets mapping may be wrong)", st.Slug)
	}

	tokenCount := 0
	st.tokenIDToRef = make(map[string]tokenRef)
	st.marketIDToFilename = make(map[string]string)
	for _, mk := range resolved.Markets {
		st.marketIDToFilename[mk.MarketID] = mk.Filename
		for _, ot := range mk.OutcomeTokens {
			tokenCount++
			st.tokenIDToRef[ot.TokenID] = tokenRef{
				Filename:     mk.Filename,
				OutcomeIndex: ot.OutcomeIndex,
			}
		}
	}

	metaPath := filepath.Join(m.opts.MetaDir, st.Slug+".json")
	// Reset logs when explicitly requested, or when our record payload schema changed
	// compared to what was persisted previously.
	reset := st.reset
	if !reset {
		if oldMeta, err := loadMeta(metaPath); err == nil {
			if oldMeta.RecordSize != resolved.RecordSize {
				reset = true
			}
		}
	}

	if reset {
		for _, mk := range resolved.Markets {
			if mk.Filename == "" {
				continue
			}
			// Best-effort delete; file may not exist yet.
			if err := m.opts.AppendLog.Remove(mk.Filename); err != nil && !errors.Is(err, appendlog.ErrFileNotFound) {
				return fmt.Errorf("appendlog.Remove(%s): %w", mk.Filename, err)
			}
		}
	}

	if err := saveMeta(metaPath, resolved); err != nil {
		return err
	}

	// With the newer appendlog versions, writer files must be created explicitly.
	if err := ensureMarketLogsCreated(m.opts.AppendLog, resolved.Markets); err != nil {
		return err
	}

	// Initial snapshot from CLOB REST: best bid/ask.
	clobClient, err := clob.NewClient(clob.ClientOptions{
		ChainID: m.opts.ChainID,
	})
	if err != nil {
		return err
	}

	log.Printf("[slug=%s] fetching initial orderbooks (%d outcome tokens)...", st.Slug, tokenCount)
	if err := fetchInitialSnapshots(ctx, clobClient, resolved.Markets, m.opts.AppendLog, m.opts.RecordCodec); err != nil {
		return err
	}

	log.Printf("[slug=%s] starting websocket subscriptions...", st.Slug)
	return streamBooks(ctx, m.opts.AppendLog, st, m.opts.RecordCodec)
}

// Resolve event slug -> markets -> per-outcome token IDs.
// Implementation uses Gamma's /events endpoint (Polymarket event JSON),
// then fetches each market by ID to extract outcomes + clobTokenIds.
func resolveEventMarkets(ctx context.Context, chainID int64, eventSlug string, maxOutcomesPerMarket int) (EventMeta, error) {
	_ = chainID

	g := gamma.NewClient(nil)
	ev, err := fetchEventBySlug(ctx, g, eventSlug)
	if err != nil {
		return EventMeta{}, err
	}
	if len(ev.Markets) == 0 {
		return EventMeta{}, fmt.Errorf("event %q has no markets", eventSlug)
	}

	var markets []MarketMeta
	for _, mref := range ev.Markets {
		mkt, err := g.GetMarketByID(ctx, mref.ID, gamma.GetMarketParams{})
		if err != nil {
			return EventMeta{}, fmt.Errorf("gamma GetMarketByID(%s): %w", mref.ID, err)
		}
		if mkt == nil {
			continue
		}

		outcomes, err := mkt.OutcomesList()
		if err != nil {
			return EventMeta{}, fmt.Errorf("gamma market %s outcomes decode: %w", mkt.ID, err)
		}
		tokenIDs, err := mkt.ClobTokenIDsList()
		if err != nil {
			return EventMeta{}, fmt.Errorf("gamma market %s clobTokenIds decode: %w", mkt.ID, err)
		}
		if len(outcomes) == 0 || len(tokenIDs) == 0 {
			continue
		}

		n := minInt(len(outcomes), len(tokenIDs))
		if maxOutcomesPerMarket > 0 && n > maxOutcomesPerMarket {
			n = maxOutcomesPerMarket
		}

		outcomeTokens := make([]OutcomeTokenMeta, 0, n)
		for i := 0; i < n; i++ {
			tokenID := strings.TrimSpace(tokenIDs[i])
			if tokenID == "" {
				continue
			}
			outcomeTokens = append(outcomeTokens, OutcomeTokenMeta{
				TokenID:      tokenID,
				Outcome:      strings.TrimSpace(outcomes[i]),
				OutcomeIndex: uint32(i),
			})
		}

		if len(outcomeTokens) == 0 {
			continue
		}

		markets = append(markets, MarketMeta{
			MarketID:      mkt.ID,
			MarketSlug:    mkt.Slug,
			Filename:      buildAppendLogFilename(eventSlug, mkt.Slug, mkt.ID),
			OutcomeTokens: outcomeTokens,
		})
	}

	return EventMeta{
		Slug:       strings.TrimSpace(eventSlug),
		RecordSize: BestBidAskCodec{}.RecordSizeBytes(),
		CreatedAt:  time.Now(),
		Markets:    markets,
	}, nil
}

func fetchEventBySlug(ctx context.Context, g *gamma.Client, eventSlug string) (*gamma.Event, error) {
	base := strings.TrimRight(g.BaseURL, "/")
	urls := []string{
		base + "/events?slug=" + url.QueryEscape(eventSlug),
		base + "/events/slug/" + url.PathEscape(eventSlug),
	}

	var lastErr error
	for _, u := range urls {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			lastErr = err
			continue
		}

		resp, err := g.HTTP.Do(req)
		if err != nil {
			lastErr = err
			continue
		}

		var raw json.RawMessage
		decodeErr := func() error {
			defer resp.Body.Close()
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				return fmt.Errorf("gamma events status %s", resp.Status)
			}
			if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
				return fmt.Errorf("decode response: %w", err)
			}
			return nil
		}()
		if decodeErr != nil {
			lastErr = decodeErr
			continue
		}

		// Common response shape: [ { ...event... } ]
		var arr []gamma.Event
		if err := json.Unmarshal(raw, &arr); err == nil && len(arr) > 0 {
			ev := arr[0]
			return &ev, nil
		}

		// Alternate response shape: { ...event... }
		var ev gamma.Event
		if err := json.Unmarshal(raw, &ev); err == nil && ev.ID != "" {
			return &ev, nil
		}

		lastErr = fmt.Errorf("no matching event in response from %s", u)
	}

	if lastErr == nil {
		lastErr = errors.New("event not found")
	}
	return nil, fmt.Errorf("fetch event by slug %q: %w", eventSlug, lastErr)
}

type ListMarketsAttempt struct {
	Limit    int
	MaxPages int
	Active   *bool
	Closed   *bool
	RawQuery url.Values
}

func listMarketsPaginated(ctx context.Context, g *gamma.Client, attempt ListMarketsAttempt) ([]gamma.Market, error) {
	if attempt.Limit <= 0 {
		attempt.Limit = 1000
	}
	if attempt.MaxPages <= 0 {
		attempt.MaxPages = 1
	}

	var all []gamma.Market
	offset := 0
	for page := 0; page < attempt.MaxPages; page++ {
		mkts, err := g.ListMarkets(ctx, gamma.ListMarketsParams{
			Limit:    attempt.Limit,
			Offset:   offset,
			Active:   attempt.Active,
			Closed:   attempt.Closed,
			RawQuery: attempt.RawQuery,
		})
		if err != nil {
			return nil, err
		}
		if len(mkts) == 0 {
			break
		}
		all = append(all, mkts...)
		offset += attempt.Limit
	}
	return all, nil
}

func fetchInitialSnapshots(
	ctx context.Context,
	clobClient *clob.Client,
	markets []MarketMeta,
	a *appendlog.AppendLog,
	codec BestBidAskCodec,
) error {
	type snap struct {
		tokenID      string
		filename     string
		outcomeIndex uint32
	}

	var snaps []snap
	for _, mk := range markets {
		for _, ot := range mk.OutcomeTokens {
			snaps = append(snaps, snap{
				tokenID:      ot.TokenID,
				filename:     mk.Filename,
				outcomeIndex: ot.OutcomeIndex,
			})
		}
	}

	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup

	for _, s := range snaps {
		s := s
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()

			book, err := clobClient.GetOrderBook(ctx, s.tokenID)
			if err != nil {
				if isNoOrderbook404(err) {
					// Some event-derived token_ids may not have an orderbook on CLOB.
					// Skip them and continue ingesting the rest.
					return
				}
				log.Printf("initial snapshot /book failed token_id=%s: %v", s.tokenID, err)
				return
			}

			rec, err := codec.EncodeFromClobOrderBook(book, s.outcomeIndex)
			if err != nil {
				log.Printf("initial snapshot encode failed token_id=%s: %v", s.tokenID, err)
				return
			}
			if err := a.Append(s.filename, rec); err != nil {
				// Best-effort retry: if log wasn't created for some reason, try Create then Append once.
				if errors.Is(err, appendlog.ErrFileNotFound) {
					_ = a.Create(s.filename)
					if err2 := a.Append(s.filename, rec); err2 == nil {
						return
					}
				}
				log.Printf("initial snapshot append failed filename=%s: %v", s.filename, err)
				return
			}
		}()
	}

	wg.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return nil
}

func ensureMarketLogsCreated(a *appendlog.AppendLog, markets []MarketMeta) error {
	seen := make(map[string]struct{}, len(markets))
	for _, mk := range markets {
		if mk.Filename == "" {
			continue
		}
		if _, ok := seen[mk.Filename]; ok {
			continue
		}
		seen[mk.Filename] = struct{}{}

		// New appendlog versions require Create() before first Append().
		if err := a.Create(mk.Filename); err != nil {
			if errors.Is(err, appendlog.ErrFileAlreadyExists) {
				continue
			}
			return fmt.Errorf("appendlog.Create(%s): %w", mk.Filename, err)
		}
	}
	return nil
}

func streamBooks(ctx context.Context, a *appendlog.AppendLog, st *IngestState, codec BestBidAskCodec) error {
	wsCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	tokenIDs := make([]string, 0, len(st.tokenIDToRef))
	for tokenID := range st.tokenIDToRef {
		tokenIDs = append(tokenIDs, tokenID)
	}
	if len(tokenIDs) == 0 {
		return nil
	}

	wsClient, err := ws.DialMarket(wsCtx, "")
	if err != nil {
		return fmt.Errorf("ws.DialMarket: %w", err)
	}
	defer func() { _ = wsClient.Close() }()

	// Subscribe with chunking; pmclient subscribe payload supports multiple assets.
	const chunkSize = 40
	first := true
	// Ensure we get immediate "book" messages after subscribing; otherwise
	// the websocket may not emit until the book changes.
	initialDump := true
	level := 2
	customFeatureEnabled := true
	for i := 0; i < len(tokenIDs); i += chunkSize {
		end := minInt(i+chunkSize, len(tokenIDs))
		chunk := tokenIDs[i:end]
		if first {
			if err := wsClient.Subscribe(wsCtx, ws.MarketSubscribeRequest{
				AssetsIDs:            chunk,
				Type:                 "market",
				InitialDump:          &initialDump,
				Level:                &level,
				CustomFeatureEnabled: &customFeatureEnabled,
			}); err != nil {
				return fmt.Errorf("ws subscribe: %w", err)
			}
			first = false
			continue
		}
		if err := wsClient.UpdateSubscription(wsCtx, ws.MarketSubscriptionUpdateRequest{
			Operation:            "subscribe",
			AssetsIDs:            chunk,
			Level:                &level,
			CustomFeatureEnabled: &customFeatureEnabled,
		}); err != nil {
			return fmt.Errorf("ws update subscription: %w", err)
		}
	}

	for {
		select {
		case <-wsCtx.Done():
			return nil
		case err := <-wsClient.Errors():
			if err != nil {
				return err
			}
		case ev, ok := <-wsClient.Events():
			if !ok {
				return nil
			}
			switch ev.EventType {
			case "book":
				bookEv, err := ev.DecodeBook()
				if err != nil {
					continue
				}
				ref, ok := st.tokenIDToRef[bookEv.AssetID]
				if !ok {
					continue
				}

				if st.isFileClosed(ref.Filename) {
					continue
				}

				rec, err := codec.EncodeFromWsBookEvent(bookEv, ref.OutcomeIndex)
				if err != nil {
					continue
				}
				if err := a.Append(ref.Filename, rec); err != nil {
					// Best-effort retry with explicit Create for newer appendlog versions.
					if errors.Is(err, appendlog.ErrFileNotFound) {
						_ = a.Create(ref.Filename)
						if err2 := a.Append(ref.Filename, rec); err2 == nil {
							continue
						}
					}
					// Don't abort the whole ingest if a single market append fails.
					log.Printf("ws append failed filename=%s: %v", ref.Filename, err)
					continue
				}
			case "market_resolved":
				var mr ws.MarketResolvedEvent
				if err := json.Unmarshal(ev.Raw, &mr); err != nil {
					continue
				}
				filename := st.marketIDToFilename[mr.Market]
				if filename == "" {
					continue
				}
				log.Printf("[slug=%s] market_resolved market=%s filename=%s", st.Slug, mr.Market, filename)
				st.closeFileOnce(a, filename)
			default:
				continue
			}
		}
	}
}

func (st *IngestState) isFileClosed(filename string) bool {
	st.closedMu.Lock()
	defer st.closedMu.Unlock()
	_, ok := st.closedFiles[filename]
	return ok
}

func (st *IngestState) closeFileOnce(a *appendlog.AppendLog, filename string) {
	st.closedMu.Lock()
	if _, ok := st.closedFiles[filename]; ok {
		st.closedMu.Unlock()
		return
	}
	st.closedFiles[filename] = struct{}{}
	st.closedMu.Unlock()

	// Close publishes the .closed marker and stops the writer for this process.
	if err := a.Close(filename); err != nil {
		// Don't let a single close failure crash the whole ingest.
		log.Printf("appendlog Close(%s) failed: %v", filename, err)
	}
}

// ---------------- Best bid/ask record codec ----------------

// BestBidAskCodec encodes a fixed-size record of:
// [timestampMs(uint64 LE)][outcomeIndex(uint32 LE)][bidPrice(frac4 uint16 LE)][bidSize(uint64 LE)][askPrice(frac4 uint16 LE)][askSize(uint64 LE)]
type BestBidAskCodec struct{}

func (BestBidAskCodec) RecordSizeBytes() int { return 8 + 4 + 2 + 8 + 2 + 8 }

func (c BestBidAskCodec) EncodeFromWsBookEvent(book *ws.BookEvent, outcomeIndex uint32) ([]byte, error) {
	if book == nil {
		return nil, errors.New("nil book")
	}

	var bestBid ws.PriceLevel
	var bestAsk ws.PriceLevel
	hasBid := len(book.Bids) > 0
	hasAsk := len(book.Asks) > 0
	if hasBid {
		bestBid = book.Bids[0]
	}
	if hasAsk {
		bestAsk = book.Asks[0]
	}

	timestampMs, err := parseInt64(book.Timestamp)
	if err != nil {
		timestampMs = 0
	}

	var bidPrice frac4.Value
	var askPrice frac4.Value
	var bidSize uint64
	var askSize uint64
	if hasBid {
		bidPrice, _ = parseFrac4FromString(bestBid.Price)
		bidSize = parseUintBestEffort(bestBid.Size)
	}
	if hasAsk {
		askPrice, _ = parseFrac4FromString(bestAsk.Price)
		askSize = parseUintBestEffort(bestAsk.Size)
	}

	rec := make([]byte, c.RecordSizeBytes())
	pos := 0
	binary.LittleEndian.PutUint64(rec[pos:pos+8], uint64(timestampMs))
	pos += 8

	binary.LittleEndian.PutUint32(rec[pos:pos+4], outcomeIndex)
	pos += 4

	bidBytes, _ := bidPrice.MarshalBinary()
	copy(rec[pos:pos+2], bidBytes)
	pos += 2
	binary.LittleEndian.PutUint64(rec[pos:pos+8], bidSize)
	pos += 8

	askBytes, _ := askPrice.MarshalBinary()
	copy(rec[pos:pos+2], askBytes)
	pos += 2
	binary.LittleEndian.PutUint64(rec[pos:pos+8], askSize)
	return rec, nil
}

func (c BestBidAskCodec) EncodeFromClobOrderBook(book *clob.OrderBookSummary, outcomeIndex uint32) ([]byte, error) {
	if book == nil {
		return nil, errors.New("nil book")
	}

	var bestBid *clob.OrderLevel
	var bestAsk *clob.OrderLevel
	if len(book.Bids) > 0 {
		bestBid = &book.Bids[0]
	}
	if len(book.Asks) > 0 {
		bestAsk = &book.Asks[0]
	}

	timestampMs, err := parseInt64(book.Timestamp)
	if err != nil {
		timestampMs = time.Now().UnixMilli()
	}

	var bidPrice frac4.Value
	var askPrice frac4.Value
	var bidSize uint64
	var askSize uint64
	if bestBid != nil {
		bidPrice, _ = parseFrac4FromString(bestBid.Price)
		bidSize = parseUintBestEffort(bestBid.Size)
	}
	if bestAsk != nil {
		askPrice, _ = parseFrac4FromString(bestAsk.Price)
		askSize = parseUintBestEffort(bestAsk.Size)
	}

	rec := make([]byte, c.RecordSizeBytes())
	pos := 0
	binary.LittleEndian.PutUint64(rec[pos:pos+8], uint64(timestampMs))
	pos += 8

	binary.LittleEndian.PutUint32(rec[pos:pos+4], outcomeIndex)
	pos += 4

	bidBytes, _ := bidPrice.MarshalBinary()
	copy(rec[pos:pos+2], bidBytes)
	pos += 2
	binary.LittleEndian.PutUint64(rec[pos:pos+8], bidSize)
	pos += 8

	askBytes, _ := askPrice.MarshalBinary()
	copy(rec[pos:pos+2], askBytes)
	pos += 2
	binary.LittleEndian.PutUint64(rec[pos:pos+8], askSize)
	return rec, nil
}

type Record struct {
	TimestampMs  int64     `json:"timestampMs"`
	OutcomeIndex uint32    `json:"outcomeIndex"`
	Bid          SidePrice `json:"bid"`
	Ask          SidePrice `json:"ask"`
}

type SidePrice struct {
	PriceFixed4 string `json:"priceFixed4"`
	Size        uint64 `json:"size"`
}

func decodeBestBidAskBytes(payload []byte, codec BestBidAskCodec, limit int) ([]Record, error) {
	recordLen := codec.RecordSizeBytes()
	if recordLen <= 0 {
		return nil, errors.New("invalid recordLen")
	}
	if len(payload) < recordLen {
		return nil, nil
	}

	count := len(payload) / recordLen
	if count <= 0 {
		return nil, nil
	}
	if limit <= 0 || limit > count {
		limit = count
	}

	start := count - limit
	out := make([]Record, 0, limit)
	for i := start; i < count; i++ {
		pos := i * recordLen
		timestamp := int64(binary.LittleEndian.Uint64(payload[pos : pos+8]))
		pos += 8

		outcomeIndex := binary.LittleEndian.Uint32(payload[pos : pos+4])
		pos += 4

		bidScaled := binary.LittleEndian.Uint16(payload[pos : pos+2])
		pos += 2
		bidSize := binary.LittleEndian.Uint64(payload[pos : pos+8])
		pos += 8

		askScaled := binary.LittleEndian.Uint16(payload[pos : pos+2])
		pos += 2
		askSize := binary.LittleEndian.Uint64(payload[pos : pos+8])

		bidPrice, err := frac4.FromScaled(bidScaled)
		if err != nil {
			bidPrice = frac4.MustFromScaled(0)
		}
		askPrice, err := frac4.FromScaled(askScaled)
		if err != nil {
			askPrice = frac4.MustFromScaled(0)
		}

		out = append(out, Record{
			TimestampMs:  timestamp,
			OutcomeIndex: outcomeIndex,
			Bid:          SidePrice{PriceFixed4: bidPrice.StringFixed4(), Size: bidSize},
			Ask:          SidePrice{PriceFixed4: askPrice.StringFixed4(), Size: askSize},
		})
	}
	return out, nil
}

func parseFrac4FromString(s string) (frac4.Value, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return frac4.MustFromScaled(0), nil
	}
	if v, err := frac4.Parse(s); err == nil {
		return v, nil
	}

	// Fallback: quantize by float rounding (handles >4 fractional digits).
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return frac4.MustFromScaled(0), err
	}
	if f < 0 {
		f = 0
	}
	if f > 1 {
		f = 1
	}
	return frac4.FromFloat64(f)
}

func parseUintBestEffort(s string) uint64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	if u, err := strconv.ParseUint(s, 10, 64); err == nil {
		return u
	}
	// Best-effort fallback for decimal strings.
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0
	}
	if f < 0 {
		return 0
	}
	if f > math.MaxUint64 {
		return math.MaxUint64
	}
	return uint64(math.Round(f))
}

func parseInt64(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("empty int")
	}
	return strconv.ParseInt(s, 10, 64)
}

func isNoOrderbook404(err error) bool {
	if err == nil {
		return false
	}
	var he *httpx.HTTPError
	if errors.As(err, &he) {
		return he.StatusCode == http.StatusNotFound
	}
	// Best-effort fallback for non-typed wrapper errors.
	return strings.Contains(err.Error(), "No orderbook exists")
}

// ---------------- Meta persistence ----------------

type EventMeta struct {
	Slug       string    `json:"slug"`
	RecordSize int       `json:"recordSize"`
	CreatedAt  time.Time `json:"createdAt"`

	// Markets are the per-tweet-count-level files.
	Markets []MarketMeta `json:"markets"`
}

type MarketMeta struct {
	MarketID   string `json:"marketId"`
	MarketSlug string `json:"marketSlug"`

	// The appendlog logical filename component (<MetaDir>/<File>.active is managed by appendlog).
	Filename string `json:"filename"`

	OutcomeTokens []OutcomeTokenMeta `json:"outcomeTokens"`
}

type OutcomeTokenMeta struct {
	TokenID string `json:"tokenId"`
	Outcome string `json:"outcome"`

	// Stable index within the market outcomes list.
	OutcomeIndex uint32 `json:"outcomeIndex"`
}

func saveMeta(path string, meta EventMeta) error {
	metaBytes, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, metaBytes, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func loadMeta(path string) (EventMeta, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return EventMeta{}, err
	}
	var meta EventMeta
	if err := json.Unmarshal(b, &meta); err != nil {
		return EventMeta{}, err
	}
	return meta, nil
}

func buildAppendLogFilename(eventSlug, marketSlug, marketID string) string {
	eventSlug = sanitizeFilename(eventSlug)
	marketSlug = sanitizeFilename(marketSlug)
	marketID = sanitizeFilename(marketID)

	base := eventSlug + "__" + marketSlug
	if base == "" {
		base = "event"
	}
	if len(base) > 80 {
		base = base[:80]
	}
	// appendlog requires a single component; keep marketID suffix for uniqueness.
	return base + "__" + marketID
}

func sanitizeFilename(s string) string {
	s = strings.TrimSpace(s)
	s = strings.ReplaceAll(s, " ", "-")
	s = strings.ReplaceAll(s, "/", "_")
	s = strings.ReplaceAll(s, "\\", "_")
	s = strings.ReplaceAll(s, ":", "_")
	s = strings.ReplaceAll(s, "?", "_")
	s = strings.ReplaceAll(s, "&", "_")
	if s == "" {
		return "_"
	}
	return s
}

// ---------------- Query utils ----------------

func queryInt(r *http.Request, key string, def int) int {
	v := strings.TrimSpace(r.URL.Query().Get(key))
	if v == "" {
		return def
	}
	i, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return i
}

func queryBool(r *http.Request, key string, def bool) bool {
	v := strings.TrimSpace(r.URL.Query().Get(key))
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
