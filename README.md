# pm-musk-history

HTTP service that ingests Polymarket event markets (via Gamma) and stores best bid/ask top-of-book snapshots locally (as raw binary) using:

- `github.com/aszxqaz/pmclient` (Gamma + CLOB REST + CLOB market WebSocket)
- `github.com/aszxqaz/frac4` (quantize/encode prices on a fixed 1e-4 grid)
- `github.com/aszxqaz/appendlog` (length-framed binary append-only logs)

## Run

```bash
go run .
```

Environment variables (optional):

- `PORT` (default `8080`)
- `DATA_DIR` (default `./data`)
- `CHAIN_ID` (default `137`)
- `SYNC_EVERY_RECORDS` (default `100`)

## API

### Health

`GET /healthz`

- Response: plain text `ok`

### Start / Ingest an event

`POST /ingest?slug=<event-slug>[&reset=true|false]`

- `slug`: Polymarket event slug (example: `elon-musk-of-tweets-march-17-march-24`)
- `reset` (optional): when `true`, existing on-disk logs for this slug are deleted and recreated

Response (JSON):

```json
{
  "recordSize": 32,
  "slug": "<event-slug>",
  "status": "started|already-ingesting|started-but-resolution-not-finished",
  "tokenCount": 60
}
```

Notes:
- The server resolves `slug` -> event markets using Gamma's events endpoint.
- Some market tokens may have no CLOB orderbook (`404`) and are skipped.

### Read saved data so far

`GET /data?slug=<event-slug>[&limit=200][&raw=false]`

- `slug`: same event slug used in `/ingest`
- `limit` (optional, default `200`): number of latest records per market file to include in `records`
- `raw` (optional, default `false`):
  - `false`: decode and return the latest records
  - `true`: return the raw bytes payload (base64) for each market file

Response (JSON):

```json
{
  "slug": "<event-slug>",
  "nowMs": 1774010170097,
  "meta": {
    "slug": "<event-slug>",
    "recordSize": 32,
    "createdAt": "2026-03-20T15:35:51Z",
    "markets": [
      {
        "marketId": "1542910",
        "marketSlug": "elon-musk-of-tweets-march-17-march-24-0-19",
        "filename": "data/appendlog/<...>.active",
        "outcomeTokens": [
          { "tokenId": "...", "outcome": "Yes", "outcomeIndex": 0 },
          { "tokenId": "...", "outcome": "No", "outcomeIndex": 1 }
        ]
      }
    ]
  },
  "data": [
    {
      "marketId": "1542940",
      "marketSlug": "elon-musk-of-tweets-march-17-march-24-260-279",
      "file": "<appendlog filename component>",
      "recordLen": 32,
      "recordCount": 18,
      "records": [
        {
          "timestampMs": 1774010117633,
          "outcomeIndex": 1,
          "bid": { "priceFixed4": "0.0010", "size": 11760 },
          "ask": { "priceFixed4": "0.9990", "size": 58576 }
        }
      ],
      "bytesBase64": "..." // only when raw=true
    }
  ]
}
```

## Local storage layout

- `DATA_DIR/meta/<slug>.json`: resolved event -> markets mapping
- `DATA_DIR/appendlog/`: one append-only file per market (tweet-count level)
  - `<...>.active`: writer output
  - `<...>.closed`: published when the server receives `market_resolved` over the WebSocket

