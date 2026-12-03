# AIOStreams Addon Architecture

Research notes on how AIOStreams addons work, from the official docs.
Sources:

- Addon development guide: https://docs.aiostreams.viren070.me/guides/addon-development/
- Addon protocol reference: https://docs.aiostreams.viren070.me/reference/addon-protocol/
- AIOStreams repo: https://github.com/Viren070/AIOStreams

*Researched 2026-11-15.*

## Core concept

An addon is **a web service that answers a few JSON routes**. AIOStreams adds an
addon by its manifest URL, exactly as Stremio does — so an addon written for
AIOStreams is also a normal Stremio addon, and vice versa. There is no specific
programming language requirement for the protocol itself: any language can
implement it, as long as it serves the JSON routes. (The official SDK is
TypeScript; see `01_addon_sdk.md`.)

AIOStreams itself is a TypeScript monorepo (pnpm workspaces, Docker deployment,
Node 22+ for development).

## Routes

Every route is a `GET` of a `.json` path under the addon's base URL (the
manifest URL without `manifest.json`):

| Path | Answer |
| --- | --- |
| `/manifest.json` | What the addon is and serves |
| `/catalog/{type}/{id}.json`, `/catalog/{type}/{id}/{extra}.json` | `{ "metas": [...] }` |
| `/meta/{type}/{id}.json` | `{ "meta": {...} }` |
| `/stream/{type}/{id}.json` | `{ "streams": [...] }` |
| `/subtitles/{type}/{id}/{extra}.json` | `{ "subtitles": [...] }` |
| `/addon_catalog/{type}/{id}.json` | `{ "addons": [...] }` |
| `/watch_state/...` | Watch state (AIOStreams only) |

Notes:

- Each path part is URL-encoded.
- An episode id is `{show}:{season}:{episode}`, e.g. `tt0903747:3:7`.
- `{extra}` holds a catalog's options as a query string, e.g.
  `search=tom%20%26%20jerry&skip=100` — split on `&` and `=` **before**
  decoding each part, or values containing `&` come apart.

## The manifest

```json
{
  "id": "com.example.hello",
  "version": "1.0.0",
  "name": "Hello",
  "description": "Streams for a few films.",
  "types": ["movie", "series"],
  "idPrefixes": ["tt"],
  "resources": ["stream", { "name": "meta", "types": ["series"], "idPrefixes": ["hello:"] }],
  "catalogs": [{ "type": "series", "id": "new", "name": "New", "extra": [{ "name": "skip" }] }],
  "behaviorHints": { "configurable": true, "configurationRequired": false }
}
```

| Field | Meaning |
| --- | --- |
| `id` | Stays the same for the addon's whole life |
| `version` | Semver, e.g. `1.0.0`. Stremio won't install an addon whose version doesn't parse |
| `types` | The content types the addon serves (`movie`, `series`, `channel`, `person`, …) |
| `idPrefixes` | Only ids starting with one of these are requested. Omit to be asked for every id |
| `resources` | What the addon answers. An object entry narrows a resource to its own `types`/`idPrefixes` |
| `catalogs` | The catalogs it lists, each with the `extra` options it takes |
| `behaviorHints` | `configurable` offers a configure page; `configurationRequired` means the addon can't work until configured |

## Configuration (important pattern)

Neither Stremio nor AIOStreams sends an addon the user's settings, so
everything travels **in the URL**: the settings go in the first path segment,
and every request carries them:

```
https://addon.example/{config}/manifest.json
https://addon.example/{config}/stream/movie/tt1375666.json
```

- The URL is the user's credential: whoever has it uses the addon as them.
  Encrypt (not just encode) API keys/passwords in it.
- Keep the encryption key fixed — changing it breaks every URL made with it.
- Serve the settings page at `/configure` (and `/{config}/configure` for
  changing them). Stremio's configure button opens it; AIOStreams users paste
  the manifest URL it gives them.

## Answering conventions

- **Nothing found:** answer an empty list, e.g. `{ "streams": [] }`.
  AIOStreams shows any error status in the stream list as a *failed addon*.
- **Unknown meta:** answer 404; AIOStreams asks the next addon with metadata
  for that id.
- **Timeout:** AIOStreams waits 7 seconds for an addon by default, then moves
  on. Users can change it in the addon's Timeout option, within instance limits.
- **CORS:** send `Access-Control-Allow-Origin: *`. Stremio's web apps fetch
  addons from the browser; AIOStreams fetches them from its server.
- **Caching:** send a `Cache-Control` header for cacheable answers. AIOStreams
  caches for times its operator sets, whatever the header says.

## Validation (both clients check answers)

- An entry in `metas`, `streams`, `subtitles` or `addons` that doesn't fit the
  protocol is **left out**; the rest still show.
- A `meta` that doesn't fit **fails as a whole**. In Stremio, a
  `poster`/`background`/`logo` that isn't a full URL, or a `released` that
  isn't a date-time with zone (`2010-07-16T00:00:00Z`) or epoch milliseconds,
  is enough to fail it.
- Archive parts in `rarUrls`, `zipUrls`, `7zipUrls`, `tgzUrls`, `tarUrls` are
  `[url, bytes]` pairs; any other shape drops the stream.

## Trying an addon in your own AIOStreams instance

1. Start the addon and open its manifest URL in a browser to check it answers.
2. In AIOStreams: **Addons → Installed → Add by URL** → paste the manifest URL.
3. **Save & Install** → **Save**.
4. Streams appear among the others, filtered/sorted/formatted by your settings.
   The addon's **Format Passthrough** option keeps its own names/descriptions;
   **Result Passthrough** keeps every result past your filters.

Networking notes for a self-hosted instance:

- A self-hosted instance can reach an addon on `localhost` or on the same
  Docker network.
- Inside a container, `localhost` is the container itself — use the host
  address or `host.docker.internal`.
- A public instance can't reach your machine, and many refuse private
  addresses; use a public URL (e.g. `cloudflared tunnel --url
  http://localhost:7000`).

## Hosting

- Any host that runs a web server works: Render, Railway, Fly.io, a VPS,
  Docker, or Cloudflare Workers.
- **Serve over HTTPS** — browsers block an `http` addon from Stremio's web app.
- Free plans that put idle services to sleep are a poor fit (Render's free
  web services sleep after 15 min and take ~1 min to wake — far longer than
  AIOStreams waits). Cloudflare Workers' free plan has no such wait.
- **Keep the URL stable.** Users install the exact manifest URL, so moving the
  addon means every user adds it again.

## Playback and history reporting

- **AIOStreams** sends playback from its apps and Jellyfin clients through the
  `watch_state` resource, and reads an addon's watch history back the same way.
- **Stremio** sends its own playback to addons that declare the `player`
  resource (`/player/{type}/{videoId}/action=start&currentTime=…&duration=….json`,
  times in ms). Its `library` resource gets `libraryAdd`, `libraryRemove`,
  `watched`, `unwatched` (with videos in `videoId`, comma-separated).
  AIOStreams does *not* pass these on — an addon only gets them when installed
  in Stremio itself.

## AIOStreams addon protocol extensions (beyond Stremio)

Optional extensions AIOStreams reads; Stremio ignores them all, so an addon
using them stays a valid Stremio addon. Mostly used when AIOStreams serves
addons to Jellyfin clients.

| Extension | What it is |
| --- | --- |
| [Metadata](https://docs.aiostreams.viren070.me/reference/addon-protocol/metadata/) | Extra meta/video/catalog fields: provider ids, credits/people, taglines, ratings, studios, seasons, catalog library art |
| [Collections](https://docs.aiostreams.viren070.me/reference/addon-protocol/collections/) | A `collection` block turning a meta into a group of movies/shows (BoxSet in Jellyfin) |
| [People](https://docs.aiostreams.viren070.me/reference/addon-protocol/people/) | Person metas with bio + filmography, and people search |
| [Similar titles](https://docs.aiostreams.viren070.me/reference/addon-protocol/similar/) | A `similar` catalog extra for More Like This |
| [Streams](https://docs.aiostreams.viren070.me/reference/addon-protocol/streams/) | Service/cache state, seeders, indexer, age, duration, season pack folders |
| [Live TV](https://docs.aiostreams.viren070.me/reference/addon-protocol/live-tv/) | Channel catalogs, channel numbers, programme guides |
| [Subtitles](https://docs.aiostreams.viren070.me/reference/addon-protocol/subtitles/) | Subtitle titles, forced/HI flags |
| [Watch state](https://docs.aiostreams.viren070.me/reference/addon-protocol/watch-state/) | The `watch_state` resource |

Metadata extensions most relevant to a film festival catalog (full details in
`02_filmfestio_catalog_ideas.md`):

- Catalog entries and metas accept `ids` (provider ids), `landscapePoster`,
  `originalTitle`, `tagline`, `people`, `certification`, `criticRating`,
  `ratings` (incl. `letterboxd` on a 5-point scale), `studios`, `networks`,
  `countries`, `tags`, `collection`, `trailers`.
- A manifest `catalog` can carry `poster` and `background` — shown as the
  library tile/backdrop in Jellyfin clients.
- Put these fields on **catalog entries** too where possible: lists are built
  without opening each title.
