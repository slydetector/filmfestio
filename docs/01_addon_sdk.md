# @aiostreams/addon-sdk

The official SDK for building AIOStreams/Stremio addons.
Sources:

- Repo: https://github.com/AIOStreams/addon-sdk
- README: https://github.com/AIOStreams/addon-sdk#readme
- Addon development guide: https://docs.aiostreams.viren070.me/guides/addon-development/
- Examples: https://github.com/AIOStreams/addon-sdk/tree/main/examples
  (`catalog`, `tmdb`, `tracker`, `cloudflare-worker`)

*Researched 2026-11-15.*

## What it is

`@aiostreams/addon-sdk` — build addons for AIOStreams and Stremio in
TypeScript. It covers **every field** of the AIOStreams addon protocol (extended
metadata, people, collections, archive and usenet sources, watch state) plus
the Stremio fields those build on.

It works with web-standard `Request`/`Response` objects, so **one addon runs
unchanged on Node, Bun, Deno, Cloudflare Workers** — anything that speaks
`fetch`.

Requires Node 22+ (or Bun / Deno / a Workers runtime).

```
npm install @aiostreams/addon-sdk zod
```

zod 4 is used in the examples; any Standard Schema library works for
configuration and environment variables.

The SDK handles:

- routing, CORS and cache headers
- configuration in the URL, optionally encrypted
- a configure page generated from your config schema
- environment variables
- structured logging
- checking responses against what clients accept

## Quick start

```ts
import { defineAddon } from '@aiostreams/addon-sdk';
import { serve } from '@aiostreams/addon-sdk/node';

const addon = defineAddon({
  manifest: {
    id: 'com.example.hello',
    version: '1.0.0',
    name: 'Hello',
    types: ['movie'],
    idPrefixes: ['tt'],
    resources: ['stream'],
  },
  stream: ({ id }) => {
    if (id !== 'tt1375666') return { streams: [] };
    return {
      streams: [
        { name: 'Example\n1080p', url: 'https://cdn.example.com/inception.mkv' },
      ],
      cacheMaxAge: 3600,
    };
  },
});

await serve(addon); // PORT, or 7000
```

Open `http://localhost:7000` for the addon's page and its link, then add the
link to AIOStreams as a custom addon.

Every handler and response is typed from the protocol schemas. When the
definition and manifest disagree, `defineAddon` throws an
`AddonDefinitionError` at startup (e.g. a resource with no handler, a handler
the manifest doesn't declare, catalogs without the `catalog` resource).

## Handlers

| Handler | Path | Arguments (besides `config`, `request`, `log`) | Answer |
| --- | --- | --- | --- |
| `catalog` | `/catalog/{type}/{id}/{extra}.json` | `type`, `id`, `extra`, `rawExtra` | `{ metas }` |
| `meta` | `/meta/{type}/{id}.json` | `type`, `id` | `{ meta }`, or `null` for 404 |
| `stream` | `/stream/{type}/{id}.json` | `type`, `id` | `{ streams }` |
| `subtitles` | `/subtitles/{type}/{id}/{extra}.json` | `type`, `id`, `extra` | `{ subtitles }` |
| `addonCatalog` | `/addon_catalog/{type}/{id}.json` | `type`, `id` | `{ addons }` |
| `player` | `/player/{type}/{id}/{extra}.json` | `type`, `id`, `action`, `currentTime`, `duration` | nothing |
| `library` | `/library/{type}/{id}/{extra}.json` | `type`, `id`, `action`, `videoIds` | nothing |
| `watchState` | `/watch_state/push/…`, `/watch_state/pull.json` | see below | see below |

- Paths and extras are decoded once, in the right order: ids containing `:` or
  `/` and searches containing `&` arrive intact.
- Extras are parsed: `skip` and `videoSize` become numbers; a bad value is a
  400 before the handler runs. `rawExtra` keeps every value as a
  `URLSearchParams`.
- Answers can carry cache hints: `cacheMaxAge`, `staleRevalidate`,
  `staleError` (seconds) → `Cache-Control` header.
- Any resource can answer `{ redirect: url }` for a 307.

### Errors

- Throw `AddonError` to answer with a status and message:

  ```ts
  import { AddonError } from '@aiostreams/addon-sdk';
  throw new AddonError(429, 'Upstream is rate limiting us', { retryAfter: 30 });
  ```

- `notFound()` is shorthand for a 404.
- For "nothing for this title", answer an empty list (`{ streams: [] }`).
- Any other error → plain 500; the client never sees its message; it goes to
  your logs with stack and cause.

## Configuration

Give `config` a schema; each user's settings travel in the first path segment
of their addon URL: `/{config}/manifest.json`, `/{config}/stream/…`. Handlers
receive the parsed, typed value.

```ts
config: z.object({
  apiKey: z.string().min(1).meta({ title: 'API key', writeOnly: true }),
  quality: z.enum(['2160p', '1080p', '720p']).default('1080p'),
}),
```

- Without a configuration, a request gets what the schema makes of `{}`. If
  that fails, the request is refused with "This addon needs to be configured".
- A configured manifest is served with `configurationRequired: false`, so
  clients install it straight away.
- A per-user manifest: `manifest` can be a function of the configuration.
- `addon.manifestUrl(base, config)` gives the install address for a config.
- Default encoding: base64url JSON (readable by anyone holding the URL). To
  encrypt (AES-GCM), give a secret of ≥32 chars:
  `config: { schema: Settings, secret: env.CONFIG_SECRET }`. Changing the
  secret invalidates every URL made with the old one. Keep reading old URLs by
  passing your own `encoding: { encode, decode }`.
- **Confirmed 2026-12-01 against the AIOStreams server** (`packages/core/src/utils/general.ts`,
  `base64EncodeJSON`): the config path segment is **base64url, no padding**
  (RFC 4648 §5) — base64 with `+`→`-`, `/`→`_`, trailing `=` stripped. Decode
  with a no‑pad URL‑safe base64 engine, then JSON‑parse. (The earlier "lz‑string
  JSON" note in `11_m4_increments.md` was wrong.)
- **Stateless vs. stateful (our decision, 2026-12-01):** the SDK's default is
  **stateless** — the whole config rides in the URL (base64 JSON). That's the
  ecosystem norm (58/94 AIOStreams presets; Torrentio uses URL‑encoded key/value
  segments). The alternative is **stateful** — the config is stored server‑side
  and the URL carries a short token (AIOMetadata: UUID/alias → DB). We chose
  **stateful** (token → `user_configs` table) because a stateless URL *changes on
  every edit*, forcing the user to re‑copy it into AIOStreams; a stable token
  means the install URL is copied once and edits propagate on AIOStreams' manifest
  re‑poll. Trade‑off: the URL is only valid on the instance that owns the DB
  (fine for self‑hosted). See `11_m4_increments.md` I2.

### The configure page

Every addon gets a page at `/configure` (`/` redirects there). Without a
config schema it shows the addon and its install link. With one, it's a form
built from the schema's JSON Schema — a single page with inline script/styles
(~90 KB), so it needs no static files on any platform.

Supported field shapes: `z.string()`, `z.url()`, `z.number()` (text/number
inputs with limits), `z.boolean()` (switch), `z.enum([...])` (segmented/menu),
`z.array(z.enum([...]))` (chips), `z.array(z.string())` (reorderable list),
`z.array(z.object({...}))` (grouped rows), `z.discriminatedUnion(...)` (choice
that swaps fields), `z.object({...})` (group).

- `title`/`description` from `.meta()` (or `.describe()`) label fields;
  defaults are filled in; problems show under the field.
- Mark credentials `writeOnly: true` — values are never sent back to the
  browser; a saved secret shows as saved and stays if left blank.
- The page takes name/logo/description/background from the manifest; set an
  accent with `theme: { accent: '#2563eb' }`.
- The main button copies the install link; an "Install in Stremio" button is
  added when the addon serves something Stremio can use.
- Titles/descriptions support basic Markdown (bold/italic/strike, code, links,
  images, lists, headings `#`–`###`). Rendered as nodes, never HTML — no
  scripts. Only `http`/`https`/`mailto` become links.
- `footer: '...'` puts Markdown at the foot (attribution, links).
- Serve your own page: return HTML or a `Response` from `configure` (it is
  given `manifestUrl(config)`). `configure: false` serves no page.

## Environment variables

`defineEnv` reads and checks every variable once at startup, reporting all
problems together:

```ts
import { defineEnv } from '@aiostreams/addon-sdk';
import { z } from 'zod';

export const env = defineEnv({
  PORT: z.coerce.number().int().default(7000),
  TMDB_KEY: z.string().min(1),
  CONFIG_SECRET: z.string().min(32),
  LOG_LEVEL: z.enum(['debug', 'info', 'warn', 'error']).default('info'),
});
```

- On Node, `.env` is loaded first when it exists; already-set variables win.
  `{ file: '.env.local' }` for another file; `{ file: false }` to skip.
- Values arrive as text: use `z.coerce.number()` / `z.stringbool()` for other
  types. Empty values count as unset.
- Platform bindings (Workers):
  `defineEnv({ CONFIG_SECRET: z.string().min(32) }, { source: bindings })`
  with `bindings` from `cloudflare:workers`.

## Logging

Structured entries: JSON lines by default, colored lines in a terminal.
Each handler gets a `log` already tagged with the request id and what it asked
for. `createLogger('name')` makes a logger per part of the addon. pino-style:
fields first, then message. Pass an error as `err` to keep stack/cause.
`log.child({...})` binds more fields.

`configureLogging({ level, sink })` — sink can be any pino-shaped logger
(`configureLogging({ sink: pino() })`).

What the SDK logs itself: `error` (handler failed), `warn` (a response clients
would reject, once per problem), `info` (where `serve()` is listening),
`debug` (every request + status + time; refused requests and why).

Request paths are logged with `{config}` in place of the configuration, so
credentials never reach logs.

## Watch state

For addons that keep watch history (trackers, sync services). Manifest
declares `watch_state` with `version`, optional `viewers`, `push.events`,
`push.bulk`, `pull.items`/`pull.watched`/`pull.ttlSeconds`. The SDK handles
the fiddly parts:

- **Typed events** — parsed and narrowed by `event.event`; missing `scope`
  filled in.
- **Repeats** — a repeated event (same id, configuration, viewer) is answered
  without calling `push` again. `dedupe` sets how many ids to remember (0 =
  off).
- **Version gating** — when the reader's `since` matches your `version`,
  watched history is left out and its function never called. `version` must
  change whenever the history does.
- **Failed parts** — `watched`/`watchlist`/`ratings` can be values or
  functions; a throw/undefined drops that part with a warning, so the reader
  keeps what it had.

## Client events

`player` and `library` receive the client's own playback and library changes
(Stremio only — AIOStreams does not pass these on):

```ts
player: ({ id, action, currentTime, duration }) => scrobble(id, action, currentTime, duration),
library: ({ id, action, videoIds }) => syncLibrary(id, action, videoIds),
```

`currentTime`/`duration` in ms; `duration` undefined while unknown.
`library` gets `libraryAdd`, `libraryRemove`, `watched`, `unwatched`;
`videoIds` lists marked videos (empty = whole title).

## Response checks

Clients drop data they can't read, often without a trace. The SDK checks each
answer against what clients accept:

- `validation: 'warn'` (default): logs each distinct problem once, sends the
  answer anyway.
- `validation: 'strict'`: answers a 500 naming the problem — use in
  development and tests.
- `validation: 'off'`: skips the check.

Example:

```
WARN addon sent a response clients would reject rid=3212314e resource=meta type=movie id=tt1
issues: ✖ expected a date-time with its zone, e.g. 2010-07-16T00:00:00Z, or epoch milliseconds → at meta.released
```

## Types and schemas

Every protocol type is exported (`Manifest`, `Meta`, `Stream`, `Subtitle`,
`WatchStateEvent`, …) with its zod schema (`MetaSchema`, `StreamSchema`, …).
Use the schemas to check another addon's output or in your own tests:

```ts
import { StreamResponseSchema } from '@aiostreams/addon-sdk';
const result = StreamResponseSchema.safeParse(await res.json());
```

## Deploying

`addon.fetch(request)` answers every request (404 for non-addon paths).
`addon.handle(request)` returns `null` for those, so the addon can sit among
other routes.

### Node (Render, Railway, Fly.io, VPS, Docker)

```ts
import { serve } from '@aiostreams/addon-sdk/node';
await serve(addon); // PORT, or 7000; { port, hostname } to choose
```

Behind a proxy, the forwarded host/scheme are used, so install links carry the
address users see.

Free plans that sleep idle services take longer to wake than AIOStreams waits
for an addon.

### Docker (from the README)

Multi-stage, `node:24-alpine`, runs as `node` user, exposes 7000, healthcheck
on `/manifest.json`.

```yaml
# compose.yaml
services:
  addon:
    build: .
    init: true
    restart: unless-stopped
    ports:
      - 7000:7000
    env_file:
      - path: .env
        required: false
```

- `init: true` so the container stops straight away (Node as PID 1 otherwise
  ignores the stop signal → 10 s kill delay).
- If AIOStreams is on the same Docker network, it reaches the addon at
  `http://addon:7000`.

### Other runtimes

- **Bun:** `Bun.serve({ port: 7000, fetch: addon.fetch });`
- **Deno:** `Deno.serve({ port: 7000 }, addon.fetch);`
- **Cloudflare Workers:** `export default addon;` + `wrangler.toml`
  (`name`, `main = "src/index.ts"`, `compatibility_date`); secrets via
  `wrangler secret put`, read with `defineEnv` and `source: bindings`.

### In a framework / under a path

`addon.handle(request, { basePath })` answers `null` for other paths;
install links, the `/` redirect, and `manifestUrl()` keep the path.

- Hono: `app.use('/addon/*', async (c, next) => (await addon.handle(c.req.raw, { basePath: '/addon' })) ?? next());`
- Next.js: `app/addon/[[...path]]/route.ts` exporting `GET/HEAD/POST/OPTIONS`.
- Elysia: `app.mount('/addon', ...)`.
- Express/Connect: `app.use('/addon', toNodeHandler(addon));` (other paths go
  to `next()`).
- Fastify reads request bodies itself (README continues with details).

## Example addon: catalog

`examples/catalog` — a film catalog with metadata AIOStreams reads
(`CatalogEntry`, `Meta` types, `ids`, `ratings`, `studios`, `countries`,
`people`, `trailers`, `landscapePoster`, `tagline`, `certification`).

Key structure (from
https://raw.githubusercontent.com/AIOStreams/addon-sdk/main/examples/catalog/src/addon.ts):

- `defineEnv` for `PORT`/`LOG_LEVEL`.
- A module-level `Meta[]` of films with rich metadata.
- A `person` meta with `credits` (filmography).
- An `entry` helper projecting a `Meta` to a `CatalogEntry`.
- Manifest declares `types: ['movie', 'person']`, `idPrefixes: ['tt', 'tmdb:']`,
  `resources: ['catalog', 'meta', 'stream', 'subtitles']`, and three
  catalogs: `nolan` (with `skip` extra), `similar` (with required `similar`
  extra), `people` (with required `search` extra).
- `catalog: ({ id, extra }) => ...` — branches on catalog id, returns
  `{ metas, cacheMaxAge }`.
- `meta: ({ id }) => ...` — returns `{ meta }` or `null` (404).
- `stream: ({ id }) => ...` — streams with `behaviorHints: { filename,
  videoSize, duration }`.
- `subtitles: ({ id, config }) => ...` — uses the user's configured language.
- `configureLogging({ level: env.LOG_LEVEL }); await serve(addon, { port: env.PORT });`

This is the closest canonical example to our film festival catalog addon.
