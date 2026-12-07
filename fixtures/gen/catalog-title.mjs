// Generates catalog-title-reference.json: what GET /v1/catalog/title/<id> answers for each kind of reply from
// the metadata source. The app's own API server (src/http.js) and catalog service (src/external/catalog.js)
// run against a local Cinemeta that serves the replies in `cinemeta`. The Rust API gets the same replies from
// its own local Cinemeta and must give the same answers (tests/catalog_title_fixtures.rs).
import { createServer, request } from 'node:http'
import { writeFileSync } from 'node:fs'
import { load, outFile } from './app.mjs'

const { createApi } = await load('src/http.js')
const { createCatalogService } = await load('src/external/catalog.js')

// The local Cinemeta: one reply for each path. It answers every other path with 404 and no body, as
// Cinemeta answers for a title that it does not know.
const cinemeta = {}
const reply = (type, id, status, body) => {
  cinemeta[`/meta/${type}/${id}.json`] = { status, body: typeof body === 'string' ? body : JSON.stringify(body) }
}
const both = (id, status, body) => {
  reply('movie', id, status, body)
  reply('series', id, status, body)
}

// Known titles.
reply('movie', 'tt0133093', 200, {
  meta: {
    id: 'tt0133093',
    type: 'movie',
    name: 'The Matrix',
    releaseInfo: '1999',
    imdbRating: '8.7',
    runtime: '136 min',
    genres: ['Action', 'Sci-Fi'],
    description: 'A hacker learns what the world is.',
    cast: ['Keanu Reeves', 'Carrie-Anne Moss'],
    director: ['Lana Wachowski', 'Lilly Wachowski'],
    poster: 'https://img.test/tt0133093/poster.jpg',
    background: 'https://img.test/tt0133093/background.jpg'
  }
})
reply('series', 'tt0903747', 200, {
  meta: {
    id: 'tt0903747',
    type: 'series',
    name: 'Breaking Bad',
    releaseInfo: '2008-2013',
    videos: [
      { season: 1, episode: 2, name: "Cat's in the Bag...", released: '2008-01-27T00:00:00.000Z' },
      { season: 1, episode: 1, name: 'Pilot', overview: 'A teacher starts.', thumbnail: 'https://img.test/s01e01.jpg' }
    ]
  }
})

// The source fails: a status that is not 200 or 404, or a 200 whose body is not a JSON object.
both('tt0000503', 503, 'down')
both('tt0000500', 500, { message: 'boom' })
both('tt0000200', 200, '<html>captive portal</html>')
both('tt0000201', 200, [{ meta: { id: 'tt0000201', name: 'The Matrix' } }])
both('tt0000202', 200, 'null')
both('tt0000203', 200, '"text"')

// How Cinemeta answers with 200 for a title that it does not know: a miss.
both('tt0000210', 200, {})
both('tt0000211', 200, { meta: null })
both('tt0000212', 200, { meta: { id: 'tt0000212', type: 'movie' } })
both('tt0000213', 200, { meta: { id: 'tt0000213', type: 'movie', name: '' } })

// Malformed 200 replies: failures.
both('tt0000220', 200, { error: 'rate limited' })
both('tt0000221', 200, { meta: 'The Matrix' })
both('tt0000222', 200, { meta: [{ name: 'The Matrix' }] })
both('tt0000223', 200, { meta: { id: 'not-an-imdb-id', name: 'The Matrix' } })
both('tt0000225', 200, { error: 'upstream timeout', meta: null })
both('tt0000226', 200, { error: { code: 429, message: 'slow down, '.repeat(20) } })
both('tt0000227', 200, { metas: [], hint: 'wrong endpoint' })
both('tt0000228', 200, { error: null })

// The two lookups (movie, series) disagree.
reply('movie', 'tt0000301', 503, 'down')
reply('series', 'tt0000301', 200, { meta: { id: 'tt0000301', type: 'series', name: 'Found Second' } })
reply('movie', 'tt0000302', 503, 'down')
reply('series', 'tt0000303', 200, { error: 'rate limited' })
reply('movie', 'tt0000304', 200, { error: 'first' })
reply('series', 'tt0000304', 503, 'down')

const title = '/v1/catalog/title/'
const paths = [
  // Known, with and without optional=1.
  title + 'tt0133093',
  title + 'tt0133093?optional=1',
  title + 'tt0903747?type=series&optional=1',
  // Unknown: 404, or 204 with optional=1. Only the value 1 asks for the empty answer.
  title + 'tt0000404?type=movie',
  title + 'tt0000404?optional=1&type=movie',
  title + 'imdb%3Att0000404?optional=1',
  title + 'tt0000404?optional=true',
  title + 'tt0000404?optional=1&optional=0',
  // A bad id and a path that is not a title stay errors.
  title + 'bad-id?optional=1',
  title + 'tt0133093/extra?optional=1'
]
for (const id of ['tt0000210', 'tt0000211', 'tt0000212', 'tt0000213']) {
  paths.push(title + id, title + id + '?optional=1')
}
for (const id of [
  'tt0000503', 'tt0000500', 'tt0000200', 'tt0000201', 'tt0000202', 'tt0000203',
  'tt0000220', 'tt0000221', 'tt0000222', 'tt0000223', 'tt0000225', 'tt0000226', 'tt0000227', 'tt0000228'
]) {
  paths.push(title + id, title + id + '?optional=1')
}
paths.push(
  title + 'tt0000301?optional=1',
  title + 'tt0000302?optional=1',
  title + 'tt0000303?optional=1',
  title + 'tt0000304?optional=1',
  title + 'tt0000304?optional=1&type=series'
)

const KEEP = [
  'content-type', 'access-control-allow-origin', 'access-control-allow-methods', 'access-control-allow-headers',
  'access-control-expose-headers', 'cross-origin-resource-policy'
]

const listen = srv => new Promise(resolve => srv.listen(0, '127.0.0.1', resolve))
const close = srv => new Promise(resolve => {
  srv.close(resolve)
  srv.closeAllConnections?.()
})

function get (port, path) {
  return new Promise((resolve, reject) => {
    request({ host: '127.0.0.1', port, method: 'GET', path }, res => {
      const chunks = []
      res.on('data', chunk => chunks.push(chunk))
      res.on('end', () => {
        const headers = {}
        for (const name of KEEP) if (res.headers[name] !== undefined) headers[name] = res.headers[name]
        resolve({ path, status: res.statusCode, headers, body: Buffer.concat(chunks).toString('utf8') })
      })
    }).once('error', reject).end()
  })
}

const source = createServer((req, res) => {
  const found = cinemeta[req.url]
  if (!found) {
    res.writeHead(404)
    return res.end()
  }
  res.writeHead(found.status, { 'content-type': 'application/json' })
  res.end(found.body)
})
await listen(source)
const external = createCatalogService({
  getNode: () => null,
  getCinemetaUrl: () => `http://127.0.0.1:${source.address().port}`,
  allowPrivate: true
})
const api = createApi({ node: null, external, fallbackStatus: { peers: 0 } })
await listen(api)
const cases = []
for (const path of paths) cases.push(await get(api.address().port, path))
await close(api)
await close(source)

const reference = {
  source: {
    generator: 'fixtures/gen/catalog-title.mjs',
    app: 'src/http.js createApi with src/external/catalog.js createCatalogService, against a local Cinemeta'
  },
  cinemeta,
  cases
}
writeFileSync(outFile('catalog-title-reference.json'), JSON.stringify(reference, null, 2) + '\n')
console.log(`wrote ${outFile('catalog-title-reference.json')} (${cases.length} cases)`)
