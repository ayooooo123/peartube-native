// Generates similar-reference.json: the app's own similar-titles engine (src/external/similar.js) run against
// a scripted set of Cinemeta, Wikidata and TMDB answers. The reference holds every answer the engine got and
// every request it sent, so the Rust engine runs against the same answers and must send the same requests
// and return the same pages (tests/similar_fixtures.rs).
import { writeFileSync } from 'node:fs'
import { load, outFile } from './app.mjs'

const { createSimilarEngine } = await load('src/external/similar.js')

const BASE = 'https://cinemeta.test'
const TMDB = 'https://api.themoviedb.org/3'
const KEY = 'k e/y'

// Every year is far in the past: the engine scores a title that is not yet released lower, and the
// reference must not change with the year it is generated in.
const record = (type) => (id, name, releaseInfo, genres, cast, director, writer, imdbRating) => ({
  id,
  imdb_id: id,
  type,
  name,
  releaseInfo,
  year: releaseInfo,
  genres,
  cast,
  director,
  writer,
  imdbRating,
  runtime: '101 min',
  country: 'USA',
  description: `${name} (${releaseInfo}).`,
  poster: `https://img.test/${id}/poster.jpg`,
  background: `https://img.test/${id}/background.jpg`
})
const movie = record('movie')
const show = record('series')

const records = [
  movie('tt1000001', 'Harbor Lights', '1999', ['Drama', 'Thriller'], ['Ada Stone', 'Ben Rivers', 'Cara Moon'], ['Dana Field'], ['Eli Cross'], '7.9'),
  movie('tt1000002', 'Harbor Lights 2', '2002', ['Drama', 'Thriller'], ['Ada Stone', 'Ben Rivers'], ['Dana Field'], ['Eli Cross'], '7.1'),
  movie('tt1000003', 'The Long Tide', '2001', ['Drama'], ['Ada Stone', 'Finn Ward'], ['Gia Holt'], ['Eli Cross'], '8.2'),
  movie('tt1000004', 'Night Ferry', '1997', ['Thriller', 'Crime'], ['Ben Rivers', 'Hale Reed'], ['Dana Field'], ['Ivy Lane'], '6.8'),
  movie('tt1000005', 'Salt and Iron', '2004', ['Drama', 'History'], ['Hale Reed', 'Cara Moon'], ['Ivy Lane'], ['Eli Cross'], '7.4'),
  movie('tt1000006', 'Paper Boats', '2000', ['Comedy'], ['Jude Park'], ['Kit Vale'], ['Kit Vale'], '6.1'),
  movie('tt1000007', 'Cold Current', '2003', ['Thriller'], ['Cara Moon', 'Finn Ward'], ['Lee Marsh'], ['Ivy Lane'], '7.0'),
  movie('tt1000008', 'Harbor Lights: Origins', '2008', ['Drama'], ['Mia Frost'], ['Gia Holt'], ['Eli Cross'], '6.4'),
  movie('tt1000009', 'Stone Garden', '1998', ['Drama', 'Romance'], ['Ada Stone'], ['Lee Marsh'], ['Nora Pike'], '7.7'),
  movie('tt1000010', 'Low Water', '2005', ['Thriller', 'Mystery'], ['Finn Ward', 'Mia Frost'], ['Dana Field'], ['Nora Pike'], '7.2'),
  movie('tt1000011', 'The Animated Harbor', '2006', ['Animation', 'Family'], ['Jude Park'], ['Kit Vale'], ['Kit Vale'], '6.9'),
  movie('tt1000012', 'Iron Coast', '2009', ['Drama', 'War'], ['Hale Reed'], ['Gia Holt'], ['Ivy Lane'], '7.5'),
  show('tt2000001', 'Tide Watch', '2003-2007', ['Drama', 'Crime'], ['Ada Stone', 'Owen Hart'], [], ['Eli Cross'], '8.4'),
  show('tt2000002', 'Night Shift Harbor', '2005-2006', ['Crime'], ['Owen Hart'], [], ['Ivy Lane'], '7.3'),
  show('tt2000003', 'Quiet Bay', '2001-2004', ['Drama'], ['Ada Stone'], [], ['Eli Cross'], '7.8')
]

// A catalog row is lighter than the full record: the engine has to load the people of a title itself.
const row = ({ id, imdb_id, type, name, releaseInfo, genres, imdbRating, poster }) => ({
  id, imdb_id, type, name, releaseInfo, genres, imdbRating, poster
})

const member = (imdb, label, year, seedYear, sharedCast) => ({
  imdb: { type: 'literal', value: imdb },
  label: { type: 'literal', value: label },
  year: { type: 'literal', value: String(year) },
  seedYear: { type: 'literal', value: String(seedYear) },
  sharedCast: { type: 'literal', value: String(sharedCast) }
})
const filmSeries = {
  tt1000001: [
    member('tt1000002', 'Harbor Lights 2', 2002, 1999, 2),
    member('nm0000001', 'Not a title', 2000, 1999, 3),
    member('tt1000008', 'Harbor Lights: Origins', 2008, 1999, 1),
    member('tt1000090', 'Harbor Lights Reunion', 2010, 1999, 0)
  ],
  tt1999999: [
    member('tt1000004', 'Night Ferry', 1997, 1995, 1),
    member('tt1000091', '', 1996, 1995, 1)
  ],
  tt1999998: []
}

const tmdb = {
  [`/find/tt1000001?external_source=imdb_id&api_key=${encodeURIComponent(KEY)}`]: { movie_results: [{ id: 501 }], tv_results: [] },
  [`/movie/501/recommendations?api_key=${encodeURIComponent(KEY)}&page=1`]: {
    results: [
      { id: 601, title: 'The Long Tide', release_date: '2001-05-04', vote_average: 8.24, overview: 'A long tide.' },
      { id: 602, title: 'Far Shore', release_date: '2005-03-01', vote_average: 6.66, overview: 'A shore far away.' },
      { id: 0, title: 'No id' },
      { id: 604, title: 'Low Water', release_date: '2005-09-09', vote_average: 0 }
    ]
  },
  [`/movie/501/similar?api_key=${encodeURIComponent(KEY)}&page=1`]: {
    results: [
      { id: 601, title: 'The Long Tide', release_date: '2001-05-04', vote_average: 8.24 },
      { id: 603, title: 'A person, not a title', release_date: '1990-01-01', vote_average: 5 },
      { id: 605, title: 'Iron Coast', release_date: '2009-02-02', vote_average: 7.49 }
    ]
  },
  [`/movie/601/external_ids?api_key=${encodeURIComponent(KEY)}`]: { imdb_id: 'tt1000003' },
  [`/movie/602/external_ids?api_key=${encodeURIComponent(KEY)}`]: { imdb_id: 'tt1000050' },
  [`/movie/603/external_ids?api_key=${encodeURIComponent(KEY)}`]: { imdb_id: 'nm0000042' },
  [`/movie/604/external_ids?api_key=${encodeURIComponent(KEY)}`]: { imdb_id: ' tt1000010 ' },
  [`/movie/605/external_ids?api_key=${encodeURIComponent(KEY)}`]: { imdb_id: 'tt1000012' }
}

const ok = (data) => ({ status: 200, data })
const notFound = () => ({ status: 404, data: null })
const same = (a, b) => a.toLowerCase() === b.toLowerCase()

function answer (url) {
  if (url.startsWith(`${BASE}/`)) {
    const path = url.slice(BASE.length)
    let m = /^\/meta\/(movie|series)\/(tt\d+)\.json$/.exec(path)
    if (m) {
      const hit = records.find(r => r.id === m[2] && r.type === m[1])
      return hit ? ok({ meta: hit }) : notFound()
    }
    m = /^\/catalog\/(movie|series)\/(top|imdbRating)\/(search|genre)=(.+)\.json$/.exec(path)
    if (m) {
      const value = decodeURIComponent(m[4])
      const pool = records.filter(r => r.type === m[1])
      const metas = m[3] === 'genre'
        ? pool.filter(r => r.genres.includes(value))
        : pool.filter(r => r.name.toLowerCase().includes(value.toLowerCase()) ||
            [...r.cast, ...r.director, ...r.writer].some(person => same(person, value)))
      if (m[2] === 'imdbRating') metas.sort((a, b) => Number(b.imdbRating) - Number(a.imdbRating))
      return ok({ metas: metas.map(row) })
    }
    return notFound()
  }
  if (new URL(url).hostname.endsWith('wikidata.org')) {
    const query = new URL(url).searchParams.get('query') || ''
    const seed = Object.keys(filmSeries).find(id => query.includes(`"${id}"`))
    return seed ? ok({ head: { vars: [] }, results: { bindings: filmSeries[seed] } }) : ok({ results: { bindings: [] } })
  }
  if (url.startsWith(TMDB)) {
    const data = tmdb[url.slice(TMDB.length)]
    return data ? ok(data) : notFound()
  }
  return notFound()
}

const cases = [
  {
    name: 'movie seed with TMDB and a film series',
    cinemetaUrl: BASE,
    tmdbKey: KEY,
    calls: [
      { id: 'tt1000001', type: 'movie', skip: 0, limit: 24 },
      { id: 'imdb:TT1000001:1:2', type: 'movie', skip: 2.7, limit: 3 },
      { id: ' tt1000001 ', type: 'movie', skip: -4, limit: 500 },
      { id: 'tt1000001', type: 'movie', skip: 99, limit: 0 }
    ]
  },
  {
    name: 'movie seed without a type, without TMDB, base with trailing slashes',
    cinemetaUrl: `${BASE}//`,
    tmdbKey: '  ',
    calls: [{ id: 'tt1000001', type: 'other', skip: 0, limit: 60 }]
  },
  {
    name: 'series seed',
    cinemetaUrl: BASE,
    tmdbKey: '',
    calls: [{ id: 'tt2000001', type: 'series', skip: 0, limit: 24 }]
  },
  {
    name: 'series found from a movie type',
    cinemetaUrl: BASE,
    tmdbKey: '',
    calls: [{ id: 'tt2000003', type: 'movie', skip: 0, limit: 24 }]
  },
  {
    name: 'unknown seed with a known film series',
    cinemetaUrl: BASE,
    tmdbKey: '',
    calls: [{ id: 'tt1999999', type: 'movie', skip: 0, limit: 24 }]
  },
  {
    name: 'unknown seed without a film series',
    cinemetaUrl: BASE,
    tmdbKey: '',
    calls: [{ id: 'tt1999998', type: '', skip: 0, limit: 24 }]
  },
  {
    name: 'invalid id',
    cinemetaUrl: BASE,
    tmdbKey: '',
    calls: [{ id: 'imdb:nm0000001', type: 'movie', skip: 0, limit: 24 }, { id: '', type: '', skip: 0, limit: 24 }]
  }
]

const responses = {}
for (const item of cases) {
  const requests = []
  const engine = createSimilarEngine({
    getCinemetaUrl: () => item.cinemetaUrl,
    getTmdbApiKey: () => item.tmdbKey,
    isClearnetBlocked: () => false,
    httpJsonFn: async (url, opts = {}) => {
      requests.push({ url, timeoutMs: opts.timeoutMs, headers: opts.headers || {} })
      // One event-loop turn per answer, so the film series lookup runs beside the other requests.
      await new Promise(resolve => setImmediate(resolve))
      const res = answer(url)
      responses[url] = res
      return { status: res.status, headers: {}, url, body: '', data: res.data }
    }
  })
  for (const call of item.calls) {
    try {
      call.out = await engine.similar(call.id, { type: call.type, skip: call.skip, limit: call.limit })
    } catch (err) {
      call.error = { status: err.status ?? null, message: err.message }
    }
  }
  // Let a lookup that outlives its request finish, so its request is in the list.
  await new Promise(resolve => setTimeout(resolve, 20))
  item.requests = requests.sort((a, b) => (a.url < b.url ? -1 : a.url > b.url ? 1 : a.timeoutMs - b.timeoutMs))
}

const reference = {
  source: {
    generator: 'fixtures/gen/similar.mjs',
    app: 'src/external/similar.js createSimilarEngine, with scripted answers in place of the network'
  },
  responses: Object.fromEntries(Object.entries(responses).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))),
  cases
}
writeFileSync(outFile('similar-reference.json'), JSON.stringify(reference, null, 2) + '\n')
console.log(`wrote ${outFile('similar-reference.json')}`)
