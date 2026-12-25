// Generates account-sync-reference.json from the app's own src/account-sync.js: the canonical form of a logical
// account key and of the value written under it, the grouped state `accountState` answers with, and the plan
// `accountMergePlan` gives a host. tests/account_sync_fixtures.rs replays every case against the Rust port.
//
// Every value carries its own timestamp or the case passes a clock, so no output depends on the time of the run.
import { writeFileSync } from 'node:fs'
import { load, outFile } from './app.mjs'

const { accountMergePlan, canonicalizeAccountKey, canonicalizeAccountWrite, groupAccountRecords } = await load(
  'src/account-sync.js'
)

const A = 'a'.repeat(64)
const B = 'b'.repeat(64)
const C = 'c'.repeat(64)
const D = 'd'.repeat(64)
const E = '0123456789abcdef'.repeat(4)
const NOW = 1700000000000
const T = (n) => NOW + n * 1000

function attempt(fn) {
  try {
    return { ok: fn() }
  } catch (e) {
    return { error: e.message }
  }
}

// ---- keys ----
const keyInputs = [
  'music:state',
  '  Music:State ',
  'SOULSEEK:CONFIG',
  'prefs:network',
  `source:${A}`,
  ` SOURCE: ${A.toUpperCase()} `,
  'source:abc',
  `source:${A}0`,
  'watch:tt0133093',
  'Watch:  Mixed/Case Key ',
  'watch:',
  'watch:   ',
  'discover:youtube:UCabc',
  'Discover: YouTube : UC:Mixed ',
  'discover:youtube',
  'discover::id',
  'discover:youtube:',
  `access:${A}:1`,
  `ACCESS:${A.toUpperCase()}: 12 `,
  `access:${A}:0`,
  `access:${A}:1.5`,
  `access:${A}:1e3`,
  `access:${A}:0x10`,
  `access:${A}`,
  `access:${A}:1:2`,
  `access:nothex:1`,
  'shelf:Some Peer',
  'Shelf:  ',
  `device:${B.toUpperCase()}`,
  'device:nope',
  'external:config',
  ' art:album:DeadBeef ',
  'meta:Keep Case',
  '',
  '   ',
  'k'.repeat(512),
  'k'.repeat(513),
  5,
  null,
  ['source'],
  { key: 'x' }
]
const keys = keyInputs.map((input) => {
  const res = attempt(() => canonicalizeAccountKey(input))
  return 'ok' in res ? { input, key: res.ok } : { input, error: res.error }
})

// ---- writes ----
const writeInputs = [
  ['watch:tt1', { positionMs: 5000, durationMs: 9000, updatedAt: T(1) }],
  ['watch:tt1', { posMs: '12000', durationMs: 9000, id: '  Shown  ' }],
  ['watch:tt2', { positionMs: -4, durationMs: 'x', updatedAt: 1700000000 }],
  ['watch:tt3', { positionMs: 12.9, id: 0 }],
  ['watch:tt4', 'not an object'],
  ['watch:tt5', null],
  [
    'music:state',
    {
      trackKey: ' t1 ',
      queueKeys: [' t1 ', '', 7, 't2', 't3'],
      order: [2, 0, 1],
      index: 9,
      positionMs: 1234.7,
      sourceLabel: 'Album',
      shuffle: 1,
      repeatMode: 'all',
      pausedForVideo: 'yes',
      finished: 0,
      updatedAt: T(2)
    }
  ],
  ['music:state', { trackKey: 'solo', order: [0, 0], index: -3, repeatMode: 'weird' }],
  ['music:state', { queueKeys: ['a', 'b'], order: ['1', '0'], index: '1', repeatMode: 'one' }],
  ['music:state', { queueKeys: ['a', 'b'], order: [1, 2], index: 'NaN' }],
  ['music:state', {}],
  [`source:${A}`, { alias: 'Movies', addedAt: T(3) }],
  [`source:${A}`, { kind: 'tracker', alias: 5, updatedAt: T(4) }],
  [`source:${A}`, { kind: 'meta', alias: '' }],
  ['discover:youtube:UCabc', { name: 'Creator', url: ' https://youtube.com/@c ', handle: '@c', addedAt: T(5) }],
  [
    'discover:youtube:UCabc',
    {
      source: ' YouTube ',
      id: ' other ',
      channelId: ' UCabc ',
      avatarUrl: ' HTTPS://img.test/a.jpg ',
      updatedAt: T(6)
    }
  ],
  ['discover:rumble:c-1', { avatarUrl: 'ftp://img.test/a.jpg', channelId: 5, url: 5 }],
  [`access:${A}:3`, { key: B.toUpperCase(), updatedAt: T(7) }],
  [`access:${A}:3`, { epochKey: B, channel: ` ${A.toUpperCase()} `, epoch: '3', addedAt: T(8) }],
  [`access:${A}:3`, { key: 'short' }],
  [`access:${A}:3`, { key: B, channel: C }],
  [`access:${A}:3`, { key: B, epoch: 4 }],
  ['soulseek:config', { username: ' me ', password: 'pw', server: ' host:2242 ', sharePublicMusic: true, updatedAt: T(9) }],
  ['soulseek:config', { user: 'legacy', password: '', share: 1 }],
  ['soulseek:config', { username: null, user: 'second' }],
  ['shelf:Some Peer', { label: 'Their music', visitedAt: T(10), trackCount: 12.8, folderCount: '3' }],
  ['shelf:peer', { peer: ' Named ', trackCount: -1, folderCount: null, updatedAt: T(11) }],
  [`device:${B}`, { name: 'Phone', accountWriterKey: ` ${C.toUpperCase()} `, updatedAt: T(12) }],
  [`device:${B}`, { name: '', accountWriterKey: 'nope' }],
  [
    'prefs:network',
    {
      privateRouting: 1,
      relayThrough: [A.toUpperCase(), A, 'bad', 5, ` ${B} `],
      bootstrap: [' node.test:49737 ', 'node.test:49737', 'nope', '[::1]:5', 'host:0', 'host:65536', '1.2.3.4:5'],
      updatedAt: T(13)
    }
  ],
  ['prefs:network', {}],
  ['external:config', { debrid: [{ id: 'rd' }], updatedAt: 1700000001 }],
  ['external:config', { debrid: [] }],
  ['art:album:deadbeef', { url: 'https://img.test/c.jpg', updatedAt: 'later' }],
  ['custom:scalar', 'text'],
  ['custom:list', [1, 2]],
  ['custom:null', null],
  ['source:bad', { alias: 'x' }]
]
const writes = writeInputs.map(([key, value]) => {
  const res = attempt(() => canonicalizeAccountWrite(key, value, NOW))
  return 'ok' in res ? { key, value, now: NOW, out: res.ok } : { key, value, now: NOW, error: res.error }
})
// A clock in seconds is scaled like a timestamp.
writes.push({
  key: 'watch:secs',
  value: {},
  now: 1700000000,
  out: canonicalizeAccountWrite('watch:secs', {}, 1700000000)
})

// ---- grouped state ----
const rec = (value, ts, rev = 1, writer = 'w1') => ({ value, rev, ts, writer })
const accountRecords = [
  [`source:${A}`, rec({ alias: 'Movies' }, T(1))],
  [`source:${B}`, rec({ key: B, kind: 'channel', alias: 'Shows', addedAt: T(2) }, T(2), 3)],
  ['meta:bbb', rec({ key: 'bbb', title: 'Meta' }, T(3))],
  ['watch:tt1', rec({ posMs: 5000, durationMs: 9000 }, T(4))],
  ['watch:Mixed/Key', rec({ positionMs: 1, updatedAt: T(5) }, T(6))],
  ['music:state', rec({ trackKey: 't1', queueKeys: ['t1', 't2'], index: 1, updatedAt: T(7) }, T(7))],
  ['discover:youtube:UCabc', rec({ name: 'Creator', url: 'https://youtube.com/@c' }, T(8))],
  [`access:${C}:2`, rec({ key: D, updatedAt: T(9) }, T(9))],
  [`access:${C}:3`, rec({ key: 'broken' }, T(9))],
  ['soulseek:config', rec({ username: 'me', password: 'pw', server: 'host:2242' }, T(10))],
  ['shelf:Peer One', rec({ label: 'One', trackCount: 4 }, T(11))],
  ['prefs:network', rec({ privateRouting: true, relayThrough: [A], bootstrap: ['node.test:49737'] }, T(12))],
  ['external:config', rec({ debrid: [{ id: 'rd' }] }, T(13))],
  ['art:album:deadbeef', rec({ url: 'https://img.test/c.jpg' }, T(14))],
  [`device:${E}`, rec({ name: 'Phone' }, T(15))],
  ['source:not-a-key', rec({ alias: 'dropped' }, T(16))],
  ['custom:scalar', rec('text', T(17))]
]
const accountTombstones = [
  [`source:${D}`, { rev: 2, ts: T(20), writer: 'w2' }],
  ['watch:gone', { rev: '4', ts: 1700000050 }],
  ['source:not-a-key', { rev: 1, ts: T(21), writer: 'w2' }],
  ['discover:youtube:UCold', { ts: T(22), writer: 5 }]
]
const group = (records, tombstones) => groupAccountRecords(new Map(records), new Map(tombstones))
const groups = [
  { records: [], tombstones: [], state: group([], []) },
  { records: accountRecords, tombstones: accountTombstones, state: group(accountRecords, accountTombstones) }
]

// ---- merge plans ----
const plans = []
function plan(name, local, remote) {
  plans.push({ name, local, remote, plan: accountMergePlan(local, remote) })
}
const full = group(accountRecords, accountTombstones)

plan('an empty host takes everything the account holds', {}, full)
plan('a host that holds nothing by name', { sources: [], watchHistory: {}, discoverCreators: [], visitedShelves: [] }, full)
plan('an empty account', { sources: [{ key: A, alias: 'Movies' }] }, group([], []))
plan('a snapshot and a state that are not objects', null, 'nope')
plan('fields of the wrong kind', { sources: 'x', watchHistory: 5, discoverCreators: {}, visitedShelves: 'y', appliedAccessKeyIds: {} }, {
  sources: {},
  watchHistory: [],
  discoverCreators: 'z',
  accessKeys: [],
  visitedShelves: {},
  metaSources: {},
  externalConfig: [],
  albumArt: [],
  tombstones: []
})

plan(
  'sources: add, rename, remove what the account deleted, skip own and tracker',
  {
    ownChannel: ` ${C.toUpperCase()} `,
    trackerKey: E,
    sources: [
      { key: A.toUpperCase(), alias: 'Old name' },
      { key: B, alias: 'Same' },
      { key: D, kind: 'channel', alias: 'Deleted in the account' },
      { key: '1'.repeat(64), alias: 'Only here, never deleted' },
      { key: 'junk' },
      null,
      'text'
    ]
  },
  {
    sources: [
      { key: A, alias: 'New name' },
      { key: B, alias: 'Same' },
      { key: C, alias: 'Own channel' },
      { key: E, alias: 'Tracker' },
      { key: '9'.repeat(64), kind: 'tracker', alias: '', addedAt: T(1) },
      { key: 'f'.repeat(64), kind: 'meta', alias: 'Other kind' },
      { key: '2'.repeat(64) },
      { key: 'junk' },
      5
    ],
    tombstones: { [`source:${D}`]: { rev: 2, ts: T(5), writer: 'w' }, [`source:${'3'.repeat(64)}`]: { ts: T(5) } }
  }
)

plan(
  'watch history as a map: newer remote wins, deletions apply unless the host is newer',
  {
    watchHistory: {
      same: { updatedAt: T(5) },
      older: { updatedAt: T(1) },
      newer: { updatedAt: T(9) },
      deleted: { updatedAt: T(2) },
      'deleted-but-newer': { updatedAt: T(8) },
      'deleted-undated': {},
      renamed: { entryKey: 'by-entry-key', updatedAt: T(1) },
      '': { key: 'by-key', updatedAt: T(1) }
    }
  },
  {
    watchHistory: {
      same: { key: 'same', positionMs: 1, updatedAt: T(5) },
      older: { key: 'older', positionMs: 2, durationMs: 1, updatedAt: T(6) },
      newer: { positionMs: 3, updatedAt: T(7) },
      fresh: { posMs: 4, updatedAt: 1700000003 },
      'tombstoned-later': { positionMs: 5, updatedAt: T(3) },
      'tombstoned-earlier': { positionMs: 6, updatedAt: T(8) },
      'by-entry-key': { positionMs: 7, updatedAt: T(4) },
      mapkey: { key: ' by-key ', positionMs: 8, updatedAt: T(4) },
      text: 'not an object'
    },
    tombstones: {
      'watch:deleted': { ts: T(3) },
      'watch:deleted-but-newer': { ts: T(3) },
      'watch:deleted-undated': { ts: T(3) },
      'watch:tombstoned-later': { ts: T(4) },
      'watch:tombstoned-earlier': { ts: T(4) },
      'watch:same': { ts: T(1) },
      'watch:absent': { ts: T(1) },
      'music:state': { ts: T(1) }
    }
  }
)
plan(
  'watch history as a list, sorted as the app sorts text',
  {
    watchHistory: [
      { entryKey: 'b', updatedAt: T(9) },
      { key: 'Zeta', updatedAt: T(1) },
      { id: 'by-id', updatedAt: T(9) },
      { updatedAt: T(9) },
      { entryKey: 'Gone B', updatedAt: 1 },
      { entryKey: 'gone a' },
      null
    ]
  },
  {
    watchHistory: Object.fromEntries(
      ['b', 'Zeta', 'by-id', 'a', 'A', 'ab', 'aB', 'Ab', 'a b', 'a_b', 'a-b', 'a:1', 'a/1', 'A/1', 'a1', '10', '9', '_x', '~x', '$x'].map(
        (key) => [key, { key, updatedAt: T(5) }]
      )
    ),
    tombstones: { 'watch:Gone B': { ts: T(1) }, 'watch:gone a': { ts: T(1) } }
  }
)

const music = { trackKey: 't1', queueKeys: ['t1', 't2'], order: [1, 0], index: 1, positionMs: 500, updatedAt: T(5) }
plan('music: a newer remote state applies', { musicState: { updatedAt: T(1) } }, { musicState: music })
plan('music: the host is as new', { musicState: { updatedAt: T(5) } }, { musicState: music })
plan('music: the host dates its state beside it', { musicUpdatedAt: T(6) }, { musicState: music })
plan('music: a null local state falls back to the date beside it', { musicState: null, musicUpdatedAt: 1 }, { musicState: music })
plan('music: deferred while playing', { musicPlaying: true }, { musicState: music })
plan('music: playing must be exactly true', { musicPlaying: 1 }, { musicState: music })
plan('music: deleted after it was written', {}, { musicState: music, tombstones: { 'music:state': { ts: T(6) } } })
plan('music: deleted before it was written', {}, { musicState: music, tombstones: { 'music:state': { ts: T(4) } } })
plan('music: a state that is not an object', {}, { musicState: 'x' })

const creators = [
  { source: 'youtube', id: 'UCabc', name: 'Known by key', url: 'https://youtube.com/@abc', addedAt: T(1) },
  { source: 'YouTube', id: 'youtube:UCdef', name: 'Prefixed id', url: 'https://youtube.com/@def', updatedAt: T(2) },
  { source: 'rumble', id: 'c-1', channelId: 'chan-1', name: 'By channel id', handle: 'h', avatarUrl: 'https://img.test/1.jpg' },
  { source: 'rumble', id: 'c-2', name: 'Known by url', url: 'https://rumble.com/c/Two' },
  { source: 'rumble', id: 'c-3', name: 'New', url: 'https://rumble.com/c/three', avatarUrl: 'nope' },
  { source: 'rumble', id: 'c-3', name: 'Same key again', url: 'https://rumble.com/c/three-b' },
  { source: 'odysee', id: 'o-1', name: 'Same url', url: 'https://rumble.com/c/THREE' },
  { url: 'https://example.test/only-url', name: 'Only a url' },
  { source: 'rumble', name: 'No id, no url' },
  { source: 'youtube', id: 'UCnew', channelId: 'UCnew', name: 5, handle: 0 },
  'text'
]
plan(
  'discover: follow what the host lacks, unfollow what the account deleted',
  {
    discoverCreators: [
      { source: 'youtube', id: 'UCabc', url: 'https://youtube.com/@abc' },
      { source: 'youtube', id: 'UCdef' },
      { source: 'rumble', id: 'chan-1' },
      { source: 'other', id: 'x', url: 'https://rumble.com/c/two' },
      { source: 'YouTube', id: 'youtube:UCgone', url: ' https://youtube.com/@gone ' },
      { source: 'rumble', id: 'kept', channelId: 'kept-chan' },
      { source: 'odysee', id: 'by-id-only' },
      null
    ]
  },
  {
    discoverCreators: creators,
    tombstones: {
      'discover:youtube:UCgone': { ts: T(3) },
      'discover:youtube:UCabc': { ts: T(3) },
      'discover:rumble:nobody': { ts: T(3) },
      'discover:vimeo:by-id-only': { ts: T(3) },
      'discover:rumble:rumble:kept-chan': { ts: T(3) }
    }
  }
)
plan('discover: an empty host follows each creator once', {}, { discoverCreators: creators })

plan(
  'access keys: add what is not applied, remove what the account deleted',
  { appliedAccessKeyIds: [`${A}:1`, ` ${B.toUpperCase()}:2 `, `${D}:7`, '', null] },
  {
    accessKeys: {
      [`${A}:1`]: { channel: A, epoch: 1, key: C, updatedAt: T(1) },
      [`${A}:2`]: { channel: A, epoch: 2, key: C, updatedAt: T(2) },
      [`${C}:5`]: { key: D, addedAt: T(3) },
      mismatch: { channel: A, epoch: 9, key: 'short', updatedAt: T(1) },
      [`${C}:4`]: { channel: B, epoch: 3, key: D, updatedAt: T(4) },
      text: 'x'
    },
    tombstones: {
      [`access:${B}:2`]: { ts: T(5) },
      [`access:${A}:1`]: { ts: T(5) },
      [`access:${D}:7`]: { ts: T(5) },
      [`access:${D}:8`]: { ts: T(5) }
    }
  }
)

const slsk = { username: 'me', password: 'pw', server: 'host:2242', sharePublicMusic: true, updatedAt: T(5) }
plan('soulseek: a host with no config takes it', {}, { soulseek: slsk })
plan('soulseek: the same config', { soulseek: { username: 'me', password: 'pw', server: 'host:2242', sharePublicMusic: true } }, { soulseek: slsk })
plan('soulseek: the host only says a password is set', { soulseek: { user: 'me', passwordSet: true, server: ' host:2242 ', share: 1 } }, { soulseek: slsk })
plan('soulseek: another password', { soulseek: { username: 'me', password: 'other', server: 'host:2242', sharePublicMusic: true } }, { soulseek: slsk })
plan('soulseek: the host is newer', { soulseek: { username: 'you', updatedAt: T(6) } }, { soulseek: slsk })
plan('soulseek: the account has no password, the host keeps its own', { soulseek: { username: 'me', password: 'mine' } }, {
  soulseek: { username: 'me', server: 'other:1', updatedAt: T(5) }
})
plan('soulseek: no user name', {}, { soulseek: { password: 'pw', updatedAt: T(5) } })
plan('soulseek: deleted after it was written', {}, { soulseek: slsk, tombstones: { 'soulseek:config': { ts: T(6) } } })
plan('soulseek: another server', { soulseek: { username: 'me', password: 'pw', server: 'old:1', sharePublicMusic: true, updatedAt: 1 } }, { soulseek: slsk })

const manyShelves = Array.from({ length: 34 }, (_, i) => ({ peer: `peer-${String(i).padStart(2, '0')}`, visitedAt: T(i) }))
plan(
  'shelves: merge by peer, newest first, counts kept from either side',
  {
    visitedShelves: [
      { peer: 'Alice', label: 'A', visitedAt: T(5), trackCount: 3 },
      { peer: 'bob', visitedAt: T(2), folderCount: 2 },
      { peer: 'Carol', visitedAt: T(4) },
      { peer: 'deleted', visitedAt: T(1) },
      { peer: 'Revisited', visitedAt: T(9) },
      { peer: 'tie', visitedAt: T(3), folderCount: 8 },
      { peer: '' },
      null
    ]
  },
  {
    visitedShelves: [
      { peer: 'alice', label: 'Lower', visitedAt: T(6), folderCount: 7 },
      { peer: 'Bob', label: 'Older', visitedAt: T(1), trackCount: 9 },
      { peer: 'Dave', visitedAt: T(4), trackCount: '5' },
      { peer: 'tie', label: 'Remote tie', visitedAt: T(3), trackCount: 1 },
      { peer: 'deleted', visitedAt: 0 },
      5
    ],
    tombstones: { 'shelf:Deleted': { ts: T(2) }, 'shelf:revisited': { ts: T(8) }, 'shelf:undated': {} }
  }
)
plan('shelves: the host already holds the merged list', { visitedShelves: [{ peer: 'Alice', label: 'A', visitedAt: T(5) }] }, {
  visitedShelves: [{ peer: 'Alice', label: 'A', visitedAt: T(5) }]
})
plan('shelves: the newest thirty', { visitedShelves: manyShelves.slice(0, 20) }, { visitedShelves: manyShelves.slice(10) })

const prefs = { privateRouting: true, relayThrough: [A], bootstrap: ['node.test:49737'], updatedAt: T(5) }
plan('network: other settings apply and need a restart', { networkPrefs: { privateRouting: false } }, { networkPrefs: prefs })
plan('network: the same settings', { networkPrefs: { privateRouting: 1, relayThrough: [A.toUpperCase(), A], bootstrap: [' node.test:49737 '] } }, {
  networkPrefs: prefs
})
plan('network: the host is newer', { networkPrefs: { updatedAt: T(6) } }, { networkPrefs: prefs })
plan('network: deleted after it was written', {}, { networkPrefs: prefs, tombstones: { 'prefs:network': { ts: T(6) } } })
plan('network: no host settings', {}, { networkPrefs: prefs })

plan('passed through: metadata sources, external config and album art', {}, {
  metaSources: [{ key: 'bbb', title: 'Meta' }],
  externalConfig: { debrid: [{ id: 'rd' }], updatedAt: T(1) },
  albumArt: { 'album:deadbeef': { url: 'https://img.test/c.jpg' } }
})

// ---- text order ----
const unsorted = [
  ...' _-,;:!?.\'"()[]{}@*/\\&#%`^+<=>|~$0123456789aAbBzZ',
  'ab', 'aB', 'Ab', 'AB', 'a b', 'a_b', 'a-b', 'a:1', 'a/1', 'A/1', 'a/2', 'a1', 'ab1', 'Ab1', 'ab2', '10', '9', 'tt0133093', 'tt10', 'tt9'
]
const collation = { unsorted, sorted: [...unsorted].sort((a, b) => a.localeCompare(b)) }

const reference = {
  source: {
    generator: 'fixtures/gen/account-sync.mjs',
    app: 'src/account-sync.js canonicalizeAccountKey, canonicalizeAccountWrite, groupAccountRecords, accountMergePlan'
  },
  keys,
  writes,
  groups,
  plans,
  collation
}
writeFileSync(outFile('account-sync-reference.json'), JSON.stringify(reference, null, 2) + '\n')
console.log(`wrote ${outFile('account-sync-reference.json')}`)
