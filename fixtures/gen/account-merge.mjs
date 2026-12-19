// Generates account-merge-reference.json from the app's own src/account-sync.js: account records grouped by
// `groupAccountRecords` (its Liked Songs and followed artists lists), then `accountMergePlan` of a device's local
// snapshot against that state. Each case is one device's view of one account.
//
// Plan lists the app orders with `localeCompare` use keys that order the same by UTF-16 code unit (lowercase hex,
// lowercase ids): the Rust port orders by code unit, which port-notes-account-merge.md records.
import { writeFileSync } from 'node:fs'
import { load, outFile } from './app.mjs'

const { groupAccountRecords, accountMergePlan } = await load('src/account-sync.js')

const hex = c => c.repeat(64)
const A = hex('a')
const B = hex('b')
const C = hex('c')
const D = hex('d')
const E = hex('e')
const OWN = hex('1')
const TRACKER = hex('2')
const T = 1765000000000

// `records`: logical key -> { value, ts, rev, writer }, as the account holds them; `tombstones`: key -> tombstone.
const rec = (value, ts = T, rev = 1) => ({ value, ts, rev, writer: hex('f') })
const tomb = (ts, rev = 2) => ({ rev, ts, writer: hex('f') })

const cases = [
  { name: 'nothing on either side', records: {}, tombstones: {}, local: {} },
  { name: 'a local snapshot that is not an object', records: {}, tombstones: {}, local: [1, 2] },
  {
    name: 'follows: add, alias update, remove after a delete, own and tracker channels skipped',
    records: {
      [`source:${B}`]: rec({ kind: 'channel', alias: 'Bee' }),
      [`SOURCE: ${C.toUpperCase()}`]: rec({ alias: 'New name' }),
      [`source:${OWN}`]: rec({ alias: 'Mine' }),
      [`source:${TRACKER}`]: rec({ alias: 'Tracker' }),
      [`source:${E}`]: rec({ kind: 'tracker', alias: '' })
    },
    tombstones: { [`source:${D}`]: tomb(T + 5) },
    local: {
      ownChannel: ` ${OWN.toUpperCase()} `,
      trackerKey: TRACKER,
      sources: [
        { key: C, alias: 'Old name' },
        { key: D.toUpperCase(), kind: 'channel', alias: 'Gone' },
        { key: 'not-hex' },
        { key: E, alias: 'Kept' },
        null,
        'text'
      ]
    }
  },
  {
    name: 'watch history: newer and new puts, deletes, older account records',
    records: {
      'watch:imdb:tt01': rec({ id: 'imdb:tt01', positionMs: 5000, durationMs: 9000, updatedAt: T + 100 }),
      'watch:imdb:tt02': rec({ positionMs: 10, updatedAt: T - 100 }),
      'watch:imdb:tt03': rec({ positionMs: 99999, durationMs: 100, updatedAt: T }),
      'watch:imdb:tt04': rec({ positionMs: 1, updatedAt: T - 50 })
    },
    tombstones: {
      'watch:imdb:tt04': tomb(T),
      'watch:imdb:tt05': tomb(T + 10),
      'watch:imdb:tt06': tomb(T - 10),
      'watch:imdb:tt07': tomb(0)
    },
    local: {
      watchHistory: {
        'imdb:tt01': { updatedAt: T },
        'imdb:tt02': { updatedAt: T },
        x: { entryKey: 'imdb:tt05', updatedAt: T },
        'imdb:tt06': { updatedAt: T },
        'imdb:tt07': { updatedAt: T }
      }
    }
  },
  {
    name: 'watch history as a list, in seconds',
    records: { 'watch:imdb:tt09': rec({ updatedAt: 1765000001 }) },
    tombstones: { 'watch:imdb:tt08': tomb(1765000002) },
    local: {
      watchHistory: [
        { key: 'imdb:tt08', updatedAt: 1765000001 },
        { id: 'imdb:tt09', updatedAt: 1765000000 },
        { entryKey: ' ', updatedAt: 1 },
        7
      ]
    }
  },
  {
    name: 'music state newer than the device',
    records: {
      'music:state': rec({ trackKey: 'k1', queueKeys: ['k1', 'k2'], index: 1, updatedAt: T + 1 })
    },
    tombstones: {},
    local: { musicState: { updatedAt: T } }
  },
  {
    name: 'music state waits while the device plays',
    records: { 'music:state': rec({ trackKey: 'k1', updatedAt: T + 1 }) },
    tombstones: {},
    local: { musicUpdatedAt: T, musicPlaying: true }
  },
  {
    name: 'music state older than the device, deleted later, or absent',
    records: { 'music:state': rec({ trackKey: 'k1', updatedAt: T - 1 }) },
    tombstones: { 'music:state': tomb(T - 2) },
    local: { musicState: { updatedAt: T } }
  },
  {
    name: 'discover: follow what the device lacks, remove what the account deleted',
    records: {
      'discover:youtube:UC1': rec({ name: 'One', url: 'https://youtube.com/@one', avatarUrl: ' https://img/1 ', updatedAt: T }),
      'discover:youtube:youtube:UC2': rec({ name: 'Two', channelId: 'UC2', addedAt: T }),
      'discover:rumble:three': rec({ name: 'Three', url: 'https://rumble.com/three', avatarUrl: 'ftp://x' }),
      'discover:rumble:four': rec({ name: 'Four', url: 'https://rumble.com/FOUR' }),
      'discover:youtube:UC5': rec({ name: 'Five', url: 'https://youtube.com/@five' })
    },
    tombstones: {
      'discover:youtube:UC9': tomb(T),
      'discover:youtube:youtube:UC8': tomb(T),
      'discover:rumble:none': tomb(T),
      'discover:youtube:UC1': tomb(T)
    },
    local: {
      discoverCreators: [
        { source: 'YouTube', id: 'UC9', name: 'Nine', url: ' https://youtube.com/@nine ' },
        { source: 'youtube', id: 'UC8', name: 'Eight' },
        { source: 'rumble', id: 'four-local', url: 'https://rumble.com/four' },
        { source: 'youtube', id: 'other', channelId: 'UC5' }
      ]
    }
  },
  {
    name: 'access passes: add the ones not applied, remove the deleted applied ones',
    records: {
      [`access:${A}:1`]: rec({ key: B, updatedAt: T }),
      [`access:${A}:2`]: rec({ key: C, updatedAt: T }),
      [`access:${C}:3`]: rec({ epochKey: D, updatedAt: T })
    },
    tombstones: { [`access:${D}:4`]: tomb(T), [`access:${E}:5`]: tomb(T) },
    local: { appliedAccessKeyIds: [` ${A}:2 `, `${D.toUpperCase()}:4`, '', null] }
  },
  {
    name: 'soulseek: a new account keeps the device password',
    records: { 'soulseek:config': rec({ username: 'alice', server: 'server.example:2242', share: 1, updatedAt: T }) },
    tombstones: {},
    local: { soulseek: { username: 'bob', password: 'pw', updatedAt: T - 1 } }
  },
  {
    name: 'soulseek: the same config and a password already set',
    records: { 'soulseek:config': rec({ username: 'alice', updatedAt: T }) },
    tombstones: {},
    local: { soulseek: { user: 'alice', server: '', share: false, passwordSet: true } }
  },
  {
    name: 'soulseek: a changed password',
    records: { 'soulseek:config': rec({ username: 'alice', password: 'new', updatedAt: T }) },
    tombstones: {},
    local: { soulseek: { username: 'alice', password: 'old' } }
  },
  {
    name: 'soulseek: older than the device',
    records: { 'soulseek:config': rec({ username: 'carol', updatedAt: T - 5 }) },
    tombstones: {},
    local: { soulseek: { username: 'alice', updatedAt: T } }
  },
  {
    name: 'visited shelves: merge, counts carried over, deleted ones dropped',
    records: {
      'shelf:peer-a': rec({ label: 'A newer', visitedAt: T + 10 }),
      'shelf:peer-b': rec({ label: 'B same', visitedAt: T, trackCount: 3 }),
      'shelf:peer-c': rec({ label: 'C older', visitedAt: T - 10, folderCount: 2 }),
      'shelf:peer-e': rec({ label: 'E', visitedAt: T })
    },
    tombstones: { 'shelf:peer-d': tomb(T + 1), 'shelf:Peer-F': tomb(T - 1) },
    local: {
      visitedShelves: [
        { peer: 'peer-a', label: 'A', visitedAt: T, trackCount: 7, folderCount: 1 },
        { peer: 'peer-b', label: 'B', visitedAt: T, folderCount: 4 },
        { peer: 'peer-c', label: 'C', visitedAt: T },
        { peer: 'peer-d', visitedAt: T },
        { peer: 'peer-f', visitedAt: T },
        { peer: ' ' },
        null
      ]
    }
  },
  {
    name: 'visited shelves: unchanged',
    records: { 'shelf:peer-a': rec({ label: 'A', visitedAt: T }) },
    tombstones: {},
    local: { visitedShelves: [{ peer: 'peer-a', label: 'A', visitedAt: T }] }
  },
  {
    name: 'visited shelves: the 30 most recent',
    records: Object.fromEntries(
      Array.from({ length: 32 }, (_, i) => [`shelf:p${String(i).padStart(2, '0')}`, rec({ visitedAt: T + i })])
    ),
    tombstones: {},
    local: {}
  },
  {
    name: 'network prefs: a change needs a restart',
    records: { 'prefs:network': rec({ privateRouting: true, relayThrough: [B, B.toUpperCase(), 'x'], updatedAt: T }) },
    tombstones: {},
    local: { networkPrefs: { privateRouting: false, relayThrough: [], updatedAt: T - 1 } }
  },
  {
    name: 'network prefs: the same, older, or deleted',
    records: { 'prefs:network': rec({ privateRouting: true, relayThrough: [B], updatedAt: T }) },
    tombstones: {},
    local: { networkPrefs: { privateRouting: 1, relayThrough: [` ${B} `] } }
  },
  {
    name: 'network prefs: older than the device',
    records: { 'prefs:network': rec({ privateRouting: true, updatedAt: T - 1 }) },
    tombstones: {},
    local: { networkPrefs: { updatedAt: T } }
  },
  {
    name: 'external config, album art and metadata channels pass through',
    records: {
      'external:config': rec({ providers: ['a'], updatedAt: T }),
      'art:discovery': rec({ url: 'https://art/1', updatedAt: T }),
      [`meta:${C}`]: rec({ alias: 'Meta', updatedAt: T })
    },
    tombstones: {},
    local: {}
  },
  {
    name: 'liked songs: put, upload, remove after a delete, re-add after a delete',
    records: {
      'like:sig:a|new': rec({ title: 'New', artist: 'A', likedAt: T }),
      'like:sig:a|newer': rec({ title: 'Newer', likedAt: T + 10 }),
      'like:sig:a|older': rec({ title: 'Older', likedAt: T - 10 }),
      ' LIKE: vid:AbC ': rec({ title: 'Case', timestampMs: 1765000000 }),
      'like:vid:abc': rec({ title: 'Lower', addedAt: T })
    },
    tombstones: {
      'like:sig:a|gone': tomb(T),
      'like:sig:a|readded': tomb(T - 1),
      'like:sig:a|same-ms': tomb(T)
    },
    local: {
      likedSongs: [
        { id: 'sig:a|newer', likedAt: T },
        { id: ' sig:a|older ', likedAt: T },
        { id: 'sig:a|gone', likedAt: T - 5 },
        { id: 'sig:a|readded', likedAt: T },
        { id: 'sig:a|same-ms', likedAt: T },
        { id: 'sig:a|mine', likedAt: 0 },
        { id: 'sig:a|mine', likedAt: T + 3 },
        { id: '   ' },
        { title: 'no id' },
        { id: 5 },
        null
      ]
    }
  },
  {
    name: 'liked songs: ids order by UTF-16 code unit',
    records: {
      'like:\u{ff5e}': rec({ likedAt: T }),
      'like:\u{1f600}': rec({ likedAt: T }),
      'like:Z': rec({ likedAt: T }),
      'like:a': rec({ likedAt: T })
    },
    tombstones: {},
    local: { likedSongs: [{ id: '\u{fffd}x' }, { id: '\u{1f601}' }, { id: 'B' }] }
  },
  {
    name: 'liked songs: every field of a like',
    records: {
      'like:sig:full': rec({
        title: '  Full  ',
        artist: 'Artist',
        album: 'Album',
        albumKey: 'artist|album',
        entryKey: 'entry',
        artUrl: ' HTTPS://art/full ',
        albumBrowseId: 'MPRE1',
        externalVideoId: 'vid1',
        externalStreamSource: ' youtube ',
        likedAt: T,
        extra: 'dropped'
      }),
      'like:sig:none': rec('not an object', T + 1)
    },
    tombstones: {},
    local: { likedSongs: 'not a list' }
  },
  {
    name: 'followed artists: spellings fold, put, upload, remove',
    records: {
      'artist:Daft Punk': rec({ name: 'Daft Punk', browseId: 'UC1', favoritedAtMs: T }),
      ' ARTIST:  Air\u00a0 ': rec({ name: 'Air', artUrl: 'http://img/air', followedAt: T + 10 }),
      'artist:justice': rec({ name: 'Justice', followedAt: T - 10 })
    },
    tombstones: { 'artist:Phoenix': tomb(T), 'artist:m83': tomb(T - 1) },
    local: {
      followedArtists: [
        { id: 'daft  PUNK', followedAt: T },
        { id: 'AIR', followedAt: T },
        { id: 'Justice', followedAt: T },
        { id: ' phoenix ', followedAt: T },
        { id: 'M83', followedAt: T },
        { id: 'Kavinsky', followedAt: T }
      ]
    }
  }
].map(({ name, records, tombstones, local }) => {
  const state = groupAccountRecords(records, tombstones)
  return {
    name,
    records,
    tombstones,
    local,
    state: { likedSongs: state.likedSongs, followedArtists: state.followedArtists },
    plan: accountMergePlan(local, state)
  }
})

writeFileSync(outFile('account-merge-reference.json'), JSON.stringify({ cases }, null, 2) + '\n')
console.log(`wrote ${outFile('account-merge-reference.json')}`)
