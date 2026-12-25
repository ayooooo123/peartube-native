// Generates storage-format-reference.json: the app's own storage-folder table (test/fixtures/storage-format.json),
// written out only after the app's src/node/identity.js opens every case as the table says. The `preOpen` rows need the
// app's production worklet: the app's test/storage-format.test.js passes them, and they are carried here as written.
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { tmpdir } from 'node:os'
import { APP, load, outFile } from './app.mjs'

const { createIdentity } = await load('src/node/identity.js')
const { mnemonicToMasterSeed } = await load('src/mnemonic.js')
const { decryptVaultPayload } = await load('src/vault.js')
const table = JSON.parse(readFileSync(join(APP, 'test/fixtures/storage-format.json'), 'utf8'))
const HEX64 = /^[0-9a-f]{64}$/

function snapshot (dir, base = dir, out = {}) {
  for (const name of readdirSync(dir).sort()) {
    const path = join(dir, name)
    if (statSync(path).isDirectory()) snapshot(path, base, out)
    else out[path.slice(base.length + 1)] = readFileSync(path).toString('base64')
  }
  return out
}

const readJson = (dir, name) =>
  existsSync(join(dir, name)) ? JSON.parse(readFileSync(join(dir, name), 'utf8')) : null
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b)

// What the app did with one case, or why it does not match the table.
async function mismatch (c) {
  const dir = mkdtempSync(join(tmpdir(), 'peartube-storage-format-'))
  try {
    for (const [name, text] of Object.entries(c.files)) {
      mkdirSync(dirname(join(dir, name)), { recursive: true })
      writeFileSync(join(dir, name), text, { mode: 0o600 })
    }
    const before = snapshot(dir)
    const { expect } = c
    let id
    try {
      id = createIdentity({ storage: dir, vaultKey: c.vaultKey || null })
    } catch (err) {
      if (expect.result !== 'refuse') return `refused: ${err.message}`
      if (err.code !== expect.error) return `refused with ${err.code}, not ${expect.error}`
      if (!same(snapshot(dir), before)) return 'the refused folder changed'
      return null
    }
    if (expect.result === 'refuse') return `opened; the table refuses with ${expect.error}`
    if (expect.result === 'locked') {
      if (!id.isVaultLocked() || id.ensureVault() !== null) return 'the vault is not locked'
      const after = snapshot(dir)
      if (Object.keys(c.files).some((name) => after[name] !== before[name])) return 'a given file changed'
    } else {
      const vault = id.ensureVaultPersisted()
      if (c.accessKey) await id.addAccessKey(c.accessKey)
      if (c.enrollKey) {
        id.setupVault({ rawKeyHex: c.enrollKey })
        id.lockVault()
        rmSync(join(dir, 'identity.json'))
        id.unlockVault({ rawKeyHex: c.enrollKey })
      }
      id.saveIdentity()
      const { recovery, ...saved } = readJson(dir, 'identity.json')
      if (expect.recoveryWords) {
        // A seal differs on each write, so a second engine opens it from the file.
        const words = createIdentity({ storage: dir, vaultKey: c.vaultKey || null }).recoveryWords().mnemonic
        const own = expect.recoveryWords === 'minted'
          ? mnemonicToMasterSeed(words).toString('hex') === saved.masterSeed
          : words === expect.recoveryWords
        if (!own || recovery.channelKey !== vault.channelKey) return 'other recovery words'
      } else if (!same(recovery, expect.recovery)) return `recovery is ${JSON.stringify(recovery)}`
      const minted = expect.channelKey === 'minted'
      if (minted ? !HEX64.test(vault.channelKey) : vault.channelKey !== expect.channelKey) return 'another channel key'
      if (minted && !HEX64.test(saved.masterSeed)) return 'no minted seed'
      const identity = minted ? { ...expect.identity, masterSeed: saved.masterSeed } : expect.identity
      if (!same(saved, identity)) return `identity.json is ${JSON.stringify(saved)}`
      if (expect.vaultPayload) {
        const { nonce, ct } = readJson(dir, 'vault.enc')
        const payload = decryptVaultPayload(nonce, ct, Buffer.from(c.vaultKey, 'hex'))
        if (!same(payload, expect.vaultPayload)) return `the vault payload is ${JSON.stringify(payload)}`
      }
    }
    if (!same(readJson(dir, table.markerFile), { format: expect.format })) return 'another marker'
    return null
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
}

const failed = []
for (const c of table.cases) {
  const why = await mismatch(c)
  if (why) failed.push([c.name, why])
}
for (const [name, why] of failed) console.error(`app does not match "${name}": ${why}`)
if (failed.length) process.exit(1)

writeFileSync(outFile('storage-format-reference.json'), JSON.stringify(table, null, 2) + '\n')
console.log(`wrote ${outFile('storage-format-reference.json')}: ${table.cases.length} cases`)
