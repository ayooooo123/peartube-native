// Fails when the `web` stage of `relay.Dockerfile` would not build against the app at JS_REF: it copies the paths
// its `COPY peartube/...` lines name, and only those, into an empty folder and renders the page there the way the
// stage does, with no `node_modules`. A module `src/ui.js` imports that the stage does not copy fails here,
// before it fails the image build at a release.
import { execFileSync } from 'node:child_process'
import { cpSync, existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { APP } from './app.mjs'

const here = dirname(fileURLToPath(import.meta.url))
const dockerfile = readFileSync(join(here, '..', '..', 'relay.Dockerfile'), 'utf8')

const stage = dockerfile.split(/^FROM /m).find(s => /^\S+\s+AS\s+web\s*$/m.test(s.split('\n')[0]))
if (!stage) throw new Error('relay.Dockerfile has no `FROM ... AS web` stage')
const copies = [...stage.matchAll(/^COPY\s+peartube\/(\S+)\s+(\S+)\s*$/gm)].map(([, from, to]) => ({ from, to }))
if (!copies.some(c => c.to === 'src/ui.js')) throw new Error('the web stage does not copy src/ui.js')

const dir = mkdtempSync(join(tmpdir(), 'relay-web-stage-'))
try {
  for (const { from, to } of copies) {
    if (!existsSync(join(APP, from))) throw new Error(`the web stage copies ${from}, which the app does not have`)
    cpSync(join(APP, from), join(dir, to), { recursive: true })
  }
  const render = "import('./src/ui.js').then(m => { if (typeof m.page !== 'string' || !m.page) process.exit(3) })"
  try {
    execFileSync(process.execPath, ['-e', render], { cwd: dir, stdio: ['ignore', 'ignore', 'pipe'] })
  } catch (err) {
    const why = String(err.stderr || err.message).split('\n').find(l => /Error/.test(l)) || 'no page'
    console.error(`relay.Dockerfile's web stage cannot render the page from ${copies.map(c => c.from).join(', ')}:`)
    console.error(`  ${why.trim()}`)
    console.error('  copy every file src/ui.js imports with a `COPY peartube/<path> <path>` line')
    process.exit(1)
  }
  console.log(`ok   relay.Dockerfile web stage renders the page from ${copies.map(c => c.from).join(', ')}`)
} finally {
  rmSync(dir, { recursive: true, force: true })
}
