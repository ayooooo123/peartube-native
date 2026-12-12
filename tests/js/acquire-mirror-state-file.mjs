// Minimal `src/state-file.js` for the acquire/mirror in-memory harnesses: the app's `readJsonState` and
// `writeJsonState` over `acquire-mirror-stubs.mjs`, keeping the same payload bytes (a trailing newline) and the
// same `write tmp + rename` call the Rust port's fake filesystem records. The in-memory harnesses exercise happy
// paths only; the quarantine/block machinery of the real module is exercised elsewhere (identity/http/settings).
import * as fs from './acquire-mirror-stubs.mjs'

export class StateFileError extends Error {
  constructor (code, message, { filePath } = {}) {
    super(message)
    this.name = 'StateFileError'
    this.code = code
    this.filePath = filePath
  }
}

export function readJsonState (filePath, { onMissing = () => null, validate = null, allowEmpty = false } = {}) {
  let text
  try {
    text = fs.readFileSync(filePath)
  } catch (err) {
    if (err?.code === 'ENOENT') return typeof onMissing === 'function' ? onMissing() : onMissing
    throw err
  }
  if (allowEmpty && !text.trim()) return typeof onMissing === 'function' ? onMissing() : onMissing
  let parsed
  try {
    parsed = JSON.parse(text)
    if (validate && validate(parsed) === false) throw new Error('State file failed schema validation')
  } catch (err) {
    throw new StateFileError('STATE_FILE_CORRUPT', `Corrupt state file ${filePath}: ${err?.message || String(err)}`, { filePath })
  }
  return parsed
}

export function writeJsonState (filePath, value, { mode = null, spaces = 2 } = {}) {
  const payload = JSON.stringify(value, null, spaces) + '\n'
  const tmp = `${filePath}.tmp`
  fs.writeFileSync(tmp, payload, mode === null ? {} : { mode })
  fs.renameSync(tmp, filePath)
}
