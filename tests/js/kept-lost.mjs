// Leaves the files of a lost list of saved copies as the app writes them, for the Rust engine's read.
import { readdirSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'

const app = join(process.env.PEARTUBE_APP, 'src/node/kept-copies.js')
const { createKeptCopies } = await import(pathToFileURL(app).href)
const [dir, key] = process.argv.slice(2)

// A list that was cut short: the app moves it aside and looks for the names.
writeFileSync(join(dir, 'kept-copies.json'), `["${key}"`)
createKeptCopies(dir).settle([])
const files = readdirSync(dir).filter((name) => name.startsWith('kept-copies'))
console.log(JSON.stringify(files.sort()))
