// Load the app's whole mirror graph. Only redirect the host's scripted inputs,
// not the providers' own dependencies or the channel-ready listener.
import { registerHooks } from 'node:module'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'

export async function loadMirror (app, { realFiles }) {
  const src = pathToFileURL(join(app, 'src') + '/').href
  const plants = './acquire-mirror-plants.mjs'
  const redirects = new Map([
    ['b4a', './acquire-mirror-b4a.mjs'],
    ['#logger', plants],
    ['./hiverelay.js', plants],
    ['./traffic.js', plants],
    ['./art.js', plants]
  ])
  if (!realFiles) {
    redirects.set('node:fs', './acquire-mirror-stubs.mjs')
    redirects.set('./state-file.js', './acquire-mirror-state-file.mjs')
  }
  const pending = new Set(redirects.keys())
  const hooks = registerHooks({
    resolve (specifier, context, nextResolve) {
      const parent = context.parentURL || ''
      const target = redirects.get(specifier)
      if (target && parent.startsWith(src) && /^(mirror(-[a-z]+)?|on-channel-ready)\.js$/.test(parent.slice(src.length))) {
        pending.delete(specifier)
        return { url: new URL(target, import.meta.url).href, format: 'module', shortCircuit: true }
      }
      return nextResolve(specifier, context)
    }
  })
  try {
    const host = await import(src + 'mirror.js')
    if (pending.size) throw new Error(`missing mirror imports: ${[...pending].join(', ')}`)
    return host
  } finally {
    hooks.deregister()
  }
}
