// Makes a Corestore of the app with two named cores, for the Rust store's read of their names.
import { createRequire } from 'node:module'
const require = createRequire(process.env.PEARTUBE_APP + '/package.json')
const Corestore = require('corestore')
const store = new Corestore(process.argv[2])
const made = {}
for (const [label, core] of [
  ['local', store.namespace('tracker').get({ name: 'local' })],
  ['media', store.get({ name: 'video:sample' })]
]) {
  await core.append([Buffer.from('block')])
  made[label] = core.discoveryKey.toString('hex')
  await core.close()
}
await store.close()
console.log(JSON.stringify(made))
