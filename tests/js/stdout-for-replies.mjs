// A JSON-lines harness owns its stdout: each line is one reply that the Rust test parses. The app logs through
// `console` (src/log-node.js), and Node's `console.log`, `info` and `debug` write to stdout, so they go to stderr here.
// Import this first, before the app's modules.
for (const level of ['log', 'info', 'debug']) console[level] = console.error
