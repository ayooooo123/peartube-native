// Passes the scripted Bare.IPC channel straight through to worker.js without bare-stow framing.
export default {
  attach (ipc) {
    ipc.run = (factory, ctx) => factory()(ctx, () => {})
    return ipc
  }
}
