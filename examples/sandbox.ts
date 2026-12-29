// A sandbox: one agent served to other machines by a Runtime with no app around it.
//
// What runs here is what runs in a cloud sandbox: the Runtime program, the agent's adapter and the agent. The
// Runtime keeps the sessions, serves ACP over TLS with a certificate of its own, and takes a phone or a desktop
// back after its connection broke. This script is the sandbox's supervisor: it starts the Runtime, asks it to
// serve, and writes the one line another machine needs, `wss://address/acp#token=…&fingerprint=…`.
//
//   SANDBOX_RUNTIME    the Runtime program
//   SANDBOX_ENGINE     how the agent is started, as an entry of the engines table: {"command", "args", "env"}
//   SANDBOX_HOME       the sandbox's own directory: sessions open in `work` there, and the line is `invitation`
//   SANDBOX_NAME       what it calls itself to the machines that pair with it (default Sandbox)
//   SANDBOX_ADDRESS    where it listens (default 127.0.0.1:47932)
//   SANDBOX_REACHED    the address other machines are told, when it is not the one it listens at
//   SANDBOX_RELAY      a relay other machines meet it at when they do not reach that address
//
// Everything else in the environment is the agent's (its home, its keys).

import { mkdirSync } from "node:fs"
import { join } from "node:path"

const required = (name: string) => {
  const value = process.env[name]
  if (!value) throw new Error(`${name} is not set`)
  return value
}
const home = required("SANDBOX_HOME")
const address = process.env.SANDBOX_ADDRESS ?? "127.0.0.1:47932"
const work = join(home, "work")
mkdirSync(work, { recursive: true })

const runtime = Bun.spawn([required("SANDBOX_RUNTIME")], {
  env: {
    ...process.env,
    ALWITH_RUNTIME_ENGINES: JSON.stringify({ agent: JSON.parse(required("SANDBOX_ENGINE")) }),
    ALWITH_RUNTIME_JOURNAL: join(home, "runtime", "sessions"),
    ALWITH_RUNTIME_ATTENTION: join(home, "runtime"),
  },
  stdin: "pipe",
  stdout: "pipe",
  stderr: "inherit",
})
for (const signal of ["SIGINT", "SIGTERM"] as const) process.on(signal, () => runtime.kill())

// The same token and certificate every time, so a machine that was told the line once stays paired.
const kept = Bun.file(join(home, "identity.json"))
const known: { token: string; identity: unknown } = (await kept.exists())
  ? await kept.json()
  : { token: crypto.randomUUID().replaceAll("-", "") + crypto.randomUUID().replaceAll("-", ""), identity: null }
const relay = process.env.SANDBOX_RELAY
const serve = { address, token: known.token, launch: { engine: "agent" }, directory: work, identity: known.identity, relay }
runtime.stdin.write(JSON.stringify({ id: 1, method: "acpServe", params: serve }) + "\n")

const decoder = new TextDecoder()
let pending = ""
for await (const chunk of runtime.stdout) {
  pending += decoder.decode(chunk, { stream: true })
  const lines = pending.split("\n")
  pending = lines.pop() as string
  for (const line of lines) {
    const frame = JSON.parse(line)
    if (frame.id !== 1) continue
    if (frame.error) throw new Error(`The Runtime does not serve: ${JSON.stringify(frame.error)}`)
    await Bun.write(kept, JSON.stringify({ token: known.token, identity: frame.result.identity }))
    const name = encodeURIComponent(process.env.SANDBOX_NAME ?? "Sandbox")
    const reached = process.env.SANDBOX_REACHED ?? address
    const met = relay ? `&relay=${encodeURIComponent(relay)}` : ""
    await Bun.write(join(home, "invitation"), `wss://${reached}/acp#token=${known.token}&fingerprint=${frame.result.fingerprint}&name=${name}${met}`)
    console.log(`Serving at ${address}. The line to pair with is in ${join(home, "invitation")}`)
  }
}
process.exit(await runtime.exited)
