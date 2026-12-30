// A sandbox: one agent served to other machines by a Runtime with no app around it.
//
// What runs here is what runs in a cloud sandbox: the Runtime program, the agent's adapter and the agent. The
// Runtime keeps the sessions, serves ACP over TLS with a certificate of its own, and takes a phone or a desktop
// back after its connection broke. This script is the sandbox's supervisor: it starts the Runtime, asks it to
// serve, and writes the one line another machine needs, `wss://address/acp#token=…&fingerprint=…`.
//
// It also says how the sandbox is, in `status.json`: the line, when it began to serve, and whether a machine is
// connected or a session is at work. Whatever runs sandboxes reads that to know it serves and to stop it when
// it has been idle.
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

import { mkdirSync, renameSync } from "node:fs"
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
    ALWITH_RUNTIME_ATTENTION: join(home, "runtime")
  },
  stdin: "pipe",
  stdout: "pipe",
  stderr: "inherit"
})
for (const signal of ["SIGINT", "SIGTERM"] as const) process.on(signal, () => runtime.kill())

// The same token and certificate every time, so a machine that was told the line once stays paired.
const kept = Bun.file(join(home, "identity.json"))
const known: { token: string; identity: unknown } = (await kept.exists())
  ? await kept.json()
  : { token: crypto.randomUUID().replaceAll("-", "") + crypto.randomUUID().replaceAll("-", ""), identity: null }
const relay = process.env.SANDBOX_RELAY
const serve = {
  address,
  token: known.token,
  launch: { engine: "agent" },
  directory: work,
  identity: known.identity,
  relay
}
runtime.stdin.write(JSON.stringify({ id: 1, method: "acpServe", params: serve }) + "\n")

// How the sandbox is, written whole each time it changes so that a reader never sees half of it.
let status: { invitation: string; servedAt: number; busy: boolean; idleSince: number | null } | undefined
const say = async (served: { invitation: string; servedAt: number }, busy: boolean) => {
  if (status?.busy === busy) return
  status = { ...served, busy, idleSince: busy ? null : Date.now() }
  await Bun.write(join(home, "status.json.next"), JSON.stringify(status))
  renameSync(join(home, "status.json.next"), join(home, "status.json"))
}
// The Runtime is asked how it is every few seconds: who is connected, and which sessions are at work.
const ASKED_EVERY = 5000
let asked = 1
let links: { connected: boolean }[] | undefined
const ask = () => {
  links = undefined
  runtime.stdin.write(JSON.stringify({ id: ++asked, method: "acpServing" }) + "\n")
  runtime.stdin.write(JSON.stringify({ id: ++asked, method: "runStates" }) + "\n")
}

const decoder = new TextDecoder()
let pending = ""
for await (const chunk of runtime.stdout) {
  pending += decoder.decode(chunk, { stream: true })
  const lines = pending.split("\n")
  pending = lines.pop() as string
  for (const line of lines) {
    const frame = JSON.parse(line)
    if (typeof frame.id !== "number") continue
    if (frame.error) throw new Error(`The Runtime does not answer: ${JSON.stringify(frame.error)}`)
    if (frame.id !== 1) {
      // The two answers come in the order they were asked: who is connected, then the sessions.
      if (frame.id !== asked) links = frame.result.links
      else if (links) {
        const working = (frame.result as { state: string }[]).some((session) => session.state === "running")
        if (status) await say(status, links.some((link) => link.connected) || working)
      }
      continue
    }
    await Bun.write(kept, JSON.stringify({ token: known.token, identity: frame.result.identity }))
    const name = encodeURIComponent(process.env.SANDBOX_NAME ?? "Sandbox")
    const reached = process.env.SANDBOX_REACHED ?? address
    const met = relay ? `&relay=${encodeURIComponent(relay)}` : ""
    const invitation = `wss://${reached}/acp#token=${known.token}&fingerprint=${frame.result.fingerprint}&name=${name}${met}`
    await Bun.write(join(home, "invitation"), invitation)
    // Nobody is connected yet: it is idle from the moment it serves.
    await say({ invitation, servedAt: Date.now() }, false)
    setInterval(ask, ASKED_EVERY)
    console.log(`Serving at ${address}. The line to pair with is in ${join(home, "invitation")}`)
  }
}
process.exit(await runtime.exited)
