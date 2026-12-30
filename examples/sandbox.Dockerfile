# A sandbox as an image: the Runtime, the agent's adapter and the agent, and nothing else.
#
#   docker build -f examples/sandbox.Dockerfile --build-context adapter=<directory holding codex-acp-v2.mjs> -t alwith-sandbox .
#   docker run -v <a directory of its own>:/sandbox -e SANDBOX_RELAY=wss://relay.alwith.ai/v1/ws alwith-sandbox
#
# The directory is the sandbox's own: the agent's home is `codex` in it (its config and keys), sessions open in
# `work`, and the line another machine pairs with is written to `invitation`. No port is published: a machine
# that does not reach the sandbox meets it at the relay.
FROM rust:1-slim AS runtime
WORKDIR /src
COPY . .
RUN cargo build --release -p alwith-runtime

FROM oven/bun:1-slim
ARG CODEX=0.180.0
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates git ripgrep \
 && rm -rf /var/lib/apt/lists/*
RUN mkdir /opt/codex && cd /opt/codex && bun add @openai/codex@${CODEX} \
 && ln -s "$(find /opt/codex -type f -name codex -path '*vendor*')" /usr/local/bin/codex \
 && codex --version
COPY --from=runtime /src/target/release/alwith-runtime /usr/local/bin/alwith-runtime
COPY --from=adapter codex-acp-v2.mjs /opt/adapter/codex-acp-v2.mjs
COPY examples/sandbox.ts /opt/sandbox.ts
# The sandbox's directory is its user's, also when it is a new volume.
RUN mkdir /sandbox && chown bun:bun /sandbox
ENV SANDBOX_RUNTIME=/usr/local/bin/alwith-runtime \
    SANDBOX_ENGINE='{"command":"/usr/local/bin/bun","args":["--no-install","/opt/adapter/codex-acp-v2.mjs"],"env":{"CODEX_PATH":"/usr/local/bin/codex"}}' \
    SANDBOX_HOME=/sandbox \
    HOME=/sandbox \
    CODEX_HOME=/sandbox/codex \
    SANDBOX_ADDRESS=0.0.0.0:47932 \
    SANDBOX_REACHED=127.0.0.1:9
USER bun
CMD ["bun", "/opt/sandbox.ts"]
