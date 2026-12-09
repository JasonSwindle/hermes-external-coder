# pi-runner: the bridge plus the pi engine, in one container that is not the gateway's.
#
# Everything is pinned: the base image by digest, every apt package by version, and pi by
# exact version. A rebuild a month from now either produces the same image or fails loudly.
FROM node:24-bookworm-slim@sha256:f3690d9da7fcdea20facb2f14f08cbd0f6e442164d8b4bae44f11e850597b48f

RUN apt-get update \
  && apt-get install -y --no-install-recommends \
       ca-certificates=20250419~deb12u2 \
       git=1:2.39.5-0+deb12u3 \
       ripgrep=13.0.0-4+b2 \
       python3=3.11.2-1+b1 \
  && rm -rf /var/lib/apt/lists/*

RUN npm install -g --ignore-scripts @earendil-works/pi-coding-agent@1.8.0

# The package, the wrapper and the house MQTT client, baked in rather than mounted.
COPY src/ /opt/pi-runner/src/
COPY bin/ /opt/pi-runner/bin/
COPY vendor/ /opt/pi-runner/vendor/
# Runtime dependencies come from the lockfile; mqtt is the only production dependency.
COPY package.json package-lock.json tsconfig.json /opt/pi-runner/
RUN cd /opt/pi-runner && npm ci --omit=dev
# The wrapper stays at the path docker/pi-runner-service.yml names in PI_RUN; vendor/pi_run.py
# is its source of truth in this repository.
COPY vendor/pi_run.py /opt/pi-runner/pi_run.py
RUN chmod 0755 /opt/pi-runner/pi_run.py /opt/pi-runner/vendor/pi_run.py /opt/pi-runner/bin/mqtt-req
ENV PI_RUN=/opt/pi-runner/pi_run.py

# The wrapper's default binary path is the host's install; inside the image npm puts it here.
ENV PI_BIN=/usr/local/bin/pi
# The container runs as uid 1000, so its home must exist and belong to it before pi writes
# its session store there.
RUN mkdir -p /home/pi/.pi/agent && chown -R 1000:1000 /home/pi
WORKDIR /work
ENTRYPOINT ["node", "/opt/pi-runner/src/hermes_external_coder/bridge.ts"]
