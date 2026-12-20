# tribox keeper container: shadow mode by default.
#
# Setup, in order:
#   1. python3 examples/keeper_main.py --init   # config.json + .env
#      (or: cp config.example.json config.json; touch .env)
#      then fill in real machine ids/base_urls and real keys, and
#      set a UNIQUE KEEPER_HOLDER_ID in .env per keeper process.
#   2. mkdir -p data/state
#      cp config.json data/config.json
#      sudo chown -R 10001:10001 data   # container uid writes state
#   3. docker build -t tribox-keeper .
#   4. docker run --rm \
#        -v "$PWD/.env:/run/secrets/keeper.env:ro" \
#        -v "$PWD/data:/data" tribox-keeper
#      Watch the shadow decisions in the logs; nothing executes.
#   5. Only after the shadow对照 period, add --execute (below).
# Optional sentinel: generate its machine table from the same
# config first (keeper_main.py --generate-sentinel wrangler.toml),
# then examples/deploy/deploy-sentinel.sh.
#
# The default CMD runs the keeper main loop in SHADOW mode (plan
# only, executes nothing).  After the shadow对照 period, open
# execution by overriding the command with the same arguments plus
# --execute:
#
#   docker run --rm -v "$PWD/.env:/run/secrets/keeper.env:ro" \
#     -v "$PWD/data:/data" tribox-keeper \
#     python examples/keeper_main.py \
#       --config /data/config.json \
#       --env-file /run/secrets/keeper.env \
#       --state-dir /data/state --execute
#
# Secrets come from the mounted .env file, parsed by the keeper
# itself (--env-file) -- deliberately NOT docker --env-file /
# compose env_file: Docker's env-file syntax (quoting/comment
# rules) differs from the keeper .env parser, so one file
# would mean two different secret values depending on the
# launcher.  One parser, one口径, in every template
# (systemd/Docker/cron).  config.json and state live in the
# /data volume.  Nothing
# secret is baked into the image (.dockerignore keeps .env, data/
# and config.json out of the build context).
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# Stdlib only -- no pip install, no network needed at build time.
COPY src/ ./src/
COPY examples/ ./examples/
COPY config.example.json ./config.example.json

# Non-root.  /data is the only writable path (config + state);
# make the host ./data directory writable by uid 10001, e.g.
#   mkdir -p data/state && sudo chown -R 10001:10001 data
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin keeper \
    && mkdir -p /data/state \
    && chown -R keeper:keeper /data
USER keeper

VOLUME ["/data"]

# Default: shadow main loop (no --execute).  See header comment.
CMD ["python", "examples/keeper_main.py", \
     "--config", "/data/config.json", \
     "--env-file", "/run/secrets/keeper.env", \
     "--state-dir", "/data/state"]
