# syntax=docker/dockerfile:1
# rrb-kit image: k6 + psql 18 + sysstat + python3 + the kit (run_test.sh, samplers, analysis, load
# scripts, DB and feature scripts). One image for load generators, DB-host samplers and analysis.
#   docker build -t rrb-kit:1.0.0 .
# Usage: docker/README.md.  Results go to /kit/results (mount a host folder there).
ARG K6_VERSION=2.4.0
FROM grafana/k6:${K6_VERSION} AS k6

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl gnupg python3 python3-numpy \
      sysstat procps iproute2 \
 && install -d /usr/share/postgresql-common/pgdg \
 && curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc \
 && echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt bookworm-pgdg main" \
      > /etc/apt/sources.list.d/pgdg.list \
 && apt-get update && apt-get install -y --no-install-recommends postgresql-client-18 \
 && apt-get purge -y gnupg && apt-get autoremove -y && rm -rf /var/lib/apt/lists/*
COPY --from=k6 /usr/bin/k6 /usr/local/bin/k6
WORKDIR /kit
COPY run_test.sh ./
COPY analysis analysis
COPY load load
COPY db db
COPY features features
COPY docker/kit-entrypoint.sh /usr/local/bin/kit
ENV KEYS=/data/keys.csv PYTHONDONTWRITEBYTECODE=1
VOLUME ["/kit/results", "/data"]
ENTRYPOINT ["/usr/local/bin/kit"]
CMD ["help"]
