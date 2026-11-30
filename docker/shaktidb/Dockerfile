# syntax=docker/dockerfile:1
# ShaktiDB for the laptop model only (docker/sim). The package is NOT in this repo; pass the folder
# that holds it as a named build context:
#   docker build --build-context pkg=/root --build-arg DEB=shaktidb-18_18.6.3.0-1~ubuntu24.04_amd64.deb \
#     -t rrb-shaktidb:18.6.3.0 docker/shaktidb
FROM ubuntu:24.04
ARG DEB
RUN --mount=type=bind,from=pkg,target=/pkg \
    apt-get update \
 && apt-get install -y --no-install-recommends /pkg/${DEB} locales tzdata \
      libgssapi-krb5-2 libldap2 libcurl4t64 libreadline8t64 libxslt1.1 libpython3.12t64 libtcl8.6 \
 && rm -rf /var/lib/apt/lists/* \
 && locale-gen en_US.UTF-8 C.UTF-8 >/dev/null
RUN set -e; bin=$(dirname "$(ls /usr/lib/postgresql/*/bin/postgres | head -1)"); ln -s "$bin" /opt/sdb-bin \
 && id postgres >/dev/null 2>&1 || useradd -r -m -d /var/lib/postgresql -s /bin/bash postgres; \
    mkdir -p /var/lib/shaktidb/data /var/lib/shaktidb/keyring /var/run/postgresql && chmod 700 /var/lib/shaktidb/data /var/lib/shaktidb/keyring && chown -R postgres:postgres /var/lib/shaktidb /var/run/postgresql
COPY entrypoint.sh /usr/local/bin/sdb-entrypoint
ENV PATH=/opt/sdb-bin:$PATH PGDATA=/var/lib/shaktidb/data LANG=C.UTF-8
USER postgres
EXPOSE 5432
STOPSIGNAL SIGINT
ENTRYPOINT ["/usr/local/bin/sdb-entrypoint"]
