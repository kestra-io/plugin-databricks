# Build stage: gcc / g++ / libc6-dev are only needed to compile pandas 1.3.4 (pinned by databricks-sql-cli, no wheel for
# Python 3.11), they don't ship in the final image.
FROM python:3.11-slim-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    g++ \
    libc6-dev \
    && rm -rf /var/lib/apt/lists/*
# The CLI lives in its own venv, so the final image only copies /opt/venv and never overlays the base image's /usr/local.
RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH
# From here on, pip / python resolve to the venv
RUN pip install --no-cache-dir --upgrade pip setuptools wheel
# databricks-sql-cli pins pandas 1.3.4, which builds from source on 3.11 and needs pkg_resources (dropped in newer setuptools)
# pyarrow 26+ requires numpy 2, while the CLI pins numpy 1.23.4 (pyarrow doesn't declare numpy, so pip check can't see it)
RUN echo "setuptools<81" > /tmp/build-constraints.txt && PIP_CONSTRAINT=/tmp/build-constraints.txt PIP_BUILD_CONSTRAINT=/tmp/build-constraints.txt pip install --no-cache-dir databricks-sql-cli "pyarrow<26"
# databricks-sql-cli / databricks-sql-connector 2.5.2 pin sqlparse <0.5, thrift <0.17 and oauthlib <4 (all with known CVEs, and
# upstream is unmaintained), so override the three pins after the CLI install. The CLI and the connector only use stable APIs of
# these packages; the smoke tests of the publish workflow exercise them. Revert an override if it breaks the CLI.
RUN pip install --no-cache-dir "sqlparse>=0.6.0" "thrift>=0.24.0" "oauthlib>=4.0.1"
# pip check now reports exactly the three overridden pins above: tolerate those conflicts and still fail on any other one.
RUN ! pip check | grep -v -E "^No broken requirements found\.$" | grep -v -E " has requirement (sqlparse|thrift|oauthlib)[^,]*(,[^,]*)*, but you have (sqlparse|thrift|oauthlib) "
# setuptools / wheel were only needed to build pandas. A plain uninstall works as nothing is overlaid; nothing imports pkg_resources at runtime
RUN pip uninstall -y setuptools wheel

FROM python:3.11-slim-trixie
LABEL org.opencontainers.image.source=https://github.com/kestra-io/plugin-databricks
LABEL org.opencontainers.image.description="Image with the latest databricks-sql-cli package"
RUN apt-get update && apt-get upgrade -y && rm -rf /var/lib/apt/lists/*
COPY --from=build /opt/venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH
# The base image ships its own pip, setuptools and wheel in /usr/local: upgrade pip and drop setuptools / wheel (only needed to build
# pandas in the build stage). Use the base interpreter explicitly: `pip` now resolves to the venv. The wheels bundled in
# ensurepip/_bundled are kept on purpose, `python -m venv` needs them.
RUN /usr/local/bin/python -m pip install --no-cache-dir --upgrade pip \
    && /usr/local/bin/python -m pip uninstall -y setuptools wheel
# Unprivileged user (fixed UID/GID 1000) with a writable HOME. The container itself starts as root
# and databricks-sql-cli-entrypoint.sh drops to this user: Kestra creates the task working directory as root.
RUN groupadd --gid 1000 kestra \
    && useradd --uid 1000 --gid kestra --create-home --home-dir /home/kestra --shell /bin/sh kestra
RUN mkdir -p /home/kestra/.dbsqlcli && \
    echo "[main]" > /home/kestra/.dbsqlcli/dbsqlclirc && \
    echo "table_format = psql" >> /home/kestra/.dbsqlcli/dbsqlclirc && \
    echo "smart_completion = True" >> /home/kestra/.dbsqlcli/dbsqlclirc && \
    echo "multi_line = True" >> /home/kestra/.dbsqlcli/dbsqlclirc && \
    echo "keyword_casing = auto" >> /home/kestra/.dbsqlcli/dbsqlclirc && \
    echo "auto_retry = False" >> /home/kestra/.dbsqlcli/dbsqlclirc && \
    chown -R kestra:kestra /home/kestra/.dbsqlcli
COPY --chmod=0755 dockerfiles/databricks-sql-cli-entrypoint.sh /usr/local/bin/kestra-entrypoint.sh
# SEC-0091: the container starts as root on purpose so kestra-entrypoint.sh can chown the root:root working dir
# created by the Kestra runner, then drops to UID 1000 with setpriv before running user commands.
# nosemgrep: dockerfile.security.missing-user-entrypoint.missing-user-entrypoint
ENTRYPOINT ["/usr/local/bin/kestra-entrypoint.sh"]
