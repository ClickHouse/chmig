FROM python:3.12-slim

# pg_dump must be at least as new as the Heroku server, so install the newest
# client from the PostgreSQL apt repo.
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates gnupg \
 && install -d /usr/share/postgresql-common/pgdg \
 && curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc \
 && . /etc/os-release \
 && echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt ${VERSION_CODENAME}-pgdg main" > /etc/apt/sources.list.d/pgdg.list \
 && apt-get update && apt-get install -y --no-install-recommends postgresql-client-18 \
 && apt-get purge -y curl gnupg && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml ./
COPY chmig ./chmig
RUN pip install --no-cache-dir .

RUN useradd -m chmig
USER chmig
# No ENTRYPOINT, so Heroku (heroku.yml `run:`) and `docker run IMAGE chmig ...`
# can both name the command.
CMD ["chmig", "--help"]
