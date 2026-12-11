FROM apache/superset:6.1.0

USER root
RUN uv pip install --python /app/.venv/bin/python psycopg2-binary==2.9.11 \
    && install -d -o superset -g superset /var/lib/tubes-superset
USER superset
