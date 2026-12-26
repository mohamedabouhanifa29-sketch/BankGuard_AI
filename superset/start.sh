set -eu
superset db upgrade
if ! superset fab list-users | grep -Eq 'username:[[:space:]]*admin([[:space:]|]|$)'; then
  superset fab create-admin --username admin --firstname Bank --lastname Guard --email admin@localhost.local --password "$ADMIN_PASSWORD"
fi
superset init
python /bank/seed.py
exec gunicorn -w 1 -k gthread --threads 6 --keep-alive 3 --timeout 120 -b 0.0.0.0:8088 'superset.app:create_app()'
