set -eu
superset db upgrade
superset fab create-admin --username admin --firstname Bank --lastname Guard --email admin@localhost.local --password "$ADMIN_PASSWORD" || superset fab list-users | grep admin
superset init
python /bank/seed.py
exec gunicorn -w 1 --timeout 180 -b 0.0.0.0:8088 'superset.app:create_app()'
