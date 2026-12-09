import os
ENABLE_PROXY_FIX = True
SESSION_COOKIE_SECURE = True
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{os.environ['SUPERSET_DB_PASSWORD']}"
    "@superset-db:5432/superset"
)

ROW_LIMIT = 5000
