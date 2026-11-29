import os
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "dev-secret-change-me")
SQLALCHEMY_DATABASE_URI = "postgresql://admin:admin@postgres:5432/superset"
WTF_CSRF_ENABLED = True
