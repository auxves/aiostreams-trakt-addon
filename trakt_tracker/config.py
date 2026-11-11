import os


class Config:
    def __init__(self, environ=None):
        env = os.environ if environ is None else environ
        self.install_key = env.get("INSTALL_KEY", "")
        self.trakt_client_id = env.get("TRAKT_CLIENT_ID", "")
        self.trakt_client_secret = env.get("TRAKT_CLIENT_SECRET", "")
        self.trakt_api_base = env.get("TRAKT_API_BASE", "https://api.trakt.tv").rstrip("/")
        self.data_dir = env.get("DATA_DIR", "./data")
        self.port = int(env.get("PORT", "8787"))
        self.base_url = env.get("BASE_URL", "").rstrip("/")
        self.worker_poll_seconds = float(env.get("WORKER_POLL_SECONDS", "1"))

    @property
    def trakt_configured(self):
        return bool(self.trakt_client_id and self.trakt_client_secret)
