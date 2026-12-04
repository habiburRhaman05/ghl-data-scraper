"""Settings loaded from environment / .env (see .env.example)."""

from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    api_title: str = "GHL Contact Enrichment API"

    # --- auth ---------------------------------------------------------------
    # Key GHL sends with each contact (X-API-Key header or ?key= query param).
    # Leave empty to accept unauthenticated intake (NOT recommended in prod).
    intake_api_key: str = ""
    # Key for the dashboard + /api/jobs admin routes.
    admin_api_key: str = ""

    # Kept as a plain string: pydantic-settings JSON-decodes list fields.
    cors_origins: str = "*"

    # --- GHL outbound webhook ----------------------------------------------
    ghl_webhook_url: str = (
        "https://services.leadconnectorhq.com/hooks/EuneI4IufiOa69q853Qq/"
        "webhook-trigger/6838a348-0d43-47da-a6c3-b16e66367e13"
    )
    webhook_max_attempts: int = 6        # per delivery round, exponential backoff
    webhook_timeout: int = 20
    webhook_max_per_sec: float = 5.0     # global throttle towards GHL
    # Failed deliveries are re-tried automatically every N seconds
    # (0 disables). The job file stays on disk until it gets through.
    webhook_redeliver_interval: int = 600
    webhook_redeliver_max_rounds: int = 12

    # --- queue / workers -----------------------------------------------------
    data_dir: str = "data"               # job files live in data/jobs/
    workers: int = 10                    # websites scraped in parallel
    job_retention_days: int = 7          # finished jobs are pruned after this

    # --- scraper -------------------------------------------------------------
    scrape_max_pages: int = 8            # homepage + best internal pages
    scrape_timeout: int = 15             # per HTTP request, seconds
    scrape_job_budget: int = 90          # max seconds spent on one website
    scrape_max_bytes: int = 3_000_000    # ignore responses larger than this
    scrape_default_region: str = "US"    # phone parsing when no country known
    scrape_block_private_ips: bool = True

    # --- scraping-API fallback for sites with bot protection ---------------
    # scraperapi | scrapingbee | zenrows | custom   (empty = disabled)
    scrape_provider: str = ""
    scrape_provider_key: str = ""
    scrape_provider_params: str = ""       # empty = provider's preset
    scrape_provider_url: str = ""          # custom only, must contain {url}
    scrape_provider_mode: str = "fallback"  # fallback | always
    scrape_provider_timeout: int = 70
    scrape_provider_max_pages: int = 4     # per website (cost control)
    scrape_provider_extra_budget: int = 120

    @property
    def cors_origin_list(self) -> list[str]:
        return [o.strip() for o in self.cors_origins.split(",") if o.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
