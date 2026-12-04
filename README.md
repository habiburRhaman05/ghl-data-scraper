# GHL Contact Enrichment API

GHL sends a contact (with its website) → this backend crawls the website →
finds emails, phones, address, founder/owner, social profiles and more →
POSTs the result back to a GHL inbound webhook, split into:

- **`new_data`**: fields the CRM contact is **missing** that were found on the website
- **`changes`**: fields the CRM **has**, but the website shows something **different**

No database. No AI. Python + FastAPI + requests/BeautifulSoup. Built-in dashboard.

```
GHL workflow ──POST /api/enrich──►  saved to data/jobs/<id>.json  ──► 202 (instant)
                                         │
                               worker pool (WORKERS threads)
                                         │  crawl homepage + contact/about/team pages
                                         ▼
                         compare with CRM data ──► POST GHL inbound webhook
                                                   (retries + auto re-delivery)
```

---

## Quick start

```bash
cd custom-python-scraper
python -m venv .venv && .venv\Scripts\activate         # Windows
# python3 -m venv .venv && source .venv/bin/activate   # Linux
pip install -r requirements.txt
cp .env.example .env        # set INTAKE_API_KEY and ADMIN_API_KEY
uvicorn app.main:app --port 8000
```

- Dashboard: <http://localhost:8000/admin/dashboard> (log in with `ADMIN_API_KEY`)
- API docs: <http://localhost:8000/docs>

Try one website without GHL in the dashboard's **Test a website** box, or:

```bash
python -m scraper.site_scraper hubspot.com
```

---

## GHL setup

### 1. Send contacts here (GHL workflow → Webhook action)

| | |
|---|---|
| Method | `POST` |
| URL | `https://YOUR-SERVER/api/enrich?key=YOUR_INTAKE_API_KEY` |
| (or header) | `X-API-Key: YOUR_INTAKE_API_KEY` |

The standard GHL webhook payload works as-is (`contact_id`, `email`, `phone`,
`company_name`, `address1`, `city`, `state`, `postal_code`, `country`, ...).
If the contact's website is a custom field, add it under **Custom Data** as
`website`. Any of the field names in `app/enrich.py → FIELD_ALIASES` are
recognised (for example `website`, `Website URL`, `company_website`).

If a contact has no website, the domain of a company email (not gmail/yahoo/…)
is used instead (`website_source: "email_domain"`).

The endpoint also accepts a JSON array or `{"contacts": [...]}` (up to 1000 per call).
Add `&dry_run=true` to scrape without sending the result to GHL.

Response (immediate):

```json
{"accepted": 1, "queue_depth": 0,
 "jobs": [{"job_id": "1796363863328-8516a622", "contact_id": "abc123", "website": "acme.com", "warning": null}]}
```

### 2. Receive results (GHL Inbound Webhook trigger)

Set `GHL_WEBHOOK_URL` in `.env` (the provided URL is the default). Each finished
contact is POSTed there:

```json
{
  "job_id": "1796363863328-8516a622",
  "contact_id": "abc123",
  "contact_name": "Jo Test",
  "contact_email": "old@acmeplumbing.com",
  "website": "https://acmeplumbing.com/",
  "website_source": "contact",
  "status": "success",
  "message": "",
  "has_new_data": true,  "new_fields_count": 6,
  "has_changes": true,   "changes_count": 2,

  "new_data": {
    "address1": "500 Congress Avenue, Suite 210",
    "state": "TX", "postal_code": "78701",
    "founder_name": "Maria Gonzalez", "founder_title": "Founder & CEO",
    "facebook_url": "https://www.facebook.com/acmeplumbingatx",
    "linkedin_url": "https://www.linkedin.com/company/acme-plumbing-atx"
  },
  "changes": {
    "email": {"crm_value": "old@oldco.com", "website_value": "hello@acmeplumbing.com"},
    "city":  {"crm_value": "Dallas",        "website_value": "Austin"}
  },
  "scraped": { "...every field found, flat...": "" },
  "pages_scanned": ["https://acmeplumbing.com/", "https://acmeplumbing.com/contact"],
  "processed_at": "2026-12-04T05:57:53+00:00"
}
```

In the GHL workflow, map e.g. `{{inboundWebhookRequest.contact_id}}` to find the
contact and `{{inboundWebhookRequest.new_data.founder_name}}` to update fields.

**`status` values:** `success` · `no_data` (site loaded, nothing found) ·
`unreachable` (site down / domain does not exist) · `blocked` (site is up but its bot protection refused us, HTTP 401/403/429/503) · `error` (no website on contact, etc.).
A result is sent for **every** contact, so the workflow always gets an answer.

**Fields** (in `new_data`, `changes` and `scraped`):
`company_name, email, additional_emails, phone, additional_phones, address1, city,
state, postal_code, country, full_address, founder_name, founder_title,
other_people, facebook_url, instagram_url, linkedin_url, twitter_url, youtube_url,
tiktok_url, pinterest_url, yelp_url, google_business_url, whatsapp, telegram_url,
threads_url, snapchat_url, description, logo_url, business_hours, business_type,
founded_year, contact_page_url, website`

**How "same" is decided:** values are normalised before comparing, so these are
*not* reported as changes:

- `(512) 555-0143` vs `+15125550143`
- `Texas` vs `TX`
- `USA` vs `US`
- `twitter.com/Acme/` vs `x.com/acme`
- `Acme Plumbing Co` vs `Acme Plumbing LLC`
- `123 Main Street` vs `123 Main St, Suite 4`

An email counts as a change only when the domain differs. For example,
`jane@acme.com` vs `info@acme.com` is not a change; `info@` is added to
`new_data.additional_emails` instead.

---

## Load and reliability

- **Instant intake.** Each request is one small file write, then `202`. A burst
  of 150 simultaneous requests was accepted in about 1 second.
- **No lost requests.** The job is on disk before GHL gets its `202`. On
  restart or crash, every unfinished job is resumed: a test killed the server
  mid-batch and all 60 contacts were still delivered.
- **Parallel scraping.** `WORKERS` websites at a time (default 10). Each site
  is capped at `SCRAPE_MAX_PAGES` pages and `SCRAPE_JOB_BUDGET` seconds, so
  one slow site cannot block the queue. A typical site takes 2–10s, so 10
  workers handle roughly 100–300 contacts per minute. Raise `WORKERS` on a
  bigger server (20–40 is fine on 2 GB+ RAM).
- **Webhook retries.** Each delivery is tried up to `WEBHOOK_MAX_ATTEMPTS`
  times with backoff on 429/5xx/network errors. It is throttled to
  `WEBHOOK_MAX_PER_SEC`. Jobs that still fail are retried automatically every
  `WEBHOOK_REDELIVER_INTERVAL` seconds, and from the dashboard.
- **Cleanup.** Finished jobs are deleted after `JOB_RETENTION_DAYS`. Failed
  jobs are kept until they are delivered.
- **Delivery is at-least-once.** If the process is killed exactly while
  posting to GHL, that one result may be sent twice. Make the GHL workflow
  idempotent, for example "update contact".
- **Run exactly one uvicorn process** (`--workers 1`). The queue lives in
  that process. Scale with `WORKERS`, not with `--workers`.
- **SSRF guard.** URLs that resolve to private or internal IPs are refused
  (`SCRAPE_BLOCK_PRIVATE_IPS`).

---

## API

| Route | Auth | |
|---|---|---|
| `POST /api/enrich` | intake key | queue contact(s) |
| `GET /health` | – | liveness + queue depth |
| `GET /admin/dashboard` | admin key (in page) | dashboard |
| `GET /api/stats` | admin | counts, queue, throughput |
| `GET /api/jobs?status=&q=&limit=&offset=` | admin | list jobs |
| `GET /api/jobs/{id}` | admin | full job: input, scrape, result, delivery log |
| `POST /api/jobs/{id}/retry[?rescrape=true]` | admin | re-send webhook / re-scrape |
| `POST /api/jobs/retry-failed` | admin | re-queue all failed |
| `POST /api/test[?dry_run=false]` | admin | dashboard test form |

Admin routes use the header `X-API-Key: <ADMIN_API_KEY>`.

---

## Deploy (Ubuntu VPS)

```bash
sudo git clone https://github.com/ghl-prime/custom-python-scraper.git /opt/custom-python-scraper
cd /opt/custom-python-scraper
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env && nano .env          # keys + webhook
sudo chown -R www-data: /opt/custom-python-scraper
sudo cp deploy/enrich-api.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now enrich-api
# nginx + TLS: see deploy/nginx.conf
```

---

## Layout

```
app/
  main.py          FastAPI app, starts the worker pool
  config.py        settings from .env
  routers/api.py   intake + admin routes
  routers/dashboard.py, templates/dashboard.html
  jobs.py          file-backed job store, worker pool, webhook delivery
  enrich.py        GHL payload parsing, CRM vs website comparison
scraper/
  site_scraper.py  the website crawler / extractor
deploy/            systemd + nginx
```

## Sites with bot protection (HTTP 403)

Big corporate sites, such as Akamai- or Cloudflare-protected ones, refuse
direct automated requests. Set up a scraping-API provider in `.env` and those
sites are fetched through it automatically:

```
SCRAPE_PROVIDER=scrapingbee        # or scraperapi | zenrows | custom
SCRAPE_PROVIDER_KEY=your_key
```

- **Only blocked sites use it.** A site counts as blocked on HTTP
  401/403/429/503 or a "Just a moment / Access denied" challenge page.
  Everything else is still fetched directly, for free.
- **If only some pages are blocked**, those pages alone go through the provider.
- **Cost cap:** at most `SCRAPE_PROVIDER_MAX_PAGES` provider calls per website
  (default 4). The result shows `via_provider: true` when a provider was used.
- **The hardest sites** may need the provider's strongest mode in
  `SCRAPE_PROVIDER_PARAMS`: for scrapingbee `stealth_proxy=true&render_js=true`,
  for scraperapi `ultra_premium=true`.
- **Without a provider**, these contacts come back with `status: "blocked"`.

## Known limits

- **JavaScript-only sites.** Sites that render everything with JavaScript and
  have no server HTML (some Wix/React builds) show little to a plain HTTP
  crawler. JSON-LD and footer links still often get through, but such
  contacts may come back as `no_data`.
- **Founder names are a best effort.** They come from schema.org data and
  phrases like "founded by …", "Jane Doe, Founder & CEO" or "Owner: …". If the
  site never names a person, there is nothing to find.
- **Addresses outside the US** are found when the site publishes schema.org or
  microdata. The plain-text address fallback understands US formats only.
