# Zero-App-Update DigitalOcean Spaces Setup (Beginner-Proof Guide)

This folder turns a free GitHub repository into an automated rate publisher that pushes **all your gold/silver rates, 10Y charts, MCX/COMEX tickers, news headlines, 76+ cities/states/countries, compact `locations_summary.json`, `health.json`, and 58 currency mirror pages** into your **DigitalOcean Spaces CDN** (`publicassetsdata.sfo3.cdn.digitaloceanspaces.com/appy/`) every **30 minutes** — with **4-source automatic backup** (`bullions.co.in` → `ibjarates.com` + `Yahoo Finance` + `Frankfurter v2`) and an **Atomic Bad-Data Guard**.

---

## Where These Files Are on Your Computer

```text
D:\android_project_working\apps@morpichdesign.com\218_Daily Gold Silver Price\code\live_gold_silver_price\tools\digitalocean_spaces_updater\
```

### Exact 6 Files to Upload to GitHub

| # | File Name | Where to Put It Inside Your New GitHub Repo |
| :-: | :--- | :--- |
| 1 | `update_bullion_rates.py` | Root folder: `update_bullion_rates.py` |
| 2 | `update_remote_config.py` | Root folder: `update_remote_config.py` |
| 3 | `test_updater.py` | Root folder: `test_updater.py` |
| 4 | `README.md` | Root folder: `README.md` |
| 5 | `update_bullion_rates.yml` (inside `.github\workflows\`) | `.github/workflows/update_bullion_rates.yml` |
| 6 | `configure_remote_config.yml` (inside `.github\workflows\`) | `.github/workflows/configure_remote_config.yml` |

*(Do **NOT** upload `__pycache__` or `out` folders.)*

---

## 5-Step Click-by-Click Browser Setup

### Step 1: Create DigitalOcean Spaces Access Keys
1. Log in at [cloud.digitalocean.com](https://cloud.digitalocean.com/).
2. In the left sidebar, click **API** → open the **Spaces Keys** tab.
3. Click **Generate New Key** → name it `bullion-updater` → click **Create Access Key**.
4. Copy both values into Notepad:
   - **Access Key**
   - **Secret Key** *(shown only once!)*

---

### Step 2: Create Your GitHub Repository & Upload the 6 Files
1. Log in at [github.com](https://github.com/) → click **`+`** (top-right) → **New repository**.
2. Name it `bullion-spaces-updater`.
   - Choose **Public** for unlimited free GitHub Actions minutes (no keys are stored in these files!), OR **Private** (fits inside 2,000 free mins/month).
3. Click **Create repository**.
4. Click **`uploading an existing file`** and upload the 4 root files (`update_bullion_rates.py`, `update_remote_config.py`, `test_updater.py`, `README.md`) → click **Commit changes**.
5. **Upload the 2 workflow files (so Windows never skips `.github`):**
   - Click **Add file → Create new file**.
   - Type exact filename: `.github/workflows/update_bullion_rates.yml`
   - Paste the content of `update_bullion_rates.yml` from Notepad → click **Commit changes**.
   - Repeat with **Add file → Create new file**, type `.github/workflows/configure_remote_config.yml`, paste its content → click **Commit changes**.

---

### Step 3: Save Keys Safely in GitHub Secrets
1. Open your GitHub repo → **Settings** tab → **Secrets and variables → Actions**.
2. Click **New repository secret** twice to add:
   - `SPACES_KEY` = *(your DigitalOcean Access Key)*
   - `SPACES_SECRET` = *(your DigitalOcean Secret Key)*
   - *(Optional)* `ALERT_WEBHOOK_URL` = *(Discord/Slack webhook URL for instant failure alerts)*

---

### Step 4: Publish Live Data With 1 Click & Check in Chrome
1. Click the **Actions** tab → click **Update Bullion Rates & Mirror to DigitalOcean Spaces**.
2. Click **Run workflow → Run workflow** (green button).
3. Wait ~20–25 seconds until the green checkmark ✅ appears.
4. Click these URLs in Chrome to verify you see live JSON:
   - `https://publicassetsdata.sfo3.cdn.digitaloceanspaces.com/appy/live_rates.json`
   - `https://publicassetsdata.sfo3.cdn.digitaloceanspaces.com/appy/locations_summary.json`
   - `https://publicassetsdata.sfo3.cdn.digitaloceanspaces.com/appy/bullions/location/delhi/`
   - `https://publicassetsdata.sfo3.cdn.digitaloceanspaces.com/appy/health.json`

---

### Step 5: Switch Both `google.json` & `218.json` With 1 Click
1. Stay in GitHub **Actions** → click **One-Time Update App Remote Config (google.json & 218.json)**.
2. Click **Run workflow** (leave `config_file = both`, `rates_api_priority = primary`, `switch_full_bullions_base = true`) → **Run workflow**.
3. Wait ~15 seconds for the green checkmark ✅.

**Done!** Both `google.json` and `218.json` are backed up privately in Spaces and safely switched to your CDN, protecting **1 lakh+ daily users** with zero Android app updates.
