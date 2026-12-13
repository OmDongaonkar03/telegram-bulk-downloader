# Telegram Downloader

A small self-hosted web tool for downloading videos from Telegram post links. Paste links in bulk, and they download one at a time with live progress.

## Features

- Bulk links, processed sequentially in a queue
- Parallel chunked downloads (close to full line speed)
- Pause / resume, cancel, retry, clear per card or in bulk
- Skips duplicate links and files you already have
- Optional whole-album download and videos-only filter
- Queue survives restarts
- Download all files as a ZIP

## Setup

1. Get `API_ID` and `API_HASH` from <https://my.telegram.org> (API development tools).
2. Create a virtual environment and install dependencies:

   ```bash
   python -m venv venv
   venv\Scripts\activate        # Mac/Linux: source venv/bin/activate
   pip install -r requirements.txt
   ```

3. Configure:

   ```bash
   cp .env.example .env         # Windows: copy .env.example .env
   ```

   Fill in `API_ID` and `API_HASH` in `.env`.

4. Run:

   ```bash
   uvicorn app:app --port 8000
   ```

5. Open <http://127.0.0.1:8000>. On first run, the terminal asks for your phone number (with country code, e.g. `+91...`), the OTP from Telegram, and your two-step password if you have one. This creates a local session file.

## Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `API_ID` | required | Telegram API id |
| `API_HASH` | required | Telegram API hash |
| `SESSION_NAME` | `session` | Session file name |
| `DOWNLOAD_DIR` | `downloads` | Where files are saved |
| `PARTS` | `4` | Parallel connections per file (4-6 is plenty) |

## Notes

- The account must be a member of private channels to download from them.
- Channels with "restrict saving content" enabled are skipped. This tool respects that setting.
- Only download content you have the right to use.
- Keep `.env` and `*.session` private. Anyone with the session file can act as your Telegram account.
- There is no login on the web page. Run it on `127.0.0.1`, or put it behind an authenticated tunnel (for example Cloudflare Access) if you expose it.

## License

MIT
