# Changelog

This file covers 0.5.4 onwards. For 0.5.3 and earlier, see the
[GitHub release history](https://github.com/rusty4444/reverb-downloader/releases), including
[0.5.3](https://github.com/rusty4444/reverb-downloader/releases/tag/v0.5.3),
[0.5.2](https://github.com/rusty4444/reverb-downloader/releases/tag/v0.5.2) and
[0.5.1](https://github.com/rusty4444/reverb-downloader/releases/tag/v0.5.1).

## 0.5.5

### New
- **Cancel a download in progress.** Active queue rows (`queued`, torrent waiting lane, `downloading`, and `converting`) now have a **Cancel** action in the web UI and via `POST /api/downloads/<id>/cancel` (and `/api/client/downloads/<id>/cancel` for app keys). Advertised via `capabilities.cancel_download: true` on `/api/info` and `/api/client/info`.
- **Clean discard and easy Retry.** Cancelling stops the active worker (HTTP transfers, aria2, ffmpeg encoders, and TorBox jobs), removes the partial download workspace and any outputs already promoted during that run (restoring pre-existing files if overwritten), and keeps the row in the queue as **Cancelled** with **Retry** (starts fresh) and **Remove** actions. Boot recovery skips cancelled rows.

## 0.5.4

### New
- **Instant Discover with durable daily caching.** Discover shelves are now saved atomically in your config folder and survive restarts. Opening Discover serves cached shelves immediately without waiting on third-party catalogues or Audiobookshelf. Reverb prewarms Featured Discover on startup, refreshes stale shelves automatically every 24 hours in the background, and keeps your last good shelves visible if a catalogue is temporarily unavailable.
- **Discover Refresh button and status.** The Discover page shows when shelves were last updated, whether a background refresh is running, and any catalogue error without blanking your shelves. Clicking **Refresh** triggers a coalesced background rebuild and polls until fresh shelves are ready.
- **Progressive multi-source search.** Search now publishes results from each enabled catalogue as soon as it responds instead of waiting for the slowest source, Audiobookshelf owned-book checks, or TorBox cache lookups. The web page and compatible apps (advertising `capabilities.progressive_search: true` on `/api/info` and `/api/client/info`) show partial results immediately along with which catalogues are still searching, and cancel superseded searches cleanly.

### Fixes
- **Restart-safe Discover book actions.** Books shown from persisted Discover caches continue to resolve `/api/book` and queue downloads after a server restart.
- **Safer settings and library cache scoping.** Changing enabled catalogues or Audiobookshelf settings isolates incompatible cached Discover snapshots, while unrelated settings changes keep healthy Discover pages warm. Library updates refresh owned-book hiding without emptying shelves.
- **Bounded search resources and key isolation.** Progressive search jobs run on a shared bounded worker pool with per-owner and global concurrency caps, deadlines, TTL expiry, and strict access-key ownership (revoking a key immediately invalidates its jobs). Legacy `GET /api/search` and `GET /api/client/search` remain unchanged for older clients.

### Upgrade
- Update through the in-app updater in **Settings → Updates**, or pull and rebuild your container. No settings or library changes are required.
