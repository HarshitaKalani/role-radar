# Role Radar

A static page listing current software, quant, venture capital and consulting openings from public company job feeds.

- `scripts/update.py` fetches the feeds (Python standard library only) and writes `site/data/jobs.json`.
- `scripts/curated.json` holds hand-checked programmes that have no feed.
- `.github/workflows/update.yml` refreshes the data twice a day and deploys to GitHub Pages.

Saved roles and application status stay in the visitor's browser and are never uploaded.
