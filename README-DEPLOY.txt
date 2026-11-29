FUBUSTREAMS — VERCEL FIX

WHAT WAS FIXED
- The HTML file is now in public/index.html, matching the static-file path used by the server and Vercel config.
- Vercel routes API and stream requests to the Node function, serves / from public/index.html, and serves other static assets from public/.
- Added /api/health to verify that the Node function and homepage file are present.
- API provider failures now return HTTP 502 JSON and are logged in Vercel Runtime Logs instead of silently looking like a successful empty response.
- The local .env files and local_custom.m3u are intentionally excluded. Do not upload secrets into source control.

DEPLOY
1. Extract this ZIP.
2. Open the extracted Fubustreams-fixed folder.
3. In your Vercel project, deploy this folder as the project root (or replace the files in the connected Git repository with this folder's contents).
4. Keep the Vercel Framework Preset as Other. No build command is required for this project configuration.
5. Deploy a new Production deployment.
6. Test these URLs:
   https://YOUR-PROJECT.vercel.app/
   https://YOUR-PROJECT.vercel.app/api/health
   https://YOUR-PROJECT.vercel.app/api/zlive
   https://YOUR-PROJECT.vercel.app/api/famelack-channels

EXPECTED
- /api/health should return JSON with "ok": true and "staticFilesFound": true.
- Directory endpoints may still return 502 if their third-party providers are unavailable or block Vercel's cloud network. That is separate from the fixed deployment path issue.

IMPORTANT
- This ZIP does not include .env.local or any API credentials.
- Do not paste secrets into public GitHub repositories.
- A successful deployment does not guarantee every third-party live stream will play. Providers may require their own authorized access, may restrict geographic regions, or may prevent embedding in third-party sites. Use streams you are authorized to access.
