# Stream-to-MP4

A small Windows/macOS/Linux desktop GUI for saving a **direct, authorized, unencrypted**
HLS (`.m3u8`) or DASH (`.mpd`) stream as an MP4 file using FFmpeg.

## What it does

- Accepts a direct `.m3u8` or `.mpd` manifest URL.
- Uses FFmpeg stream copy (`-c copy`) to avoid re-encoding where the source codecs
  are compatible with MP4.
- Lets you choose the output filename.
- Provides basic status and cancellation controls.

## What it does not do

- It does **not** extract hidden media URLs from broadcaster pages.
- It does **not** copy browser cookies, session credentials, or authorization headers.
- It does **not** bypass DRM, paywalls, login requirements, geographic restrictions,
  expiring-token controls, or other access restrictions.
- It does not guarantee that a stream can be remuxed into MP4. Some codecs or
  manifests may require a different container or lawful re-encoding.

Only use streams you own or are explicitly authorized to download. Follow the
website's terms and applicable copyright law.

## Requirements

- Python 3.10+
- FFmpeg available on your `PATH`
- Tkinter (included with most standard Python distributions)

No third-party Python packages are required.

## Install FFmpeg

### Windows

1. Download an FFmpeg build from the official download links: https://ffmpeg.org/download.html
2. Extract it.
3. Add the folder containing `ffmpeg.exe` to your Windows `PATH`.
4. Open a new terminal and run:

```powershell
ffmpeg -version
```

### macOS

With Homebrew:

```bash
brew install ffmpeg
```

### Ubuntu/Debian

```bash
sudo apt update
sudo apt install ffmpeg
```

## Run

```bash
python main.py
```

Paste a **direct manifest URL**, for example a URL ending in `.m3u8` or `.mpd`,
then choose an output `.mp4` path and click **Download MP4**.

A normal episode webpage URL (for example a broadcaster's `/program/...` page)
is not a direct manifest URL and is intentionally not extracted by this application.

## Troubleshooting

- **FFmpeg not found:** install FFmpeg and ensure it is on `PATH`; restart the app.
- **403/401:** the server requires authorization or the URL is expired. This app
  intentionally does not work around access controls.
- **DRM/encrypted stream:** FFmpeg stream-copy cannot produce a playable MP4 from
  DRM-protected content. This app does not decrypt or bypass DRM.
- **MP4 muxing error:** the source codecs may not be compatible with MP4. Do not
  remove the protection or access controls; use an authorized MP4 download if available.

## Build a Windows executable (optional)

Install PyInstaller:

```powershell
python -m pip install pyinstaller
pyinstaller --onefile --windowed --name StreamToMP4 main.py
```

The executable will be in `dist/`. FFmpeg must still be installed separately and
available on `PATH`.

## License

MIT. See [LICENSE](LICENSE).
