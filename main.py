from __future__ import annotations

import shutil
import subprocess
import threading
import tkinter as tk
from tkinter import filedialog, messagebox, ttk
from pathlib import Path
from urllib.parse import urlparse


APP_NAME = "Stream-to-MP4"
APP_VERSION = "1.0.0"


class StreamToMP4App:
    """GUI wrapper for FFmpeg.

    Accepts a direct, user-authorized, unencrypted HLS (.m3u8) or DASH (.mpd)
    manifest URL. It deliberately does not scrape streaming pages, extract
    hidden player URLs, copy browser cookies, or bypass DRM/access controls.
    """

    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title(f"{APP_NAME} {APP_VERSION}")
        self.root.geometry("720x470")
        self.root.minsize(620, 420)

        self.url_var = tk.StringVar()
        self.output_var = tk.StringVar(value=str(Path.home() / "Videos" / "video.mp4"))
        self.status_var = tk.StringVar(value="Ready")
        self.progress_var = tk.DoubleVar(value=0)
        self.ffmpeg_path = shutil.which("ffmpeg")
        self.ffprobe_path = shutil.which("ffprobe")
        self.cancel_event = threading.Event()
        self.worker: threading.Thread | None = None

        self._build_ui()
        self._check_tools()

    def _build_ui(self) -> None:
        outer = ttk.Frame(self.root, padding=18)
        outer.pack(fill="both", expand=True)

        ttk.Label(
            outer, text="STREAM TO MP4",
            font=("Segoe UI", 19, "bold")
        ).pack(anchor="w")
        ttk.Label(
            outer,
            text="Save an authorized, unencrypted HLS/DASH stream using FFmpeg.",
            wraplength=670
        ).pack(anchor="w", pady=(3, 16))

        ttk.Label(outer, text="Direct stream manifest URL (.m3u8 or .mpd)").pack(anchor="w")
        ttk.Entry(outer, textvariable=self.url_var).pack(fill="x", pady=(5, 12))

        ttk.Label(outer, text="Save as").pack(anchor="w")
        row = ttk.Frame(outer)
        row.pack(fill="x", pady=(5, 12))
        ttk.Entry(row, textvariable=self.output_var).pack(side="left", fill="x", expand=True)
        ttk.Button(row, text="Browse…", command=self._browse).pack(side="left", padx=(8, 0))

        self.tool_label = ttk.Label(outer, text="Checking FFmpeg…")
        self.tool_label.pack(anchor="w", pady=(0, 12))

        self.progress = ttk.Progressbar(
            outer, variable=self.progress_var, maximum=100, mode="indeterminate"
        )
        self.progress.pack(fill="x", pady=(0, 8))

        ttk.Label(outer, textvariable=self.status_var, wraplength=670).pack(anchor="w")

        controls = ttk.Frame(outer)
        controls.pack(fill="x", pady=16)
        self.start_button = ttk.Button(
            controls, text="Download MP4", command=self._start
        )
        self.start_button.pack(side="left")
        self.cancel_button = ttk.Button(
            controls, text="Cancel", command=self._cancel, state="disabled"
        )
        self.cancel_button.pack(side="left", padx=8)

        note = (
            "Important: enter a direct manifest URL that you are authorized to save. "
            "This app does not extract streams from broadcaster pages or bypass DRM, "
            "login, geo-blocks, tokens, or other access controls. A page URL is not "
            "a manifest URL."
        )
        ttk.Label(
            outer, text=note, wraplength=670, foreground="#9a5b00"
        ).pack(anchor="w", pady=(8, 0))

    def _check_tools(self) -> None:
        if self.ffmpeg_path:
            self.tool_label.config(text=f"FFmpeg found: {self.ffmpeg_path}")
        else:
            self.tool_label.config(
                text="FFmpeg not found. Install FFmpeg and add it to PATH."
            )
            self.start_button.config(state="disabled")

    def _browse(self) -> None:
        chosen = filedialog.asksaveasfilename(
            title="Save MP4 video",
            defaultextension=".mp4",
            filetypes=[("MP4 video", "*.mp4")],
            initialfile="video.mp4",
        )
        if chosen:
            self.output_var.set(chosen)

    @staticmethod
    def _valid_manifest_url(url: str) -> bool:
        try:
            parsed = urlparse(url.strip())
            if parsed.scheme not in ("http", "https") or not parsed.netloc:
                return False
            path = parsed.path.lower()
            return path.endswith(".m3u8") or path.endswith(".mpd")
        except Exception:
            return False

    def _start(self) -> None:
        url = self.url_var.get().strip()
        output = Path(self.output_var.get()).expanduser()

        if not self._valid_manifest_url(url):
            messagebox.showerror(
                "Manifest URL required",
                "Enter a direct HTTP(S) .m3u8 or .mpd URL. "
                "A normal webpage URL cannot be used by this tool."
            )
            return
        if output.suffix.lower() != ".mp4":
            messagebox.showerror("Invalid output", "Choose an output filename ending in .mp4.")
            return
        if not output.parent.exists():
            messagebox.showerror("Folder not found", "The output folder does not exist.")
            return
        if output.exists() and not messagebox.askyesno(
            "Overwrite file?", f"{output} already exists. Replace it?"
        ):
            return

        self.cancel_event.clear()
        self.start_button.config(state="disabled")
        self.cancel_button.config(state="normal")
        self.progress.configure(mode="indeterminate")
        self.progress.start(12)
        self.status_var.set("Starting FFmpeg…")

        self.worker = threading.Thread(
            target=self._download_worker, args=(url, output), daemon=True
        )
        self.worker.start()

    def _download_worker(self, url: str, output: Path) -> None:
        command = [
            self.ffmpeg_path or "ffmpeg",
            "-hide_banner",
            "-nostdin",
            "-y",
            "-i", url,
            "-map", "0:v?",
            "-map", "0:a?",
            "-c", "copy",
            "-movflags", "+faststart",
            "-f", "mp4",
            str(output),
        ]
        try:
            # No shell=True: the URL and output path are passed as separate args.
            process = subprocess.Popen(
                command,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            stderr_lines: list[str] = []
            assert process.stderr is not None

            for line in process.stderr:
                stderr_lines.append(line.rstrip())
                if len(stderr_lines) > 80:
                    stderr_lines.pop(0)
                if self.cancel_event.is_set():
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                    self._finish(False, "Cancelled.")
                    return

            return_code = process.wait()
            if return_code == 0 and output.exists() and output.stat().st_size > 0:
                self._finish(True, f"Saved successfully: {output}")
            else:
                details = "\n".join(stderr_lines[-12:])
                self._finish(
                    False,
                    "FFmpeg could not save this stream. It may be unavailable, "
                    "incompatible with MP4, or protected/restricted.\n\n"
                    + details[-2500:],
                )
        except FileNotFoundError:
            self._finish(False, "FFmpeg executable was not found. Install FFmpeg and restart.")
        except Exception as exc:
            self._finish(False, f"Unexpected error: {exc}")

    def _finish(self, success: bool, message: str) -> None:
        def update() -> None:
            self.progress.stop()
            self.progress.configure(mode="determinate")
            self.progress_var.set(100 if success else 0)
            self.status_var.set(message)
            self.start_button.config(state="normal" if self.ffmpeg_path else "disabled")
            self.cancel_button.config(state="disabled")
            if success:
                messagebox.showinfo("Finished", message)
            elif not self.cancel_event.is_set():
                messagebox.showerror("Download failed", message)
        self.root.after(0, update)

    def _cancel(self) -> None:
        self.cancel_event.set()
        self.status_var.set("Cancelling…")


def main() -> None:
    root = tk.Tk()
    StreamToMP4App(root)
    root.mainloop()


if __name__ == "__main__":
    main()
