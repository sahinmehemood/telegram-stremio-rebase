"""Android player intent:// launchers (MX Player Pro / VLC) and batch episodes HTML."""

from __future__ import annotations

import html
import importlib.util
import json
import re
import sys
from pathlib import Path
from typing import List
from urllib.parse import quote

if "Backend.helper.policy_utils" in sys.modules:
    _pu = sys.modules["Backend.helper.policy_utils"]
elif hasattr(sys.modules.get("Backend.helper"), "__path__"):
    from Backend.helper import policy_utils as _pu
else:
    _pu = sys.modules.get("_backend_helper_policy_utils")
    if _pu is None:
        _spec = importlib.util.spec_from_file_location(
            "_backend_helper_policy_utils",
            Path(__file__).resolve().with_name("policy_utils.py"),
        )
        _pu = importlib.util.module_from_spec(_spec)
        sys.modules["_backend_helper_policy_utils"] = _pu
        _spec.loader.exec_module(_pu)

_playlists = _pu.load_sibling("playlists", __file__)
extract_episode_info = _playlists.extract_episode_info

_CLIPBOARD_JS = (
    "function _fallbackCopy(t,cb){try{var a=document.createElement('textarea');a.value=t;"
    "a.style.position='fixed';a.style.opacity='0';document.body.appendChild(a);a.select();"
    "document.execCommand('copy');document.body.removeChild(a);if(cb)cb();}catch(e){}}"
    "function _copyText(t,cb){if(!t)return;"
    "if(navigator.clipboard&&window.isSecureContext){"
    "navigator.clipboard.writeText(t).then(cb).catch(function(){_fallbackCopy(t,cb);});}"
    "else{_fallbackCopy(t,cb);}}"
)


def build_player_intent_uri(
    stream_url: str,
    *,
    package: str,
    title: str = "",
    mime_type: str = "video/*",
) -> str:
    """Build an Android intent:// URI targeting a specific Android media player."""
    url = str(stream_url or "").strip()
    if url.startswith("https://"):
        scheme, rest = "https", url[8:]
    elif url.startswith("http://"):
        scheme, rest = "http", url[7:]
    else:
        return url
    title_part = f";S.title={quote(str(title).strip(), safe='')}" if str(title or "").strip() else ""
    safe_mime = str(mime_type or "video/*").split(";")[0].strip() or "video/*"
    return (
        f"intent://{rest}#Intent;"
        f"package={package};"
        f"scheme={scheme};"
        f"type={safe_mime}"
        f"{title_part};end"
    )


def build_mx_intent_uri(stream_url: str, title: str = "", mime_type: str = "video/*") -> str:
    """Build an Android intent:// URI targeting MX Player Pro cleanly."""
    return build_player_intent_uri(
        stream_url, package="com.mxtech.videoplayer.pro", title=title, mime_type=mime_type,
    )


def build_vlc_intent_uri(stream_url: str, title: str = "", mime_type: str = "video/*") -> str:
    """Build an Android intent:// URI targeting VLC for Android cleanly."""
    return build_player_intent_uri(
        stream_url, package="org.videolan.vlc", title=title, mime_type=mime_type,
    )


def _render_app_launcher_html(
    stream_url: str,
    *,
    app_name: str,
    package: str,
    title: str = "",
    mime_type: str = "video/*",
    alt_url: str = "",
    alt_label: str = "",
    copy_label: str = "Copy Direct Link",
) -> str:
    """Render a minimal, XSS-safe Android intent:// launcher page."""
    clean_title = str(title or "Video Stream").strip() or "Video Stream"
    intent_uri = build_player_intent_uri(
        stream_url, package=package, title=clean_title, mime_type=mime_type,
    )
    esc_title = html.escape(clean_title, quote=True)
    esc_app = html.escape(app_name, quote=True)
    esc_intent = html.escape(intent_uri, quote=True)
    esc_stream = html.escape(stream_url, quote=True)
    js_intent = json.dumps(intent_uri)
    js_stream = json.dumps(stream_url)
    alt_btn = (
        f"<a class='btn sec' href=\"{html.escape(alt_url, quote=True)}\">{html.escape(alt_label)}</a>"
        if alt_url and alt_label else
        f"<a class='btn sec' href=\"{esc_stream}\">Download / Browser</a>"
    )
    return (
        "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        f"<title>{esc_title} · {esc_app}</title>"
        "<style>"
        "body{font-family:system-ui,-apple-system,sans-serif;background:#0e1015;color:#e6edf3;"
        "display:flex;min-height:100vh;align-items:center;justify-content:center;margin:0;padding:20px}"
        ".card{width:100%;max-width:420px;background:#161a22;border:1px solid #262e3b;border-radius:16px;"
        "padding:22px;text-align:center}"
        "h1{font-size:15px;font-weight:600;margin:0 0 6px;word-break:break-word;line-height:1.4}"
        "p{font-size:12px;color:#8b949e;margin:0 0 18px}"
        ".btn{display:block;width:100%;box-sizing:border-box;padding:12px 16px;border-radius:10px;"
        "font-size:14px;font-weight:600;text-decoration:none;border:0;cursor:pointer;margin-top:10px}"
        ".pri{background:#60a5fa;color:#081424}"
        ".sec{background:#212734;color:#dce2ea;border:1px solid #2e3747}"
        "</style></head><body><div class='card'>"
        f"<h1>{esc_title}</h1>"
        f"<p>Launching {esc_app}…</p>"
        f"<a class='btn pri' href=\"{esc_intent}\">Open in {esc_app}</a>"
        f"<button type='button' class='btn sec' onclick='copyUrl(this)'>{html.escape(copy_label)}</button>"
        f"{alt_btn}"
        "</div><script>"
        f"var _u={js_intent},_s={js_stream};"
        f"{_CLIPBOARD_JS}"
        "function copyUrl(btn){_copyText(_s,function(){if(btn)btn.textContent='Copied ✓';});}"
        "setTimeout(function(){try{window.location.href=_u;}catch(e){}},120);"
        "</script></body></html>"
    )


def render_mx_launcher_html(stream_url: str, title: str = "", mime_type: str = "video/*") -> str:
    """Render a minimal, XSS-safe launcher page that opens Android MX Player Pro."""
    return _render_app_launcher_html(
        stream_url, app_name="MX Player Pro", package="com.mxtech.videoplayer.pro",
        title=title, mime_type=mime_type,
    )


def render_vlc_launcher_html(
    stream_url: str,
    title: str = "",
    mime_type: str = "audio/x-mpegurl",
    *,
    episodes_url: str = "",
) -> str:
    """Render a minimal, XSS-safe launcher page that opens VLC for Android."""
    is_pl = "mpegurl" in str(mime_type or "").lower() or str(stream_url or "").lower().endswith(".m3u")
    return _render_app_launcher_html(
        stream_url, app_name="VLC", package="org.videolan.vlc",
        title=title, mime_type=mime_type,
        alt_url=episodes_url, alt_label="Open Episodes Page" if episodes_url else "",
        copy_label="Copy .m3u URL" if is_pl else "Copy Direct Link",
    )


def _human_bytes(n: int) -> str:
    val = float(max(0, int(n or 0)))
    if val <= 0:
        return ""
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if val < 1024.0 or unit == "TB":
            return f"{val:.1f} {unit}" if unit in ("GB", "TB") else f"{int(round(val))} {unit}"
        val /= 1024.0
    return ""


def _is_duplicate_caption(name: str, caption: str) -> bool:
    """Hide captions that repeat or barely vary from the filename (e.g. truncated @tag)."""
    cap_l = str(caption or "").strip().lower()
    name_l = str(name or "").strip().lower()
    if not cap_l:
        return True
    if cap_l in name_l or name_l in cap_l:
        return True
    stem = lambda s: re.sub(r"@\S+|\.[a-z0-9]{2,4}$", "", s)
    t_name = set(re.findall(r"[a-z0-9]+", stem(name_l)))
    t_cap = set(re.findall(r"[a-z0-9]+", stem(cap_l)))
    if not t_cap or not t_name:
        return False
    return (len(t_name & t_cap) / len(t_name | t_cap)) >= 0.75


def render_batch_episodes_html(
    batch_id: str,
    episodes: List[dict],
    *,
    playlist_url: str = "",
    active_route: str = "",
    switch_route_url: str = "",
    switch_route_label: str = "",
) -> str:
    """Render a minimal 1-tap MX Player Pro + VLC episode launcher page for a batch."""
    count = len(episodes)
    route_tag = "LAN" if active_route == "lan" else ("Tailnet" if active_route == "tailnet" else "")
    badge_html = f"<span class='pill'>{html.escape(route_tag)}</span>" if route_tag else ""
    switch_html = (
        f"<a class='pill link' href=\"{html.escape(switch_route_url, quote=True)}\">{html.escape(switch_route_label)}</a>"
        if switch_route_url and switch_route_label else ""
    )

    esc_pl = html.escape(playlist_url, quote=True) if playlist_url else ""
    vlc_pl_html = ""
    if playlist_url:
        vlc_pl_intent = build_vlc_intent_uri(playlist_url, title=f"Playlist ({count})", mime_type="audio/x-mpegurl")
        vlc_pl_html = (
            "<div class='pl-bar'>"
            "<span class='pl-lbl'>Playlist (.m3u)</span>"
            f"<a class='btn sec sm' href=\"{html.escape(vlc_pl_intent, quote=True)}\">▶ Play All in VLC</a>"
            "</div>"
        )

    rows_html = []
    for idx, ep in enumerate(episodes):
        name = str(ep.get("name") or f"Episode {idx + 1}").strip()
        caption = str(ep.get("caption") or "").strip()
        stream_url = str(ep.get("stream_url") or "").strip()
        size_txt = _human_bytes(int(ep.get("size") or 0))
        _s, _e, ep_lbl = extract_episode_info(name, caption)
        badge = ep_lbl or f"#{idx + 1:02d}"
        mx_intent = build_mx_intent_uri(stream_url, title=name, mime_type="video/*")
        vlc_intent = build_vlc_intent_uri(stream_url, title=name, mime_type="video/*")

        cap_html = ""
        if not _is_duplicate_caption(name, caption):
            short_cap = caption[:110] + ("…" if len(caption) > 110 else "")
            cap_html = f"<div class='cap'>{html.escape(short_cap)}</div>"
        meta_html = f"<div class='meta'>{html.escape(size_txt)}</div>" if size_txt else ""

        rows_html.append(
            f"<div class='ep' data-idx='{idx}'>"
            "<div class='ep-main'>"
            f"<div class='ep-top'><span class='num'>{html.escape(badge)}</span>"
            f"<span class='state' data-state='{idx}'></span></div>"
            f"<div class='name'>{html.escape(name)}</div>"
            f"{cap_html}{meta_html}"
            "</div>"
            "<div class='ep-act'>"
            f"<a class='btn pri' href=\"{html.escape(mx_intent, quote=True)}\" onclick='markOpen({idx})'>▶ MX Pro</a>"
            f"<a class='btn sec' href=\"{html.escape(vlc_intent, quote=True)}\" onclick='markOpen({idx})'>▶ VLC</a>"
            f"<button type='button' class='btn sec' data-url=\"{html.escape(stream_url, quote=True)}\" onclick='copyItem(this)'>Copy</button>"
            "</div>"
            "</div>"
        )

    footer_btns = []
    if esc_pl:
        footer_btns.append(f"<a class='btn sec' href=\"{esc_pl}\" download>Download .m3u</a>")
        footer_btns.append(f"<button type='button' class='btn sec' data-url=\"{esc_pl}\" onclick='copyItem(this)'>Copy .m3u URL</button>")
    footer_html = f"<div class='foot'>{''.join(footer_btns)}</div>" if footer_btns else ""

    js_bid = json.dumps(str(batch_id or ""))
    return (
        "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        f"<title>Episodes ({count}) · TG Stremio</title>"
        "<style>"
        "*{box-sizing:border-box}"
        "body{font-family:system-ui,-apple-system,sans-serif;background:#0e1015;color:#e6edf3;margin:0;padding:16px}"
        ".wrap{max-width:520px;margin:0 auto}"
        ".hdr{display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:4px}"
        "h1{font-size:18px;font-weight:650;margin:0}"
        ".pills{display:flex;gap:6px;align-items:center}"
        ".pill{font-size:11px;font-weight:600;padding:3px 9px;border-radius:999px;background:#1b2230;color:#9cc2ff;border:1px solid #2b3548;text-decoration:none}"
        ".pill.link{color:#dce2ea;background:#161a22}"
        ".sub{font-size:12px;color:#8b949e;margin:0 0 12px}"
        ".pl-bar{display:flex;align-items:center;justify-content:space-between;gap:10px;background:#131720;"
        "border:1px solid #232b38;border-radius:12px;padding:8px 12px;margin-bottom:12px}"
        ".pl-lbl{font-size:12px;color:#8b949e}"
        ".ep{background:#161a22;border:1px solid #262e3b;border-radius:14px;padding:12px 14px;margin-bottom:10px;display:flex;flex-direction:column;gap:10px}"
        ".ep.is-last{border-color:#4b7bec}"
        ".ep.is-next{border-color:#3b82f6;background:#151c29}"
        ".ep-top{display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:4px}"
        ".num{font-size:11px;font-weight:700;letter-spacing:.03em;color:#60a5fa}"
        ".state{font-size:11px;color:#8b949e}"
        ".ep.is-last .state{color:#9cc2ff;font-weight:600}"
        ".ep.is-next .state{color:#6ee7b7;font-weight:600}"
        ".name{font-size:13.5px;font-weight:600;line-height:1.35;word-break:break-word}"
        ".cap{font-size:12px;color:#9aa4b2;margin-top:3px;word-break:break-word}"
        ".meta{font-size:11.5px;color:#7d8590;margin-top:4px}"
        ".ep-act{display:flex;gap:8px}"
        ".btn{display:inline-flex;align-items:center;justify-content:center;padding:9px 13px;border-radius:10px;"
        "font-size:13px;font-weight:600;text-decoration:none;border:0;cursor:pointer;white-space:nowrap}"
        ".btn.sm{padding:6px 11px;font-size:12px;border-radius:8px}"
        ".pri{flex:1;background:#60a5fa;color:#081424}"
        ".sec{background:#212734;color:#dce2ea;border:1px solid #2e3747}"
        ".foot{display:flex;gap:8px;margin-top:14px}"
        ".foot .btn{flex:1;font-size:12px;padding:10px}"
        "</style></head><body><div class='wrap'>"
        "<div class='hdr'>"
        f"<h1>Episodes · {count}</h1>"
        f"<div class='pills'>{badge_html}{switch_html}</div>"
        "</div>"
        "<p class='sub'>Tap ▶ MX Pro or ▶ VLC to stream directly.</p>"
        f"{vlc_pl_html}"
        f"{''.join(rows_html)}"
        f"{footer_html}"
        "</div><script>"
        f"var _bid={js_bid},_lk='ts_ep_last_'+_bid;"
        "function applyState(){try{var raw=localStorage.getItem(_lk);if(raw===null)return;"
        "var last=parseInt(raw,10);if(isNaN(last))return;"
        "document.querySelectorAll('.ep').forEach(function(el){el.classList.remove('is-last','is-next');"
        "var i=parseInt(el.getAttribute('data-idx'),10),st=el.querySelector('.state');"
        "if(i===last){el.classList.add('is-last');if(st)st.textContent='Last opened';}"
        "else if(i===last+1){el.classList.add('is-next');if(st)st.textContent='Up next';}"
        "else if(st){st.textContent='';}});}catch(e){}}"
        "function markOpen(idx){try{localStorage.setItem(_lk,String(idx));}catch(e){}applyState();}"
        f"{_CLIPBOARD_JS}"
        "function _flashCopy(btn){if(!btn)return;var orig=btn.textContent;btn.textContent='Copied ✓';setTimeout(function(){btn.textContent=orig;},1400);}"
        "function copyItem(btn){var u=btn&&btn.getAttribute('data-url');if(!u)return;"
        "_copyText(u,function(){_flashCopy(btn);});}"
        "applyState();"
        "</script></body></html>"
    )
