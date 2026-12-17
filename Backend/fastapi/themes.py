DEFAULT_THEME = "paper"

THEMES = {
    "ink": {
        "name": "Ink",
        "is_dark": True,
        "colors": {
            "primary": "#E9A23B",
            "on_primary": "#1A1405",
            "background": "#121212",
            "card": "#1A1A19",
            "card_high": "#232321",
            "border": "#2E2D2A",
            "text": "#EFECE6",
            "text_secondary": "#8F8A82",
            "danger": "#E5534B",
            "ok": "#7BB662",
        },
    },
    "paper": {
        "name": "Paper",
        "is_dark": False,
        "colors": {
            "primary": "#B9471A",
            "on_primary": "#FFFFFF",
            "background": "#F3F0E8",
            "card": "#FBF9F4",
            "card_high": "#EAE5DA",
            "border": "#DCD5C7",
            "text": "#1D1B18",
            "text_secondary": "#6E685E",
            "danger": "#B42318",
            "ok": "#3F7D2C",
        },
    },
    "night": {
        "name": "Night",
        "is_dark": True,
        "colors": {
            "primary": "#8CC4AE",
            "on_primary": "#06140F",
            "background": "#000000",
            "card": "#0B0B0B",
            "card_high": "#151515",
            "border": "#222222",
            "text": "#E6E6E6",
            "text_secondary": "#7C7C7C",
            "danger": "#E0625A",
            "ok": "#8CC4AE",
        },
    },
    "mono": {
        "name": "Mono",
        "is_dark": True,
        "colors": {
            "primary": "#F4F4F5",
            "on_primary": "#09090B",
            "background": "#09090B",
            "card": "#111113",
            "card_high": "#1B1B1F",
            "border": "#242429",
            "text": "#FAFAFA",
            "text_secondary": "#8B8B94",
            "danger": "#EF4444",
            "ok": "#4ADE80",
        },
    },
    "slate": {
        "name": "Slate",
        "is_dark": True,
        "colors": {
            "primary": "#60A5FA",
            "on_primary": "#081424",
            "background": "#0D1117",
            "card": "#151A22",
            "card_high": "#1D2430",
            "border": "#262E3B",
            "text": "#E6EDF3",
            "text_secondary": "#8B949E",
            "danger": "#F87171",
            "ok": "#34D399",
        },
    },
    "snow": {
        "name": "Snow",
        "is_dark": False,
        "colors": {
            "primary": "#18181B",
            "on_primary": "#FFFFFF",
            "background": "#F6F6F8",
            "card": "#FFFFFF",
            "card_high": "#ECECF0",
            "border": "#E2E2E8",
            "text": "#111113",
            "text_secondary": "#6B6B76",
            "danger": "#DC2626",
            "ok": "#16A34A",
        },
    },
    "dusk": {
        "name": "Dusk",
        "is_dark": True,
        "colors": {
            "primary": "#A8B5E0",
            "on_primary": "#141824",
            "background": "#16161A",
            "card": "#1D1D23",
            "card_high": "#26262E",
            "border": "#2F303A",
            "text": "#DCDCE2",
            "text_secondary": "#8B8C98",
            "danger": "#E07A7A",
            "ok": "#85B89A",
        },
    },
    "moss": {
        "name": "Moss",
        "is_dark": True,
        "colors": {
            "primary": "#8FB89B",
            "on_primary": "#0D1811",
            "background": "#121614",
            "card": "#181D1A",
            "card_high": "#202723",
            "border": "#2A332E",
            "text": "#DFE5E0",
            "text_secondary": "#7F8F84",
            "danger": "#DC7A75",
            "ok": "#8FB89B",
        },
    },
    "nord": {
        "name": "Mist",
        "is_dark": True,
        "colors": {
            "primary": "#88C0D0",
            "on_primary": "#0E171D",
            "background": "#191D24",
            "card": "#20252E",
            "card_high": "#29303B",
            "border": "#323A47",
            "text": "#DCE2EA",
            "text_secondary": "#8A95A5",
            "danger": "#D87A80",
            "ok": "#95BE8A",
        },
    },
    "sand": {
        "name": "Sand",
        "is_dark": False,
        "colors": {
            "primary": "#6C523B",
            "on_primary": "#FFFFFF",
            "background": "#EAE3D5",
            "card": "#F3EDE1",
            "card_high": "#E2DACB",
            "border": "#D5CCB9",
            "text": "#2B251F",
            "text_secondary": "#72675B",
            "danger": "#B0463C",
            "ok": "#4E7D54",
        },
    },
}


def get_theme(theme_name: str = DEFAULT_THEME):
    return THEMES.get(theme_name, THEMES[DEFAULT_THEME])


def get_all_themes():
    return THEMES


def theme_key(request) -> str:
    key = request.cookies.get("theme") or request.session.get("theme")
    return key if key in THEMES else DEFAULT_THEME
