"""Tests for the semantic theming system."""

import pytest

from lightfall_utils.theming import (
    ThemeDefinition,
    ThemeManager,
    ThemeProvider,
    ThemeRegistry,
)


class _TestTheme(ThemeProvider):
    @property
    def name(self) -> str:
        return "testtheme"

    @property
    def display_name(self) -> str:
        return "Test Theme"

    @property
    def is_dark(self) -> bool:
        return True

    def get_theme_definition(self) -> ThemeDefinition:
        return ThemeDefinition(primary="#123456")


@pytest.fixture(autouse=True)
def _reset_singletons():
    yield
    ThemeManager.reset()
    ThemeRegistry.reset()


def test_definition_state_color_defaults():
    d = ThemeDefinition(success="#111111", error="#222222")
    assert d.connected == "#111111"
    assert d.disconnected == "#222222"


def test_provider_introspection():
    data = _TestTheme().get_introspection_data()
    assert data["name"] == "testtheme"
    assert data["is_dark"] is True


def test_registry_register_and_system_pick():
    reg = ThemeRegistry.get_instance()
    theme = _TestTheme()
    assert reg.register(theme)
    assert reg.get("testtheme") is theme
    assert reg.get_theme_for_system(is_dark=True) is theme


def test_manager_applies_registered_theme(qapp):
    ThemeRegistry.get_instance().register(_TestTheme())
    mgr = ThemeManager.get_instance()
    mgr.set_theme_by_name("testtheme")
    assert mgr.colors.primary == "#123456"
    assert "#123456" in mgr.generate_stylesheet()


def test_stylesheet_contributor_hook(qapp):
    mgr = ThemeManager.get_instance()

    def contrib(colors, islands, font_size):
        return "/* CONTRIBUTED */"

    mgr.add_stylesheet_contributor(contrib)
    mgr.add_stylesheet_contributor(contrib)  # duplicate registration is a no-op
    assert mgr.generate_stylesheet().count("/* CONTRIBUTED */") == 1
    mgr.remove_stylesheet_contributor(contrib)
    assert "/* CONTRIBUTED */" not in mgr.generate_stylesheet()


def test_default_contributors_survive_reset(qapp):
    def contrib(colors, islands, font_size):
        return "/* DEFAULT-CONTRIB */"

    ThemeManager.default_stylesheet_contributors.append(contrib)
    try:
        assert "/* DEFAULT-CONTRIB */" in ThemeManager.get_instance().generate_stylesheet()
        ThemeManager.reset()
        assert "/* DEFAULT-CONTRIB */" in ThemeManager.get_instance().generate_stylesheet()
    finally:
        ThemeManager.default_stylesheet_contributors.remove(contrib)


def test_builtin_themes_provide_definitions():
    from lightfall_utils.theming import builtin

    for cls in (
        builtin.LightThemePlugin,
        builtin.SlateThemePlugin,
        builtin.DarkBlueThemePlugin,
        builtin.IslandsThemePlugin,
        builtin.CatppuccinMochaThemePlugin,
        builtin.EldritchThemePlugin,
        builtin.EvangelionThemePlugin,
        builtin.AyakaThemePlugin,
    ):
        theme = cls()
        assert theme.name
        assert isinstance(theme.get_theme_definition(), ThemeDefinition)


def test_islands_stylesheet_generation():
    from lightfall_utils.theming.builtin import generate_islands_stylesheet
    from lightfall_utils.theming.manager import LIGHT_COLORS

    css = generate_islands_stylesheet(LIGHT_COLORS)
    assert LIGHT_COLORS.primary in css


def test_islands_stylesheet_keeps_combo_arrows_and_draws_check_boxes():
    """Styling QComboBox::drop-down makes Qt drop the default arrow, so the
    Islands sheet must not touch it; check indicators are drawn from the theme
    with a shipped check-mark image."""
    import re
    from pathlib import Path

    from lightfall_utils.theming.builtin import generate_islands_stylesheet
    from lightfall_utils.theming.manager import SLATE_COLORS

    css = generate_islands_stylesheet(SLATE_COLORS)
    rules = re.sub(r"/\*.*?\*/", "", css, flags=re.S)  # comments explain the rule; drop them
    assert "QComboBox::drop-down" not in rules
    assert "QComboBox::down-arrow" not in rules
    assert "QListView::indicator" in css and "QCheckBox::indicator" in css
    icon = css.split("image: url(", 1)[1].split(")", 1)[0]
    assert "\\" not in icon  # QSS url() wants forward slashes
    assert Path(icon).is_file() and icon.endswith("check.svg")


# --- Islands layout: theme default vs host preference -----------------------


class _IslandsTheme(_TestTheme):
    @property
    def name(self) -> str:
        return "islandsy"

    def get_theme_definition(self) -> ThemeDefinition:
        return ThemeDefinition(
            background="#18181b", surface="#1e1e22", sea="#27272a", islands_layout=True
        )


def test_definition_islands_layout_defaults_to_none():
    assert ThemeDefinition().islands_layout is None


def test_islands_theme_turns_layout_on_by_default(qapp):
    ThemeRegistry.get_instance().register(_IslandsTheme())
    ThemeRegistry.get_instance().register(_TestTheme())
    mgr = ThemeManager.get_instance()
    assert mgr.islands_preference is None

    mgr.set_theme_by_name("islandsy")
    assert mgr.islands_mode is True
    # A theme with no opinion switches the layout back off.
    mgr.set_theme_by_name("testtheme")
    assert mgr.islands_mode is False


def test_saved_preference_overrides_theme_default(qapp):
    ThemeRegistry.get_instance().register(_IslandsTheme())
    ThemeRegistry.get_instance().register(_TestTheme())
    mgr = ThemeManager.get_instance()

    mgr.set_islands_mode(False)
    mgr.set_theme_by_name("islandsy")
    assert mgr.islands_mode is False  # the user said no, on any theme

    mgr.set_islands_mode(True)
    mgr.set_theme_by_name("testtheme")
    assert mgr.islands_mode is True  # the user said yes, on any theme

    mgr.set_islands_mode(None)  # back to following the theme
    assert mgr.islands_preference is None
    assert mgr.islands_mode is False
    mgr.set_theme_by_name("islandsy")
    assert mgr.islands_mode is True


def test_set_islands_mode_emits_only_on_effective_change(qapp):
    ThemeRegistry.get_instance().register(_IslandsTheme())
    mgr = ThemeManager.get_instance()
    mgr.set_theme_by_name("islandsy")
    seen: list[str] = []
    mgr.theme_changed.connect(seen.append)

    mgr.set_islands_mode(True)  # already on via the theme default: no repaint
    assert seen == []
    mgr.set_islands_mode(False)
    assert seen == ["islandsy"]
    mgr.set_islands_mode(None)  # follows the theme again -> on
    assert seen == ["islandsy", "islandsy"]


def test_builtin_islands_theme_declares_islands_layout():
    from lightfall_utils.theming import builtin

    assert builtin.IslandsThemePlugin().get_theme_definition().islands_layout is True
    # Flat themes keep no opinion so their layout stays off by default.
    assert builtin.SlateThemePlugin().get_theme_definition().islands_layout is None
    assert builtin.LightThemePlugin().get_theme_definition().islands_layout is None


# --- QPalette: Window follows the layout; every role is filled -------------


def _palette_after_apply(mgr, qapp):
    mgr.apply_to_application()
    return qapp.palette()


def test_window_role_follows_islands_layout(qapp):
    from PySide6.QtGui import QPalette

    ThemeRegistry.get_instance().register(_IslandsTheme())
    mgr = ThemeManager.get_instance()
    mgr.set_theme_by_name("islandsy")

    pal = _palette_after_apply(mgr, qapp)
    assert pal.color(QPalette.ColorRole.Window).name() == "#27272a"  # sea

    mgr.set_islands_mode(False)
    pal = _palette_after_apply(mgr, qapp)
    assert pal.color(QPalette.ColorRole.Window).name() == "#18181b"  # background


@pytest.mark.parametrize(
    ("theme_name", "expected_role"),
    [("slate", "sea"), ("catppuccin_mocha", "sea"), ("light", "background")],
)
def test_other_themes_keep_their_window_role(qapp, theme_name, expected_role):
    """Themes without islands_layout=True paint Window exactly as 0.3.x did
    (dark: sea, light: background), whatever the layout preference."""
    from PySide6.QtGui import QPalette

    from lightfall_utils.theming import builtin

    reg = ThemeRegistry.get_instance()
    for cls in (
        builtin.SlateThemePlugin,
        builtin.CatppuccinMochaThemePlugin,
        builtin.LightThemePlugin,
    ):
        reg.register(cls())
    mgr = ThemeManager.get_instance()
    mgr.set_theme_by_name(theme_name)
    expected = getattr(mgr.colors, expected_role).lower()
    assert mgr.colors.sea.lower() != mgr.colors.background.lower()  # a real distinction
    for pref in (None, True, False):
        mgr.set_islands_mode(pref)
        pal = _palette_after_apply(mgr, qapp)
        assert pal.color(QPalette.ColorRole.Window).name() == expected, (theme_name, pref)


def test_flat_theme_window_role_is_unchanged(qapp):
    from PySide6.QtGui import QPalette

    ThemeRegistry.get_instance().register(_TestTheme())
    mgr = ThemeManager.get_instance()
    mgr.set_theme_by_name("testtheme")
    bg = mgr.colors.background
    for pref in (None, True, False):
        mgr.set_islands_mode(pref)
        pal = _palette_after_apply(mgr, qapp)
        # No distinct sea: Window is the background whatever the layout.
        assert pal.color(QPalette.ColorRole.Window).name() == bg.lower()


@pytest.mark.parametrize("theme_name", ["islands", "slate", "light"])
def test_palette_shades_and_disabled_group_come_from_theme(qapp, theme_name):
    from PySide6.QtGui import QColor, QPalette

    from lightfall_utils.theming import builtin

    reg = ThemeRegistry.get_instance()
    for cls in (builtin.IslandsThemePlugin, builtin.SlateThemePlugin, builtin.LightThemePlugin):
        reg.register(cls())
    mgr = ThemeManager.get_instance()
    mgr.set_theme_by_name(theme_name)
    pal = _palette_after_apply(mgr, qapp)
    c = mgr.colors
    role = QPalette.ColorRole
    group = QPalette.ColorGroup

    # Nothing is left to Qt's light-grey defaults.
    shades = {
        r: pal.color(r) for r in (role.Light, role.Midlight, role.Mid, role.Dark, role.Shadow)
    }
    qt_defaults = {"#ffffff", "#cacaca", "#b8b8b8", "#9f9f9f", "#767676"}
    if mgr.is_dark:
        assert not ({col.name() for col in shades.values()} & qt_defaults), shades
        assert shades[role.Mid].name() == c.border.lower()
        # Shades are ordered: light above surface, dark at or below background.
        assert shades[role.Light].lightness() > QColor(c.surface).lightness()
        assert shades[role.Dark].lightness() <= QColor(c.background).lightness()
        assert shades[role.Shadow].lightness() < shades[role.Dark].lightness()
    else:
        assert (
            shades[role.Light].lightness()
            > shades[role.Midlight].lightness()
            > shades[role.Mid].lightness()
            > shades[role.Dark].lightness()
            > shades[role.Shadow].lightness()
        )

    disabled = pal.color(group.Disabled, role.Text)
    assert disabled != pal.color(group.Active, role.Text)
    assert disabled == pal.color(group.Disabled, role.WindowText)
    assert disabled == pal.color(group.Disabled, role.ButtonText)
    # Muted but still readable against the surface.
    assert abs(disabled.lightness() - QColor(c.surface).lightness()) > 40
    assert pal.color(group.Disabled, role.Highlight).name() == c.border.lower()
