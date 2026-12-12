# pylint: disable=wrong-import-position
"""
Unit tests for dags/tasks/transformer.py.

Focus of this suite: the `map_cyrillic` flag (v1.1.0) that controls
Cyrillic-to-Latin look-alike mapping in basic_clean_text() and its
propagation through advanced_clean_text() fallbacks.

Run:  pytest tests/test_transformer.py --no-cov -v

Version: 1.0.0
Created: 2026-12-01
"""
from pathlib import Path
import sys

import polars as pl

# The relative path to the root project directory
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Local imports
from dags.common import transformer  # noqa: E402
from dags.common.transformer import (  # noqa: E402
    advanced_clean_text,
    basic_clean_text,
)


# Cyrillic look-alikes covered by the mapping (lowercase, as the
# cleaner lowercases text before mapping)
CYRILLIC_LOOKALIKES = 'авекмнорстх'
LATIN_EQUIVALENTS = 'abekmhopctx'


class TestBasicCleanTextMapCyrillic:
    """Tests for the map_cyrillic flag of basic_clean_text()."""

    def test_default_maps_lookalikes(self):
        """Default (True) keeps legacy behavior: look-alikes become Latin."""
        df = pl.DataFrame({'col': [CYRILLIC_LOOKALIKES]})
        result = basic_clean_text(df, 'col')
        assert result['col'][0] == LATIN_EQUIVALENTS

    def test_explicit_true_maps_lookalikes(self):
        df = pl.DataFrame({'col': [CYRILLIC_LOOKALIKES]})
        result = basic_clean_text(df, 'col', map_cyrillic=True)
        assert result['col'][0] == LATIN_EQUIVALENTS

    def test_false_preserves_cyrillic(self):
        """Free Russian text must survive cleaning unchanged (but lowercased)."""
        df = pl.DataFrame({'col': ['Рычаг Подвески Нижний Правый']})
        result = basic_clean_text(df, 'col', map_cyrillic=False)
        assert result['col'][0] == 'рычаг подвески нижний правый'

    def test_false_still_normalizes_spaces_and_case(self):
        """map_cyrillic=False disables ONLY the mapping, not the cleaning."""
        df = pl.DataFrame({'col': ['  Рулевая   Колонка  В  Сборе  ']})
        result = basic_clean_text(df, 'col', map_cyrillic=False)
        assert result['col'][0] == 'рулевая колонка в сборе'

    def test_true_mixed_text_maps_only_lookalikes(self):
        """With mapping enabled, look-alikes change, the rest stays Cyrillic."""
        df = pl.DataFrame({'col': ['лилия']})  # no look-alikes at all
        result = basic_clean_text(df, 'col', map_cyrillic=True)
        assert result['col'][0] == 'лилия'
        df = pl.DataFrame({'col': ['ара']})  # а->a, р->p
        result = basic_clean_text(df, 'col', map_cyrillic=True)
        assert result['col'][0] == 'apa'

    def test_none_values_preserved_both_modes(self):
        df = pl.DataFrame({'col': [None, 'текст']})
        for flag in (True, False):
            result = basic_clean_text(df, 'col', map_cyrillic=flag)
            assert result['col'][0] is None
            assert result['col'][1] is not None

    def test_missing_column_returns_df_unchanged(self):
        df = pl.DataFrame({'other': ['abc']})
        result = basic_clean_text(df, 'missing', map_cyrillic=False)
        assert result.equals(df)


class TestAdvancedCleanTextMapCyrillic:
    """Tests for the map_cyrillic flag of advanced_clean_text()."""

    def test_false_preserves_cyrillic_with_camel_split(self):
        """Cyrillic CamelCase is split, but letters are never transliterated."""
        df = pl.DataFrame({'col': ['РычагПодвески']})
        result = advanced_clean_text(df, 'col', map_cyrillic=False)
        assert result['col'][0] == 'рычаг подвески'

    def test_false_latin_text_unchanged(self):
        """English supplier names clean identically in both modes."""
        df = pl.DataFrame({'col': ['AutoParts-Company Ltd.']})
        result = advanced_clean_text(df, 'col', map_cyrillic=False)
        assert result['col'][0] == 'auto parts company ltd'

    def test_fallback_propagates_false(self, monkeypatch):
        """On processing errors the fallback must receive map_cyrillic=False."""
        captured = {}

        def fake_basic(df, col, map_cyrillic=True):
            captured['map_cyrillic'] = map_cyrillic
            return df

        monkeypatch.setattr(transformer, 'basic_clean_text', fake_basic)
        # Non-string column forces a processing error inside advanced cleaning
        df = pl.DataFrame({'col': [123]})
        advanced_clean_text(df, 'col', map_cyrillic=False)
        assert captured['map_cyrillic'] is False

    def test_fallback_propagates_true(self, monkeypatch):
        captured = {}

        def fake_basic(df, col, map_cyrillic=True):
            captured['map_cyrillic'] = map_cyrillic
            return df

        monkeypatch.setattr(transformer, 'basic_clean_text', fake_basic)
        df = pl.DataFrame({'col': [123]})
        advanced_clean_text(df, 'col', map_cyrillic=True)
        assert captured['map_cyrillic'] is True
