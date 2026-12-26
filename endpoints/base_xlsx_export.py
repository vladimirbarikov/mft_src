"""
Reusable XLSX workbook helpers for Material Flow Table Database.

Provides generic openpyxl operations driven by declarative configuration:
workbook creation, styles, merged ranges, dimensions, optional logo insertion,
print settings, dynamic row style copying and file persistence. Business data
and export-specific row construction remain in the corresponding API modules.

Version: 1.0.0
Compatibility: Python 3.14.4+, openpyxl 3.1.5+, Pillow 10+
Maintainer: PLD Engineering Center
Created: 2026-12-26
Last Modified: 2026-12-26
License: MIT
Status: Development
"""

from copy import copy
from pathlib import Path
import tempfile
from typing import Any, Dict, Tuple, cast

from openpyxl import Workbook
from openpyxl.drawing.image import Image
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.page import PageMargins
from openpyxl.worksheet.worksheet import Worksheet
from openpyxl.worksheet.properties import PageSetupProperties

from config import get_logger


logger = get_logger(__name__)


class BaseXLSXExport:
    """Apply declarative XLSX settings without export-specific business logic."""

    @staticmethod
    def _make_border(style: Dict[str, Any]) -> Border:
        """Create an equal border on all cell sides."""
        side = Side(
            style=style.get("style", "thin"),
            color=style.get("color", "000000"),
        )
        return Border(
            left=side,
            right=side,
            top=side,
            bottom=side,
        )

    @classmethod
    def apply_style(
        cls,
        cell: Any,
        style: Dict[str, Any],
    ) -> None:
        """Apply one declarative style profile to a cell."""
        if "font" in style:
            cell.font = Font(**style["font"])
        if "alignment" in style:
            cell.alignment = Alignment(**style["alignment"])
        if "fill" in style:
            cell.fill = PatternFill(
                fill_type="solid",
                fgColor=style["fill"]["color"],
            )
        if "border" in style:
            cell.border = cls._make_border(style["border"])

    @classmethod
    def _apply_print_settings(
        cls,
        worksheet: Worksheet,
        settings: Dict[str, Any],
    ) -> None:
        """Apply page orientation, scaling, centering and margins."""
        worksheet.page_setup.orientation = settings["orientation"]
        worksheet.page_setup.paperSize = settings["paper_size"]
        worksheet.page_setup.fitToWidth = settings["fit_to_width"]
        worksheet.page_setup.fitToHeight = settings["fit_to_height"]
        worksheet.sheet_properties.pageSetUpPr = PageSetupProperties(
            fitToPage=True
        )
        worksheet.print_options.horizontalCentered = settings[
            "horizontal_centered"
        ]
        worksheet.page_margins = PageMargins(**settings["margins"])

    @staticmethod
    def _apply_layout(
        worksheet: Worksheet,
        config: Dict[str, Any],
    ) -> None:
        """Apply merged ranges, dimensions and static labels."""
        for merged_range in config["merged_ranges"]:
            worksheet.merge_cells(merged_range)
        for column, width in config["column_widths"].items():
            worksheet.column_dimensions[column].width = width
        for row_number, height in config["row_heights"].items():
            worksheet.row_dimensions[row_number].height = height
        for coordinate, value in config["labels"].items():
            worksheet[coordinate] = value

    @classmethod
    def _apply_cell_styles(
        cls,
        worksheet: Worksheet,
        config: Dict[str, Any],
    ) -> None:
        """Apply default and named style profiles to worksheet cells."""
        max_row = max(config["row_heights"])
        max_column = len(config["column_widths"])
        default_style = config["style_profiles"]["default"]
        for row in worksheet.iter_rows(
            min_row=1,
            max_row=max_row,
            min_col=1,
            max_col=max_column,
        ):
            for cell in row:
                cls.apply_style(cell, default_style)

        for coordinate, style_name in config["cell_style_names"].items():
            cls.apply_style(
                worksheet[coordinate],
                config["style_profiles"][style_name],
            )

    @classmethod
    def create_workbook(
        cls,
        config: Dict[str, Any],
    ) -> Tuple[Workbook, Worksheet]:
        """Create one workbook and apply static layout and style settings."""
        workbook = Workbook()
        worksheet = workbook.active
        assert isinstance(worksheet, Worksheet)
        worksheet.title = config["sheet_name"]

        cls._apply_layout(worksheet, config)
        cls._apply_cell_styles(worksheet, config)
        cls._apply_print_settings(
            worksheet,
            config["print_settings"],
        )
        return workbook, worksheet

    @staticmethod
    def add_logo(
        worksheet: Worksheet,
        logo_config: Dict[str, Any],
    ) -> None:
        """Insert a local confidential logo or use a text fallback."""
        logo_path = Path(logo_config["path"])
        try:
            if not logo_path.is_file():
                raise FileNotFoundError(logo_path)

            logo = Image(str(logo_path))
            logo.width = logo_config["width"]
            logo.height = logo_config["height"]
            worksheet.add_image(logo, logo_config["anchor"])
            return
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.warning(
                "XLSX logo is unavailable; text fallback is used: %s",
                exc,
            )

        fallback_cell = cast(Any, worksheet)[
            logo_config["fallback_coordinate"]
        ]
        fallback_text = logo_config["fallback_text"]
        fallback_cell.value = (
            f"{fallback_cell.value} | {fallback_text}"
            if fallback_cell.value
            else fallback_text
        )

    @staticmethod
    def copy_row_style(
        worksheet: Worksheet,
        source_row: int,
        target_row: int,
        max_column: int,
    ) -> None:
        """Copy cell styles and row height to one dynamic output row."""
        for column in range(1, max_column + 1):
            source = worksheet.cell(source_row, column)
            target = worksheet.cell(target_row, column)
            target._style = copy(source._style)  # noqa: SLF001
            if source.number_format:
                target.number_format = source.number_format
        worksheet.row_dimensions[target_row].height = (
            worksheet.row_dimensions[source_row].height
        )

    @staticmethod
    def set_print_area(
        worksheet: Worksheet,
        last_row: int,
        last_column: int,
    ) -> None:
        """Set the final print area after dynamic rows are known."""
        worksheet.print_area = (
            f"A1:{get_column_letter(last_column)}{last_row}"
        )

    @staticmethod
    def save_workbook(
        workbook: Workbook,
        prefix: str,
        suffix: str = ".xlsx",
    ) -> str:
        """Persist a workbook to a new temporary file and return its path."""
        with tempfile.NamedTemporaryFile(
            prefix=prefix,
            suffix=suffix,
            delete=False,
        ) as output:
            output_path = output.name
        workbook.save(output_path)
        workbook.close()
        return output_path


__all__ = ["BaseXLSXExport"]
