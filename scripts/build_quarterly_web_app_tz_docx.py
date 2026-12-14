"""Собирает Word-версию бизнес-ТЗ из утвержденного Markdown-файла."""

from __future__ import annotations

import re
from pathlib import Path

from docx import Document
from docx.enum.section import WD_SECTION
from docx.enum.table import WD_CELL_VERTICAL_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "src_oop/jobs/annual_procurement_plan/QUARTERLY_WEB_APP_TZ.md"
OUTPUT = ROOT / "src_oop/jobs/annual_procurement_plan/QUARTERLY_WEB_APP_TZ.docx"


def _set_cell_shading(cell, fill: str) -> None:
    """Задает заливку ячейки для шапок таблиц и строк с чередованием."""
    shading = OxmlElement("w:shd")
    shading.set(qn("w:fill"), fill)
    cell._tc.get_or_add_tcPr().append(shading)


def _set_repeat_table_header(row) -> None:
    """Повторяет заголовок таблицы после переноса на новую страницу."""
    table_row_properties = row._tr.get_or_add_trPr()
    repeat = OxmlElement("w:tblHeader")
    repeat.set(qn("w:val"), "true")
    table_row_properties.append(repeat)


def _add_inline_markup(paragraph, text: str) -> None:
    """Переносит простой Markdown bold/code в форматирование Word."""
    token_pattern = re.compile(r"(\*\*.+?\*\*|`.+?`)")
    for token in token_pattern.split(text):
        if not token:
            continue
        if token.startswith("**") and token.endswith("**"):
            paragraph.add_run(token[2:-2]).bold = True
        elif token.startswith("`") and token.endswith("`"):
            run = paragraph.add_run(token[1:-1])
            run.font.name = "Consolas"
            run.font.size = Pt(9.5)
        else:
            paragraph.add_run(token)


def _parse_table_row(line: str) -> list[str]:
    """Разбирает строку Markdown-таблицы с учетом экранированных разделителей."""
    return [cell.strip() for cell in line.strip().strip("|").split("|")]


def _is_table_separator(line: str) -> bool:
    """Определяет строку Markdown, задающую выравнивание колонок таблицы."""
    cells = _parse_table_row(line)
    return bool(cells) and all(
        re.fullmatch(r":?-{3,}:?", cell.replace(" ", ""))
        for cell in cells
    )


def _format_table(table) -> None:
    """Оформляет таблицу для удобного чтения и повторяет ее шапку на страницах."""
    table.style = "Table Grid"
    table.autofit = True
    for row_index, row in enumerate(table.rows):
        for cell in row.cells:
            cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.TOP
            for paragraph in cell.paragraphs:
                paragraph.paragraph_format.space_after = Pt(3)
                paragraph.paragraph_format.line_spacing = 1.0
                for run in paragraph.runs:
                    run.font.name = "Times New Roman"
                    run.font.size = Pt(9)
            if row_index == 0:
                _set_cell_shading(cell, "24476B")
                for paragraph in cell.paragraphs:
                    for run in paragraph.runs:
                        run.font.bold = True
                        run.font.color.rgb = RGBColor(255, 255, 255)
            elif row_index % 2 == 0:
                _set_cell_shading(cell, "F1F4F7")
    _set_repeat_table_header(table.rows[0])


def build_document() -> Path:
    """Преобразует разделы, списки и таблицы ТЗ в редактируемый DOCX."""
    lines: list[str] = []
    for raw_line in SOURCE.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        # Перенос в исходнике продолжает требование в том же абзаце Word.
        if (line and lines and lines[-1]
                and not re.match(r"^(?:#|\||- |\d+\. )", line)
                and not lines[-1].startswith(("#", "|"))):
            lines[-1] += " " + line
        else:
            lines.append(line)
    document = Document()
    section = document.sections[0]
    section.page_width = Inches(8.27)
    section.page_height = Inches(11.69)
    section.top_margin = Inches(0.75)
    section.bottom_margin = Inches(0.75)
    section.left_margin = Inches(0.8)
    section.right_margin = Inches(0.8)

    normal = document.styles["Normal"]
    normal.font.name = "Times New Roman"
    normal.font.size = Pt(10.5)
    normal.paragraph_format.space_after = Pt(5)
    normal.paragraph_format.line_spacing = 1.08
    for style_name, size in (("Title", 19), ("Heading 1", 15), ("Heading 2", 12)):
        style = document.styles[style_name]
        style.font.name = "Times New Roman"
        style.font.size = Pt(size)
        style.font.color.rgb = RGBColor(30, 55, 80)
        style.paragraph_format.keep_with_next = True

    footer = section.footer.paragraphs[0]
    footer.alignment = WD_ALIGN_PARAGRAPH.CENTER
    footer.add_run("Техническое задание · Стратегический план продаж и план закупа")
    footer.runs[0].font.name = "Times New Roman"
    footer.runs[0].font.size = Pt(8)

    index = 0
    title_added = False
    while index < len(lines):
        line = lines[index].strip()
        if not line:
            index += 1
            continue

        if line.startswith("|"):
            table_lines = []
            while index < len(lines) and lines[index].strip().startswith("|"):
                table_lines.append(lines[index].strip())
                index += 1
            parsed = [
                _parse_table_row(item)
                for item in table_lines
                if not _is_table_separator(item)
            ]
            if not parsed:
                continue
            column_count = max(map(len, parsed))
            table = document.add_table(rows=len(parsed), cols=column_count)
            for row_index, row in enumerate(parsed):
                for column_index in range(column_count):
                    cell_text = row[column_index] if column_index < len(row) else ""
                    paragraph = table.cell(row_index, column_index).paragraphs[0]
                    _add_inline_markup(paragraph, cell_text)
            _format_table(table)
            document.add_paragraph()
            continue

        if line.startswith("# "):
            paragraph = document.add_paragraph(style="Title" if not title_added else "Heading 1")
            _add_inline_markup(paragraph, line[2:])
            title_added = True
        elif line.startswith("## "):
            paragraph = document.add_paragraph(style="Heading 1")
            _add_inline_markup(paragraph, line[3:])
        elif line.startswith("### "):
            paragraph = document.add_paragraph(style="Heading 2")
            _add_inline_markup(paragraph, line[4:])
        elif re.match(r"^\d+\.\s+", line):
            paragraph = document.add_paragraph(style="List Number")
            _add_inline_markup(paragraph, re.sub(r"^\d+\.\s+", "", line))
        elif line.startswith("- "):
            paragraph = document.add_paragraph(style="List Bullet")
            _add_inline_markup(paragraph, line[2:])
        else:
            paragraph = document.add_paragraph()
            _add_inline_markup(paragraph, line)
        index += 1

    document.core_properties.title = "Стратегический план продаж и план закупа"
    document.core_properties.subject = "Помесячное планирование продаж и закупок"
    document.core_properties.author = ""
    document.core_properties.last_modified_by = ""
    document.save(OUTPUT)
    return OUTPUT


if __name__ == "__main__":
    print(build_document())
