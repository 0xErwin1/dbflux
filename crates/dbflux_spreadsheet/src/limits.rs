//! Sizes a sheet from its records before calamine builds it.
//!
//! calamine lays a sheet out as one dense range over the bounding box of its
//! cells, so a small file with two cells far apart asks for gigabytes. xlsx
//! ranges are built one sheet at a time; ods and xls readers build every
//! sheet while the workbook opens, so those are checked before that.
//!
//! An XML or record stream that ends early or does not parse is left to
//! calamine to report, unless going on would skip cells it could still load.

use std::io::{BufReader, Read, Seek};

use calamine::{DataRef, Xlsx, XlsxError};
use quick_xml::Reader;
use quick_xml::events::{BytesStart, Event};

use crate::error::SpreadsheetError;
use crate::grid::MAX_GRID_CELLS;

/// The most cells an ods or xls workbook may make calamine hold across all
/// its sheets while it opens.
const MAX_LOADED_CELLS: usize = 4 * MAX_GRID_CELLS;

/// calamine's caps on the repeat counts of an ods sheet.
const ODS_MAX_ROWS: usize = 1_048_576;
const ODS_MAX_COLUMNS: usize = 16_384;

/// The bounding box of a sheet's cells, as zero-based inclusive positions.
#[derive(Default)]
struct Bounds {
    corners: Option<((usize, usize), (usize, usize))>,
}

impl Bounds {
    fn include(&mut self, rows: (usize, usize), columns: (usize, usize)) {
        let (first, last) = self
            .corners
            .get_or_insert(((rows.0, columns.0), (rows.1, columns.1)));

        *first = (first.0.min(rows.0), first.1.min(columns.0));
        *last = (last.0.max(rows.1), last.1.max(columns.1));
    }

    fn include_cell(&mut self, row: usize, column: usize) {
        self.include((row, row), (column, column));
    }

    /// Rows and columns of the grid padded to A1.
    fn size_from_a1(&self) -> (usize, usize) {
        self.corners
            .map_or((0, 0), |(_, last)| (last.0 + 1, last.1 + 1))
    }

    fn area(&self) -> usize {
        self.corners.map_or(0, |(first, last)| {
            (last.0 - first.0 + 1).saturating_mul(last.1 - first.1 + 1)
        })
    }

    fn too_large(&self) -> SpreadsheetError {
        let (rows, columns) = self.size_from_a1();

        SpreadsheetError::SheetTooLarge {
            rows,
            columns,
            limit: MAX_GRID_CELLS,
        }
    }
}

/// The cells calamine holds for a whole ods or xls workbook.
#[derive(Default)]
struct LoadedCells(usize);

impl LoadedCells {
    /// Adds one sheet: `stored` is the number of cells its records hold,
    /// which can exceed the range built from them.
    fn add_sheet(&mut self, bounds: &Bounds, stored: usize) -> Result<(), SpreadsheetError> {
        if bounds.area() > MAX_GRID_CELLS {
            return Err(bounds.too_large());
        }

        self.0 = self.0.saturating_add(bounds.area().max(stored));
        self.check(0)
    }

    /// Fails when `pending` more cells would pass the budget.
    fn check(&self, pending: usize) -> Result<(), SpreadsheetError> {
        if self.0.saturating_add(pending) > MAX_LOADED_CELLS {
            return Err(SpreadsheetError::malformed(format!(
                "the workbook holds more than {MAX_LOADED_CELLS} cells across its sheets"
            )));
        }

        Ok(())
    }
}

/// Refuses an xlsx sheet whose grid would pass [`MAX_GRID_CELLS`].
pub(crate) fn check_xlsx_sheet<R: Read + Seek>(
    xlsx: &mut Xlsx<R>,
    name: &str,
) -> Result<(), SpreadsheetError> {
    let mut cells = match xlsx.worksheet_cells_reader(name) {
        Ok(cells) => cells,
        Err(XlsxError::NotAWorksheet(_)) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let mut bounds = Bounds::default();

    while let Some(cell) = cells.next_cell_with_formula()? {
        let has_formula = cell.formula.is_some_and(|formula| !formula.is_empty());

        if has_formula || cell.value != DataRef::Empty {
            let (row, column) = cell.pos;
            bounds.include_cell(row as usize, column as usize);
        }
    }

    let (rows, columns) = bounds.size_from_a1();
    if rows.saturating_mul(columns) > MAX_GRID_CELLS {
        return Err(bounds.too_large());
    }

    Ok(())
}

/// Refuses an ods package whose sheets calamine could not hold.
pub(crate) fn check_ods<R: Read + Seek>(source: R) -> Result<(), SpreadsheetError> {
    let mut archive = zip::ZipArchive::new(source)?;

    // calamine refuses an encrypted package before it reads the content.
    if ods_is_encrypted(&mut archive)? {
        return Ok(());
    }

    if archive.index_for_name("content.xml").is_none() {
        return Ok(());
    }

    let mut reader = xml_reader(BufReader::new(archive.by_name("content.xml")?));
    let mut buffer = Vec::new();
    let mut loaded = LoadedCells::default();
    let mut table: Option<OdsTable> = None;

    loop {
        buffer.clear();

        match reader.read_event_into(&mut buffer).map_err(ods_xml_error)? {
            Event::Start(element) => match element.name().as_ref() {
                // calamine goes on with the outer table, so its cells would
                // no longer be counted here.
                b"table:table" if table.is_some() => {
                    return Err(SpreadsheetError::malformed(
                        "a table is inside another table",
                    ));
                }
                b"table:table" => table = Some(OdsTable::default()),
                b"table:table-row" => {
                    if let Some(table) = &mut table {
                        let repeat = repeat_count(&element, b"table:number-rows-repeated")?;
                        table.read_row(&mut reader, repeat, &loaded)?;
                    }
                }
                _ => {}
            },
            Event::End(element) if element.name().as_ref() == b"table:table" => {
                if let Some(table) = table.take() {
                    loaded.add_sheet(&table.bounds, table.stored)?;
                }
            }
            Event::Eof => return Ok(()),
            _ => {}
        }
    }
}

#[derive(Default)]
struct OdsTable {
    bounds: Bounds,
    stored: usize,
    next_row: usize,
}

impl OdsTable {
    /// Reads the cells of the row whose start tag was just read.
    fn read_row<R: std::io::BufRead>(
        &mut self,
        reader: &mut Reader<R>,
        repeat: usize,
        loaded: &LoadedCells,
    ) -> Result<(), SpreadsheetError> {
        let repeat = repeat.min(ODS_MAX_ROWS - self.next_row);
        let mut buffer = Vec::new();
        let mut skipped = Vec::new();
        let mut column = 0;
        // calamine keeps an empty cell only once another cell follows it.
        let mut kept = 0;

        loop {
            buffer.clear();

            match reader.read_event_into(&mut buffer).map_err(ods_xml_error)? {
                Event::Start(cell)
                    if matches!(
                        cell.name().as_ref(),
                        b"table:table-cell" | b"table:covered-table-cell"
                    ) =>
                {
                    let width = repeat_count(&cell, b"table:number-columns-repeated")?
                        .min(ODS_MAX_COLUMNS - column);
                    kept = column;

                    if ods_cell_has_data(&cell)? && width > 0 && repeat > 0 {
                        self.bounds.include(
                            (self.next_row, self.next_row + repeat - 1),
                            (column, column + width - 1),
                        );
                        kept = column + width;
                    }

                    column += width;
                    skip_ods_cell(reader, &mut skipped)?;
                }
                Event::End(element) if element.name().as_ref() == b"table:table-row" => break,
                Event::Eof => return Err(SpreadsheetError::malformed("a table row is not closed")),
                _ => {}
            }
        }

        self.stored = self.stored.saturating_add(kept);
        self.next_row += repeat;
        loaded.check(self.stored)
    }
}

/// Reads up to the end tag of the cell whose start tag was just read.
///
/// calamine ends a cell at the first cell end tag, so it would load whatever
/// follows a nested cell. A file that nests them is refused.
fn skip_ods_cell<R: std::io::BufRead>(
    reader: &mut Reader<R>,
    buffer: &mut Vec<u8>,
) -> Result<(), SpreadsheetError> {
    let is_cell = |name: &[u8]| matches!(name, b"table:table-cell" | b"table:covered-table-cell");

    loop {
        buffer.clear();

        match reader.read_event_into(buffer).map_err(ods_xml_error)? {
            Event::Start(element) if is_cell(element.name().as_ref()) => {
                return Err(SpreadsheetError::malformed("a cell is inside another cell"));
            }
            Event::End(element) if is_cell(element.name().as_ref()) => return Ok(()),
            Event::Eof => return Err(SpreadsheetError::malformed("a cell is not closed")),
            _ => {}
        }
    }
}

/// Whether calamine reads a value or a formula from the cell.
fn ods_cell_has_data(cell: &BytesStart<'_>) -> Result<bool, SpreadsheetError> {
    for attribute in cell.attributes().with_checks(false) {
        let attribute = attribute.map_err(ods_xml_error)?;
        let value = attribute.value.as_ref();

        let has_data = match attribute.key.as_ref() {
            b"office:value"
            | b"office:string-value"
            | b"office:date-value"
            | b"office:time-value"
            | b"office:boolean-value" => true,
            b"office:value-type" => value == b"string",
            b"table:formula" => !value.is_empty(),
            _ => false,
        };

        if has_data {
            return Ok(true);
        }
    }

    Ok(false)
}

fn repeat_count(element: &BytesStart<'_>, name: &[u8]) -> Result<usize, SpreadsheetError> {
    for attribute in element.attributes().with_checks(false) {
        let attribute = attribute.map_err(ods_xml_error)?;

        if attribute.key.as_ref() == name {
            return std::str::from_utf8(&attribute.value)
                .ok()
                .and_then(|value| value.parse().ok())
                .ok_or_else(|| SpreadsheetError::malformed("a repeat count is not a number"));
        }
    }

    Ok(1)
}

fn ods_is_encrypted<R: Read + Seek>(
    archive: &mut zip::ZipArchive<R>,
) -> Result<bool, SpreadsheetError> {
    if archive.index_for_name("META-INF/manifest.xml").is_none() {
        return Ok(false);
    }

    let mut reader = xml_reader(BufReader::new(archive.by_name("META-INF/manifest.xml")?));
    let mut buffer = Vec::new();
    let mut in_entries = false;

    loop {
        buffer.clear();

        match reader.read_event_into(&mut buffer).map_err(ods_xml_error)? {
            Event::Start(element) => match element.name().as_ref() {
                b"manifest:file-entry" => in_entries = true,
                b"manifest:encryption-data" if in_entries => return Ok(true),
                _ => {}
            },
            Event::Eof => return Ok(false),
            _ => {}
        }
    }
}

/// An XML reader set up the way calamine sets up its own.
fn xml_reader<R: std::io::BufRead>(source: R) -> Reader<R> {
    let mut reader = Reader::from_reader(source);
    let config = reader.config_mut();
    config.check_end_names = false;
    config.check_comments = false;
    config.expand_empty_elements = true;
    reader
}

fn ods_xml_error(error: impl std::fmt::Display) -> SpreadsheetError {
    SpreadsheetError::malformed(format!("invalid XML: {error}"))
}

/// Refuses an xls compound file whose sheets calamine could not hold.
///
/// A file this cannot read is left to calamine, which opens it the same way.
pub(crate) fn check_xls<R: Read + Seek>(source: R) -> Result<(), SpreadsheetError> {
    let Ok(mut container) = cfb::CompoundFile::open(source) else {
        return Ok(());
    };
    let Ok(mut workbook) = container
        .open_stream("Workbook")
        .or_else(|_| container.open_stream("Book"))
    else {
        return Ok(());
    };
    let mut stream = Vec::new();
    if workbook.read_to_end(&mut stream).is_err() {
        return Ok(());
    }

    let mut sheet_offsets = Vec::new();
    for (kind, data) in BiffRecords(&stream) {
        match kind {
            // An encrypted workbook, which calamine refuses here.
            FILE_PASS if read_u16(data, 0).is_some_and(|flag| flag != 0) => return Ok(()),
            BOUND_SHEET => {
                if let Some(offset) = data.first_chunk::<4>() {
                    sheet_offsets.push(u32::from_le_bytes(*offset) as usize);
                }
            }
            END_OF_SUBSTREAM => break,
            _ => {}
        }
    }

    let mut loaded = LoadedCells::default();
    for offset in sheet_offsets {
        let Some(sheet) = stream.get(offset..) else {
            return Ok(());
        };
        let (bounds, stored) = xls_sheet_cells(sheet);
        loaded.add_sheet(&bounds, stored)?;
    }

    Ok(())
}

const FORMULA: u16 = 0x0006;
const END_OF_SUBSTREAM: u16 = 0x000A;
const FILE_PASS: u16 = 0x002F;
const BOUND_SHEET: u16 = 0x0085;
const MUL_RK: u16 = 0x00BD;
const RSTRING: u16 = 0x00D6;
const LABEL_SST: u16 = 0x00FD;
const NUMBER: u16 = 0x0203;
const LABEL: u16 = 0x0204;
const BOOL_ERR: u16 = 0x0205;
const FORMULA_STRING: u16 = 0x0207;
const RK: u16 = 0x027E;
const BEGIN_OF_SUBSTREAM: u16 = 0x0809;

/// The cells of the sheet substream that starts `stream`, skipping the
/// substreams nested in it as calamine does.
fn xls_sheet_cells(stream: &[u8]) -> (Bounds, usize) {
    let mut bounds = Bounds::default();
    let mut stored = 0_usize;
    let mut formula_position = (0, 0);
    let mut started = false;
    let mut nested = 0_usize;

    for (kind, data) in BiffRecords(stream) {
        if nested > 0 {
            match kind {
                BEGIN_OF_SUBSTREAM => nested += 1,
                END_OF_SUBSTREAM => nested -= 1,
                _ => {}
            }
            continue;
        }

        let position = read_u16(data, 0)
            .zip(read_u16(data, 2))
            .map(|(row, column)| (usize::from(row), usize::from(column)));

        match (kind, position) {
            (BEGIN_OF_SUBSTREAM, _) if started => nested += 1,
            (BEGIN_OF_SUBSTREAM, _) => started = true,
            (END_OF_SUBSTREAM, _) => break,
            (NUMBER | LABEL | RSTRING | BOOL_ERR | RK | LABEL_SST, Some((row, column))) => {
                bounds.include_cell(row, column);
                stored = stored.saturating_add(1);
            }
            (FORMULA, Some((row, column))) => {
                formula_position = (row, column);
                bounds.include_cell(row, column);
                stored = stored.saturating_add(1);
            }
            (FORMULA_STRING, _) => {
                bounds.include_cell(formula_position.0, formula_position.1);
                stored = stored.saturating_add(1);
            }
            (MUL_RK, Some((row, first))) => {
                let last = data
                    .last_chunk::<2>()
                    .map(|bytes| usize::from(u16::from_le_bytes(*bytes)));

                if let Some(last) = last.filter(|last| *last >= first) {
                    bounds.include((row, row), (first, last));
                    stored = stored.saturating_add(last - first + 1);
                }
            }
            _ => {}
        }
    }

    (bounds, stored)
}

fn read_u16(data: &[u8], offset: usize) -> Option<u16> {
    data.get(offset..)?
        .first_chunk::<2>()
        .map(|bytes| u16::from_le_bytes(*bytes))
}

/// The `(type, data)` records of a BIFF stream, ending at a truncated one.
struct BiffRecords<'a>(&'a [u8]);

impl<'a> Iterator for BiffRecords<'a> {
    type Item = (u16, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let kind = read_u16(self.0, 0)?;
        let length = usize::from(read_u16(self.0, 2)?);
        let (data, rest) = self.0.get(4..)?.split_at_checked(length)?;
        self.0 = rest;

        Some((kind, data))
    }
}
