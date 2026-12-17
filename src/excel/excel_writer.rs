// excel_writer - A Polars extension to serialize dataframes to Excel xlsx files.
//
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// Copyright 2022-2026, John McNamara, jmcnamara@cpan.org
//
// <https://github.com/jmcnamara/polars_excel_writer>
//
// Adaptado para join_with_assignments: escrita row-major com estilos por linha,
// herança nativa de formato de coluna e bloqueio de transbordamento em passagem
// única (overflow_guard). A largura é responsabilidade exclusiva de auto_fit.

use std::borrow::Cow;

use chrono::{DateTime, NaiveDate, NaiveDateTime};
use polars::prelude::*;
use rust_xlsxwriter::worksheet::IntoExcelData;
use rust_xlsxwriter::{Format, Table, TableColumn, Worksheet};

use super::ColumnFormat;
use super::format::{FormatKey, FormatRegistry, RowStyle};
use super::overflow_guard::{FieldKind, OverflowGuard};

pub struct PolarsExcelWriter {
    options: WriterOptions,
}

impl Default for PolarsExcelWriter {
    fn default() -> Self {
        Self::new()
    }
}

impl PolarsExcelWriter {
    pub fn new() -> Self {
        Self {
            options: WriterOptions::default(),
        }
    }

    pub fn set_row_styles(&mut self, row_styles: Vec<RowStyle>) -> &mut Self {
        self.options.row_styles = row_styles;
        self
    }

    pub fn set_col_configs(&mut self, col_configs: Vec<FormatKey>) -> &mut Self {
        self.options.col_configs = col_configs;
        self
    }

    pub fn set_format_registry(&mut self, registry: FormatRegistry) -> &mut Self {
        self.options.registry = Some(registry);
        self
    }

    pub fn set_freeze_panes(&mut self, row: u32, col: u16) -> &mut Self {
        self.options.freeze_cell = (row, col);
        self
    }

    pub fn set_add_table(&mut self, enable: bool) -> &mut Self {
        self.options.add_table = enable;
        self
    }

    pub fn write_dataframe_to_worksheet(
        &mut self,
        df: &DataFrame,
        worksheet: &mut Worksheet,
        row: u32,
        col: u16,
    ) -> PolarsResult<()> {
        let options = self.options.clone();
        Self::write_dataframe_internal(df, worksheet, row, col, &options)
    }

    #[allow(clippy::too_many_lines)]
    fn write_dataframe_internal(
        df: &DataFrame,
        worksheet: &mut Worksheet,
        row_offset: u32,
        col_offset: u16,
        options: &WriterOptions,
    ) -> PolarsResult<()> {
        let mut df: Cow<'_, DataFrame> = Cow::Borrowed(df);
        if df.first_col_n_chunks() > 1 {
            df.to_mut().rechunk_mut();
        }
        let header_offset = u32::from(options.table.has_header_row());
        let num_rows = df.height();
        let columns = df.columns();
        let formatos: Vec<ColumnFormat> = (0..columns.len())
            .map(|i| {
                options
                    .col_configs
                    .get(i)
                    .copied()
                    .unwrap_or(FormatKey::Default)
                    .coluna_format()
            })
            .collect();
        let table_columns: Vec<TableColumn> = columns
            .iter()
            .map(|column| TableColumn::new().set_header(column.name().to_string()))
            .collect();
        let (mut max_row, max_col) = df.shape();
        if !options.table.has_header_row() {
            max_row -= 1;
        }
        if options.table.has_total_row() {
            max_row += 1;
        }
        let mut table = options.table.clone();
        if !table_columns.is_empty() {
            table = table.set_columns(&table_columns);
        }
        // A tabela antecede os dados: exigência do rust_xlsxwriter em modo
        // sequencial (a linha 0 é gravada em disco de forma irreversível).
        if options.add_table && !columns.is_empty() {
            worksheet.add_table(
                row_offset,
                col_offset,
                row_offset + max_row as u32,
                col_offset + max_col as u16 - 1,
                &table,
            )?;
        }
        for row_num in 0..num_rows {
            let row = header_offset + row_offset + row_num as u32;
            let row_style = options
                .row_styles
                .get(row_num)
                .copied()
                .unwrap_or(RowStyle::Normal);
            let mut guard = OverflowGuard::new();
            for (col_idx, column) in columns.iter().enumerate() {
                let col = col_offset + col_idx as u16;
                let any_value = column.as_materialized_series().get(row_num)?;
                // Linhas normais herdam o formato da coluna (arquivo menor);
                // apenas Soma/Saldo/Desconto resolvem formato por célula.
                let format = if row_style != RowStyle::Normal {
                    options.registry.as_ref().and_then(|registry| {
                        let f_key = options
                            .col_configs
                            .get(col_idx)
                            .copied()
                            .unwrap_or(FormatKey::Default);
                        registry.get_format(f_key, row_style)
                    })
                } else {
                    None
                };
                let esquerda_texto = col_idx > 0 && formatos[col_idx - 1] == ColumnFormat::Text;
                if guard.bloquear(esquerda_texto, FieldKind::de(&any_value)) {
                    write_value(worksheet, row, col, " ", format)?;
                    continue;
                }
                match any_value {
                    AnyValue::Int8(v) => write_value(worksheet, row, col, v, format)?,
                    AnyValue::Int16(v) => write_value(worksheet, row, col, v, format)?,
                    AnyValue::Int32(v) => write_value(worksheet, row, col, v, format)?,
                    AnyValue::Int64(v) => write_value(worksheet, row, col, v, format)?,
                    AnyValue::UInt8(v) => write_value(worksheet, row, col, v, format)?,
                    AnyValue::UInt16(v) => write_value(worksheet, row, col, v, format)?,
                    AnyValue::UInt32(v) => write_value(worksheet, row, col, v, format)?,
                    AnyValue::UInt64(v) => write_value(worksheet, row, col, v, format)?,
                    AnyValue::Float32(v) => write_value(worksheet, row, col, v, format)?,
                    AnyValue::Float64(v) => write_value(worksheet, row, col, v, format)?,
                    // Chaves e textos são gravados puros: sem aspas ou apóstrofos.
                    AnyValue::String(v) => write_value(worksheet, row, col, v, format)?,
                    AnyValue::StringOwned(v) => {
                        write_value(worksheet, row, col, v.as_str(), format)?
                    }
                    AnyValue::Datetime(v, time_units, _) => {
                        let v = match time_units {
                            TimeUnit::Nanoseconds => timestamp_ns_to_datetime(v),
                            TimeUnit::Microseconds => timestamp_us_to_datetime(v),
                            TimeUnit::Milliseconds => timestamp_ms_to_datetime(v),
                        };
                        write_value(worksheet, row, col, &v, format)?
                    }
                    AnyValue::Date(v) => {
                        write_value(worksheet, row, col, &date32_to_date(v), format)?
                    }
                    AnyValue::Time(v) => {
                        write_value(worksheet, row, col, &time64ns_to_time(v), format)?
                    }
                    AnyValue::Boolean(v) => write_value(worksheet, row, col, v, format)?,
                    AnyValue::Null => {
                        if format.is_some() {
                            write_value(worksheet, row, col, "", format)?;
                        }
                    }
                    _ => polars_bail!(
                        ComputeError:
                        "Polars AnyValue data type '{}' is not supported by Excel",
                        any_value.dtype()
                    ),
                }
            }
        }
        worksheet.set_freeze_panes(options.freeze_cell.0, options.freeze_cell.1)?;
        Ok(())
    }
}

fn write_value(
    worksheet: &mut Worksheet,
    row: u32,
    col: u16,
    value: impl IntoExcelData,
    format: Option<&Format>,
) -> PolarsResult<()> {
    match format {
        Some(format) => worksheet.write_with_format(row, col, value, format)?,
        None => worksheet.write(row, col, value)?,
    };
    Ok(())
}

#[derive(Clone)]
struct WriterOptions {
    table: Table,
    add_table: bool,
    freeze_cell: (u32, u16),
    row_styles: Vec<RowStyle>,
    col_configs: Vec<FormatKey>,
    registry: Option<FormatRegistry>,
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            table: Table::new(),
            add_table: true,
            freeze_cell: (0, 0),
            row_styles: Vec::new(),
            col_configs: Vec::new(),
            registry: None,
        }
    }
}

/// Converte Date32 (dias desde 1970-01-01) em `chrono::NaiveDate`.
#[inline]
fn date32_to_date(days: i32) -> NaiveDate {
    NaiveDate::from_epoch_days(days).unwrap_or_default()
}

/// Converte Time64 (ns desde a meia-noite) em `chrono::NaiveTime`,
/// normalizando valores negativos ou overflow no ciclo de 24 horas.
#[inline]
fn time64ns_to_time(nanos: i64) -> chrono::NaiveTime {
    const NANOS_PER_DAY: i64 = 24 * 60 * 60 * 1_000_000_000;
    let normalized = nanos.rem_euclid(NANOS_PER_DAY);
    let seconds = (normalized / 1_000_000_000) as u32;
    let nanoseconds = (normalized % 1_000_000_000) as u32;
    chrono::NaiveTime::from_num_seconds_from_midnight_opt(seconds, nanoseconds).unwrap_or_default()
}

#[inline]
fn timestamp_ns_to_datetime(ns: i64) -> NaiveDateTime {
    let seconds = ns.div_euclid(1_000_000_000);
    let nanoseconds = ns.rem_euclid(1_000_000_000) as u32;
    DateTime::from_timestamp(seconds, nanoseconds)
        .map(|dt| dt.naive_utc())
        .unwrap_or_default()
}

#[inline]
fn timestamp_us_to_datetime(us: i64) -> NaiveDateTime {
    let seconds = us.div_euclid(1_000_000);
    let nanoseconds = (us.rem_euclid(1_000_000) * 1_000) as u32;
    DateTime::from_timestamp(seconds, nanoseconds)
        .map(|dt| dt.naive_utc())
        .unwrap_or_default()
}

#[inline]
fn timestamp_ms_to_datetime(ms: i64) -> NaiveDateTime {
    let seconds = ms.div_euclid(1_000);
    let nanoseconds = (ms.rem_euclid(1_000) * 1_000_000) as u32;
    DateTime::from_timestamp(seconds, nanoseconds)
        .map(|dt| dt.naive_utc())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests_excel_writer {
    use super::*;
    use crate::excel::ExcelMemoryMode;

    #[test]
    fn modos_de_memoria_gravam_texto_data_e_nulos() -> PolarsResult<()> {
        let data = Series::new("Data".into(), [19_000i32]).cast(&DataType::Date)?;
        let texto = Series::new("Texto".into(), [Some("chave fictícia")]);
        let vazio = Series::new("Vazio".into(), [None::<&str>]);
        let df = DataFrame::new(1, vec![data.into(), texto.into(), vazio.into()])?;
        let mut writer = PolarsExcelWriter::new();
        writer.set_freeze_panes(1, 0);
        for modo in [
            ExcelMemoryMode::Constant,
            ExcelMemoryMode::Low,
            ExcelMemoryMode::Memory,
        ] {
            let mut workbook = rust_xlsxwriter::Workbook::new();
            {
                let ws = modo
                    .add_worksheet_to_workbook(&mut workbook)
                    .expect("modo válido");
                writer.write_dataframe_to_worksheet(&df, ws, 0, 0)?;
            }
            assert!(!workbook.save_to_buffer().expect("buffer").is_empty());
        }
        Ok(())
    }
}
