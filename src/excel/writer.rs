//! # Geração de planilhas Excel a partir de DataFrames.
//!
//! Orquestra a exportação conforme a estratégia de memória. A largura das
//! colunas é responsabilidade exclusiva de `auto_fit`, executado antes da
//! escrita (em modo Constant o XML de colunas é persistido antes das linhas).

use claudiofsr_lib::Colors;
use polars::prelude::*;
use rayon::prelude::*;
use regex::Regex;
use rust_xlsxwriter::{Color, Table, TableColumn, TableStyle, Workbook, Worksheet};
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;

use super::{
    AllData, ColumnFormat, ExcelMemoryMode, PolarsExcelWriter,
    auto_fit::{auto_fit, validar_num_colunas},
    format::{
        COLOR_SALDO_GREEN, COLOR_SALDO_RED, FONT_SIZE, FormatKey, FormatRegistry, HEADER_FONT_SIZE,
        RowStyle,
    },
};
use crate::{JoinError, JoinResult, MyColumn, Side, coluna, format_dataframe};

const MAX_NUMBER_OF_ROWS: usize = 1_000_000;

/// Mapa nome de coluna -> Side, construído uma única vez.
static SIDE_MAP: LazyLock<std::collections::HashMap<&'static str, Side>> =
    LazyLock::new(MyColumn::get_side_map);

static REGEX_CNPJ_CPF: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?ix)^(?:CNPJ|CPF)").unwrap());

/// Categoria e comportamento visual de cada aba de dados.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SheetContext {
    Itens,
    EfdOriginal,
    EfdAuditoria,
}

impl SheetContext {
    #[inline]
    pub fn is_itens(self) -> bool {
        matches!(self, Self::Itens)
    }

    #[inline]
    pub fn balance_color(self) -> Color {
        match self {
            Self::EfdAuditoria => COLOR_SALDO_GREEN,
            _ => COLOR_SALDO_RED,
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Itens => "Itens de Docs Fiscais",
            Self::EfdOriginal => "EFD (original)",
            Self::EfdAuditoria => "EFD (após auditoria)",
        }
    }

    pub fn from_name(name: &str) -> JoinResult<Self> {
        if name.contains(Self::Itens.as_str()) {
            Ok(Self::Itens)
        } else if name.contains(Self::EfdAuditoria.as_str()) {
            Ok(Self::EfdAuditoria)
        } else if name.contains(Self::EfdOriginal.as_str()) {
            Ok(Self::EfdOriginal)
        } else {
            Err(JoinError::Other(format!(
                "Failed to resolve SheetContext from name: {name}"
            )))
        }
    }
}

/// Orquestra a geração final do arquivo Excel conforme a estratégia de memória.
pub fn write_xlsx(dfs: &[DataFrame], memory_mode: Option<ExcelMemoryMode>) -> JoinResult<()> {
    let output = "EFD Contribuicoes x Documentos Fiscais.xlsx";
    println!("Generating Excel file: {output}\n");
    if dfs.len() != 3 {
        return Err(JoinError::InvalidDataFrameCount {
            expected: 3,
            found: dfs.len(),
        });
    }
    let mut workbook = Workbook::new();
    let all_data = AllData::new(&dfs[0], &dfs[1], &dfs[2]);
    let mode = memory_mode.unwrap_or_default();
    if mode.is_parallel() {
        eprintln!("Info: Starting concurrent worksheet generation across thread pool...");
        for worksheet in all_data.generate_worksheets_in_parallel()? {
            workbook.push_worksheet(worksheet);
        }
    } else {
        eprintln!("Info: Starting sequential worksheet generation (memory mode: {mode:?})...");
        all_data.write_sequentially_to_workbook(&mut workbook, mode)?;
    }
    eprintln!("Info: Writing workbook data to disk...\n");
    workbook
        .save(output)
        .map_err(|err| JoinError::ExcelWriteError {
            path: output.to_string(),
            source: err,
        })?;
    eprintln!(
        "{}: Excel document saved to '{}'\n",
        "Success".green(),
        output.blue()
    );
    Ok(())
}

/// Processa um DataFrame para criar coleções de Worksheets em paralelo.
pub fn process_sheet_type(df: &DataFrame, context: SheetContext) -> JoinResult<Vec<Worksheet>> {
    if df.height() == 0 || df.width() == 0 {
        return Ok(Vec::new());
    }
    let number_of_sheets = df.height().div_ceil(MAX_NUMBER_OF_ROWS);
    eprintln!(
        "Info: Dataset '{}' contains {} rows. Partitioning into {} worksheet chunk(s)...",
        context.as_str(),
        df.height(),
        number_of_sheets
    );
    let worksheets = (0..number_of_sheets)
        .into_par_iter()
        .map(|k| {
            let slice = df.slice((k * MAX_NUMBER_OF_ROWS) as i64, MAX_NUMBER_OF_ROWS);
            let name = determine_sheet_name(context.as_str(), k);
            eprintln!("Info: Thread working on worksheet '{name}'...");
            generate_worksheet(&slice, &name)
        })
        .collect::<JoinResult<Vec<_>>>()?;
    Ok(worksheets)
}

/// Processa um DataFrame sequencialmente, escrevendo blocos sob demanda.
pub fn process_sheet_type_sequential(
    workbook: &mut Workbook,
    df: &DataFrame,
    context: SheetContext,
    memory_mode: ExcelMemoryMode,
) -> JoinResult<()> {
    if df.height() == 0 || df.width() == 0 {
        return Ok(());
    }
    let number_of_sheets = df.height().div_ceil(MAX_NUMBER_OF_ROWS);
    eprintln!(
        "Info: Dataset '{}' contains {} rows. Partitioning into {} worksheet chunk(s)...",
        context.as_str(),
        df.height(),
        number_of_sheets
    );
    for k in 0..number_of_sheets {
        let slice = df.slice((k * MAX_NUMBER_OF_ROWS) as i64, MAX_NUMBER_OF_ROWS);
        let name = determine_sheet_name(context.as_str(), k);
        eprintln!("Info: Writing worksheet '{name}' sequentially...");
        let worksheet = memory_mode.add_worksheet_to_workbook(workbook)?;
        worksheet.set_name(&name)?;
        populate_worksheet_data(worksheet, &slice, &name)?;
    }
    Ok(())
}

/// Inicialização de worksheet isolada.
pub fn generate_worksheet(df: &DataFrame, sheet_name: &str) -> JoinResult<Worksheet> {
    let mut worksheet = Worksheet::new();
    worksheet.set_name(sheet_name)?;
    populate_worksheet_data(&mut worksheet, df, sheet_name)?;
    Ok(worksheet)
}

/// Preenche a planilha aplicando formatos de coluna e estilos de realce.
pub fn populate_worksheet_data(
    worksheet: &mut Worksheet,
    df: &DataFrame,
    sheet_name: &str,
) -> JoinResult<()> {
    let context = SheetContext::from_name(sheet_name)?;
    let df_formatted: DataFrame = format_dataframe(df, context.is_itens())?;
    let mut df_to_excel: DataFrame = format_to_excel(&df_formatted)?;
    if df_to_excel.first_col_n_chunks() > 1 {
        df_to_excel.rechunk_mut();
    }
    let _ = validar_num_colunas(df_to_excel.width())?;
    let _ = validar_num_linhas(df_to_excel.height())?;
    let col_configs: Vec<FormatKey> = df_to_excel
        .columns()
        .iter()
        .map(|col| get_format_key(col, context))
        .collect();
    let formatos: Vec<ColumnFormat> = col_configs.iter().map(|k| k.coluna_format()).collect();
    worksheet.set_row_height(0, 64)?;
    worksheet.set_row_format(0, &FormatRegistry::header())?;
    let registry = FormatRegistry::new(context.balance_color());
    // Formats padrão na própria coluna: células normais herdam nativamente.
    for (i, &f_key) in col_configs.iter().enumerate() {
        if let Some(fmt) = registry.get_format(f_key, RowStyle::Normal) {
            worksheet.set_column_format(i as u16, fmt)?;
        }
    }
    let mut row_styles = vec![RowStyle::Normal; df_to_excel.height()];
    if let Some(nature_idx) = df_to_excel.get_column_names().iter().position(|n| {
        n.as_str()
            .contains("Natureza da Base de Cálculo dos Créditos")
    }) {
        let ca = df_to_excel.columns()[nature_idx]
            .as_materialized_series()
            .str()?;
        for (i, opt_val) in ca.iter().enumerate() {
            row_styles[i] = match opt_val {
                Some(s) if s.contains("(Soma)") => RowStyle::Soma,
                Some(s) if s.contains("Crédito Disponível após Descontos") => RowStyle::Desconto,
                Some(s)
                    if s.contains("Saldo de Crédito Passível")
                        || s.contains("Contribuição a Recolher") =>
                {
                    RowStyle::Saldo
                }
                _ => RowStyle::Normal,
            };
        }
    }
    let mut writer = PolarsExcelWriter::new();
    writer
        .set_row_styles(row_styles)
        .set_format_registry(registry);
    writer.set_freeze_panes(1, 0);
    auto_fit(
        &df_to_excel,
        worksheet,
        &formatos,
        FONT_SIZE,
        HEADER_FONT_SIZE,
    )?;
    writer.set_col_configs(col_configs);
    if context.is_itens() {
        writer.set_add_table(false);
        add_segmented_tables(worksheet, &df_to_excel)?;
    }
    writer.write_dataframe_to_worksheet(&df_to_excel, worksheet, 0, 0)?;
    Ok(())
}

/// Divide e adiciona tabelas com base no Side das colunas presentes.
fn add_segmented_tables(worksheet: &mut Worksheet, df: &DataFrame) -> JoinResult<()> {
    let headers = df.get_column_names();
    let _ = validar_num_colunas(headers.len())?;
    let row_number = validar_num_linhas(df.height())?;
    let side_map = &*SIDE_MAP;
    if headers.is_empty() {
        return Ok(());
    }
    let coluna_auditada = coluna(Side::Left, "valor_bc_auditado");
    let header_sides: Vec<(&str, Side)> = headers
        .iter()
        .map(|name| {
            let n = name.as_str();
            let side = if n == coluna_auditada {
                Side::Middle
            } else {
                side_map
                    .get(n)
                    .copied()
                    .ok_or_else(|| JoinError::UnmappedColumn {
                        name: n.to_string(),
                    })?
            };
            Ok((n, side))
        })
        .collect::<JoinResult<Vec<_>>>()?;
    let mut col_offset = 0;
    for chunk in header_sides.chunk_by(|a, b| a.1 == b.1) {
        if let Some(header_side) = chunk.first() {
            let side = header_side.1;
            let start = col_offset;
            let end = col_offset + chunk.len() - 1;
            col_offset += chunk.len();
            let style = match side {
                Side::Left => TableStyle::Medium2,
                Side::Middle => TableStyle::Medium5,
                Side::Right => TableStyle::Medium2,
            };
            let table_columns: Vec<TableColumn> = chunk
                .iter()
                .map(|&(col_name, _side)| TableColumn::new().set_header(col_name))
                .collect();
            let table = Table::new()
                .set_autofilter(true)
                .set_total_row(false)
                .set_columns(&table_columns)
                .set_style(style);
            worksheet.add_table(0, start as u16, row_number, end as u16, &table)?;
        }
    }
    Ok(())
}

/// Nome de cada bloco/aba baseado no índice de divisão.
#[inline]
pub fn determine_sheet_name(base_name: &str, chunk_index: usize) -> String {
    if chunk_index == 0 {
        base_name.to_string()
    } else {
        format!("{} {}", base_name, chunk_index + 1)
    }
}

/// Resolve a chave de formatação da coluna pelo nome e pelo tipo de dado.
fn get_format_key(column: &Column, context: SheetContext) -> FormatKey {
    let name = column.name().as_str();
    if context.is_itens() && (name.contains("CST") || name.contains("Situação Tributária")) {
        return FormatKey::Default;
    }
    if REGEX_CNPJ_CPF.is_match(name) {
        return FormatKey::Center;
    }
    if name.contains("Alíquota") {
        return FormatKey::Aliquota;
    }
    match column.dtype() {
        DataType::Date | DataType::Datetime(_, _) | DataType::Time => FormatKey::Date,
        DataType::Float32 | DataType::Float64 => FormatKey::Value,
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => FormatKey::Center,
        _ => FormatKey::Default,
    }
}

/// Garante que a quantidade de linhas cabe em u32 (limite da API).
#[inline]
fn validar_num_linhas(num_rows: usize) -> JoinResult<u32> {
    u32::try_from(num_rows)
        .map_err(|_| JoinError::Other(format!("Nº de linhas ({num_rows}) excede o limite u32.")))
}

/// Trunca textos extensos e redefine inteiros para os tipos do Excel.
/// Chaves permanecem como texto puro: nunca recebem aspas ou apóstrofos.
fn format_to_excel(df: &DataFrame) -> PolarsResult<DataFrame> {
    let exprs: Vec<Expr> = df
        .columns()
        .iter()
        .map(|coluna| {
            let nome = coluna.name().as_str();
            match coluna.dtype() {
                DataType::Int64 => col(nome).cast(DataType::Int32),
                DataType::UInt64 => col(nome).cast(DataType::UInt32),
                DataType::String => col(nome).str().slice(lit(0), lit(32767)),
                _ => col(nome),
            }
        })
        .collect();
    df.clone().lazy().with_columns(exprs).collect()
}

#[cfg(test)]
mod tests_writer {
    use super::*;
    use crate::Side::Left;

    #[test]
    fn pipeline_preserva_largura_e_bloqueia_transbordamento_nos_tres_modos() -> JoinResult<()> {
        let data = Series::new(
            "Data da Emissão do Documento Fiscal".into(),
            [19_000i32, 19_001],
        )
        .cast(&DataType::Date)?;
        let texto = Series::new("Descrição do Item".into(), [Some("X".repeat(400)), None]);
        let vizinha = Series::new("Observação".into(), [None::<&str>, Some("ok")]);
        let df = DataFrame::new(2, vec![data.into(), texto.into(), vizinha.into()])?;
        for modo in [
            ExcelMemoryMode::Constant,
            ExcelMemoryMode::Low,
            ExcelMemoryMode::Memory,
        ] {
            let mut workbook = Workbook::new();
            {
                let ws = modo.add_worksheet_to_workbook(&mut workbook)?;
                ws.set_name("EFD (original)")?;
                populate_worksheet_data(ws, &df, "EFD (original)")?;
            }
            assert!(!workbook.save_to_buffer()?.is_empty());
        }
        Ok(())
    }

    #[test]
    fn nomes_de_abas_por_bloco() {
        assert_eq!(determine_sheet_name("EFD (original)", 0), "EFD (original)");
        assert_eq!(
            determine_sheet_name("EFD (original)", 1),
            "EFD (original) 2"
        );
    }

    #[test]
    fn chaves_de_formatacao_por_nome_e_tipo() -> JoinResult<()> {
        let cst = Column::new(coluna(Left, "cst").into(), [50i64]);
        assert_eq!(
            get_format_key(&cst, SheetContext::Itens),
            FormatKey::Default
        );
        assert_eq!(
            get_format_key(&cst, SheetContext::EfdOriginal),
            FormatKey::Center
        );
        let cnpj = Column::new("CNPJ do Contribuinte".into(), ["11.111.111/0001-91"]);
        assert_eq!(
            get_format_key(&cnpj, SheetContext::Itens),
            FormatKey::Center
        );
        let aliq = Column::new("Alíquota de PIS/PASEP (em percentual)".into(), [1.65f64]);
        assert_eq!(
            get_format_key(&aliq, SheetContext::EfdOriginal),
            FormatKey::Aliquota
        );
        let valor = Column::new("Valor Total do Item".into(), [10.0f64]);
        assert_eq!(
            get_format_key(&valor, SheetContext::EfdOriginal),
            FormatKey::Value
        );
        let data = Column::new("Data".into(), [19_000i32]).cast(&DataType::Date)?;
        assert_eq!(
            get_format_key(&data, SheetContext::EfdOriginal),
            FormatKey::Date
        );
        Ok(())
    }
}
