//! # Excel Worksheet Generation Module
//!
//! Este módulo lida com a exportação de DataFrames estruturados para arquivos Excel formatados,
//! oferecendo estratégias de processamento flexíveis de acordo com a memória do sistema.

use clap::ValueEnum;
use claudiofsr_lib::Colors;
use polars::prelude::*;
use rayon::prelude::*;
use regex::Regex;
use rust_xlsxwriter::{Color, Table, TableColumn, TableStyle, Workbook, Worksheet};
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;

use crate::{
    JoinError, JoinResult, MyColumn, PolarsExcelWriter, Side,
    all_data::AllData,
    coluna,
    format::{
        COLOR_SALDO_GREEN, COLOR_SALDO_RED, FONT_SIZE, FormatKey, FormatRegistry, HEADER_FONT_SIZE,
        RowStyle,
    },
    format_dataframe,
};

const MAX_NUMBER_OF_ROWS: usize = 1_000_000;
/// Largura mínima e máxima de coluna, em unidades do Excel (largura do dígito "0" da fonte padrão).
const WIDTH_MIN: f64 = 10.0;
const WIDTH_MAX: f64 = 150.0;
/// Tamanho da fonte padrão do Excel (Calibri 11): referência da unidade de largura.
const FONTE_PADRAO: f64 = 11.0;
/// Largura, em pixels, do dígito "0" da fonte padrão do Excel (Calibri 11, 96 dpi): base da unidade de largura.
const PIXELS_DO_DIGITO_PADRAO: f64 = 6.8;
/// Folga somada à largura calculada (bordas da célula e botão de filtro do cabeçalho).
const MARGEM: f64 = 3.0;

static REGEX_CNPJ_CPF: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?ix)^(:?CNPJ|CPF)").unwrap());

/// Estratégias de consumo de memória para a geração do documento Excel.
#[derive(Default, ValueEnum, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExcelMemoryMode {
    /// Perfil de memória constante que grava progressivamente os dados em disco.
    ConstantMemory,

    /// Perfil de baixa memória com uso de strings compartilhadas.
    #[default]
    LowMemory,

    /// Processa todo o Workbook em memória através de execução paralela do Rayon.
    InMemory,
}

/// Define a categoria e o comportamento visual de cada aba de dados.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SheetContext {
    /// Associated with item-level fiscal documents, applying layout shifts for CST identifiers.
    Itens,

    /// Represents the baseline, unaltered EFD data.
    EfdOriginal,

    /// Corresponds to post-audit analysis sheets, changing balance row colors to green.
    EfdAuditoria,
}

impl SheetContext {
    /// Determines whether this context corresponds to the "Itens de Docs Fiscais" scope.
    #[inline]
    pub fn is_itens(self) -> bool {
        matches!(self, Self::Itens)
    }

    /// Resolves the specific color used for background balance highlights.
    #[inline]
    pub fn balance_color(self) -> Color {
        match self {
            Self::EfdAuditoria => COLOR_SALDO_GREEN,
            _ => COLOR_SALDO_RED,
        }
    }

    /// Returns the static, unquoted string representation of this context.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Itens => "Itens de Docs Fiscais",
            Self::EfdOriginal => "EFD (original)",
            Self::EfdAuditoria => "EFD (após auditoria)",
        }
    }

    /// Resolves the context from a raw worksheet name.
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

/// Orquestra a geração final do arquivo Excel, distribuindo conforme a estratégia de memória.
pub fn write_xlsx(dfs: &[DataFrame], memory_mode: Option<ExcelMemoryMode>) -> JoinResult<()> {
    let output = "EFD Contribuicoes x Documentos Fiscais.xlsx";
    println!("Generating Excel file: {output}\n");

    // Validação estrita para evitar pânico de índice fora dos limites
    if dfs.len() != 3 {
        return Err(JoinError::InvalidDataFrameCount {
            expected: 3,
            found: dfs.len(),
        });
    }

    let mut workbook = Workbook::new();
    let all_data = AllData::new(&dfs[0], &dfs[1], &dfs[2]);

    match memory_mode.unwrap_or_default() {
        ExcelMemoryMode::InMemory => {
            eprintln!("Info: Starting concurrent worksheet generation across thread pool...");

            all_data
                .generate_worksheets_in_parallel()?
                .into_iter()
                .for_each(|worksheet| {
                    workbook.push_worksheet(worksheet);
                });
        }
        mode => {
            eprintln!(
                "Info: Starting sequential worksheet generation (memory mode: {:?})...",
                mode
            );

            all_data.write_sequentially_to_workbook(&mut workbook, mode)?;
        }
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

/// Processa um DataFrame de origem para criar coleções de Worksheets em paralelo.
pub fn process_sheet_type(df: &DataFrame, context: SheetContext) -> JoinResult<Vec<Worksheet>> {
    // df.is_empty()
    if df.height() == 0 || df.width() == 0 {
        return Ok(Vec::new());
    }

    let number_of_rows = df.height();
    let number_of_sheets = number_of_rows.div_ceil(MAX_NUMBER_OF_ROWS);
    let base_name = context.as_str();

    eprintln!(
        "Info: Dataset '{}' contains {} rows. Partitioning into {} worksheet chunk(s)...",
        base_name, number_of_rows, number_of_sheets
    );

    let worksheets = (0..number_of_sheets)
        .into_par_iter()
        .map(|k| {
            let offset = (k * MAX_NUMBER_OF_ROWS) as i64;
            let slice = df.slice(offset, MAX_NUMBER_OF_ROWS);
            let name = determine_sheet_name(context.as_str(), k);
            // Log informativo de execução paralela
            eprintln!("Info: Thread working on worksheet '{}'...", name);
            generate_worksheet(&slice, &name)
        })
        .collect::<JoinResult<Vec<_>>>()?;

    Ok(worksheets)
}

/// Processa um DataFrame sequencialmente, escrevendo blocos de dados em disco sob demanda.
pub fn process_sheet_type_sequential(
    workbook: &mut Workbook,
    df: &DataFrame,
    context: SheetContext,
    memory_mode: ExcelMemoryMode,
) -> JoinResult<()> {
    // df.is_empty()
    if df.height() == 0 || df.width() == 0 {
        return Ok(());
    }

    let number_of_rows = df.height();
    let number_of_sheets = number_of_rows.div_ceil(MAX_NUMBER_OF_ROWS);
    let base_name = context.as_str();

    eprintln!(
        "Info: Dataset '{}' contains {} rows. Partitioning into {} worksheet chunk(s)...",
        base_name, number_of_rows, number_of_sheets
    );

    for k in 0..number_of_sheets {
        let offset = (k * MAX_NUMBER_OF_ROWS) as i64;
        let slice = df.slice(offset, MAX_NUMBER_OF_ROWS);
        let name = determine_sheet_name(context.as_str(), k);

        // Log informativo de execução sequencial
        eprintln!("Info: Writing worksheet '{}' sequentially...", name);

        let worksheet = match memory_mode {
            ExcelMemoryMode::ConstantMemory => workbook.add_worksheet_with_constant_memory()?,
            ExcelMemoryMode::LowMemory => workbook.add_worksheet_with_low_memory()?,
            ExcelMemoryMode::InMemory => workbook.add_worksheet(),
        };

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

/// Preenche a planilha de destino aplicando regras de formatação de colunas e estilos de realce.
pub fn populate_worksheet_data(
    worksheet: &mut Worksheet,
    df: &DataFrame,
    sheet_name: &str,
) -> JoinResult<()> {
    let context = SheetContext::from_name(sheet_name)?;
    let df_formatted: DataFrame = format_dataframe(df, context.is_itens())?;
    let df_to_excel: DataFrame = format_to_excel(&df_formatted)?;

    let headers = df_to_excel.get_column_names();
    let col_configs: Vec<FormatKey> = headers
        .iter()
        .map(|&name| get_format_key(name, context))
        .collect();

    worksheet.set_row_height(0, 64)?;
    worksheet.set_row_format(0, &FormatRegistry::header())?;

    let registry = FormatRegistry::new(context.balance_color());

    // 1. Pré-definir os formatos padrão na própria coluna (Otimização de herança de formato)
    for (i, &f_key) in col_configs.iter().enumerate() {
        if let Some(fmt) = registry.get_format(f_key, RowStyle::Normal) {
            worksheet.set_column_format(i as u16, fmt)?;
        }
    }

    // 2. Pré-calcular os estilos de realce de linha em tempo real
    let mut row_styles = vec![RowStyle::Normal; df_to_excel.height()];
    if let Some(nature_idx) = df_to_excel.get_column_names().iter().position(|n| {
        n.as_str()
            .contains("Natureza da Base de Cálculo dos Créditos")
    }) {
        let ca = df_to_excel.columns()[nature_idx]
            .as_materialized_series()
            .str()?;
        for (i, opt_val) in ca.iter().enumerate() {
            let style = match opt_val {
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
            row_styles[i] = style;
        }
    }

    // 3. Configura o escritor sequencial row-major integrado com as referências de estilo
    let mut writer = PolarsExcelWriter::new();
    writer
        .set_col_configs(col_configs)
        .set_row_styles(row_styles)
        .set_format_registry(registry);

    writer.set_freeze_panes(1, 0);

    // O auto-fit em paralelo é seguro para todos os modos antes de persistir os dados no disco
    auto_fit(&df_to_excel, worksheet, context)?;

    // MODIFICAÇÃO: Se for a aba de Itens, desativa a tabela única e adiciona os blocos segmentados
    if context == SheetContext::Itens {
        writer.set_add_table(false);
        add_segmented_tables(worksheet, &df_to_excel)?;
    }

    // 4. Executa a gravação de passo único para dados e estilos simultaneamente
    writer.write_dataframe_to_worksheet(&df_to_excel, worksheet, 0, 0)?;

    Ok(())
}

/// Divide e adiciona dinamicamente tabelas baseando-se no Side das colunas presentes no DataFrame.
fn add_segmented_tables(worksheet: &mut Worksheet, df: &DataFrame) -> JoinResult<()> {
    let headers = df.get_column_names();
    let row_number = df.height() as u32;
    let side_map = MyColumn::get_side_map();

    if headers.is_empty() {
        return Ok(());
    }

    // Recupera o nome canônico centralizado em columns.rs para evitar hardcoding
    let coluna_auditada = coluna(Side::Left, "valor_bc_auditado");

    // MAPEAMENTO SIMPLES E SEGURO: Mapeia as colunas em referências temporárias nativas.
    // O operador "?" garante a interrupção limpa do programa em caso de colunas não mapeadas.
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

    // Agrupa as colunas contíguas de mesmo Side de forma puramente funcional
    for chunk in header_sides.chunk_by(|a, b| a.1 == b.1) {
        // Desembrulho idiomático e estaticamente seguro livre de pânicos
        if let Some(header_side) = chunk.first() {
            let side = header_side.1;
            let start = col_offset;
            let end = col_offset + chunk.len() - 1;
            col_offset += chunk.len(); // Incrementa o cursor com base no tamanho do bloco real

            let style = match side {
                Side::Left => TableStyle::Medium2,   // Azul
                Side::Middle => TableStyle::Medium5, // Cinza
                Side::Right => TableStyle::Medium2,  // Azul
            };

            // Geração das definições de colunas da tabela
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

/// Define o nome de cada bloco/aba baseado em um índice de divisão.
#[inline]
pub fn determine_sheet_name(base_name: &str, chunk_index: usize) -> String {
    if chunk_index == 0 {
        base_name.to_string()
    } else {
        format!("{} {}", base_name, chunk_index + 1)
    }
}

/// Resolve a chave de formatação correspondente ao cabeçalho.
fn get_format_key(name: &str, context: SheetContext) -> FormatKey {
    if context.is_itens() && (name.contains("CST") || name.contains("Situação Tributária")) {
        return FormatKey::Default;
    }

    // Center alignment rules
    if REGEX_CNPJ_CPF.is_match(name)
        || name.contains("Código")
        || name.contains("Registro")
        || name.contains("Chave do Documento")
        || name.contains("Chave da Nota Fiscal Eletrônica")
        || name.contains("Ano do Período de Apuração")
        || name.contains("Trimestre do Período de Apuração")
    {
        return FormatKey::Center;
    }

    // Numeric formatting rules for monetary values
    if name.contains("Valor")
        || name.contains("ICMS")
        || name.contains("ISS")
        || name.contains("Crédito vinculado à Receita Bruta Não Cumulativa")
        || name.contains("Crédito vinculado à Receita Bruta Cumulativa")
        || name.contains("Crédito vinculado à Receita Bruta Total")
    {
        return FormatKey::Value;
    }

    // Rate representation formatting rules
    if name.contains("PIS: Alíquota ad valorem")
        || name.contains("COFINS: Alíquota ad valorem")
        || name.contains("Alíquota de PIS/PASEP")
        || name.contains("Alíquota de COFINS")
    {
        return FormatKey::Aliquota;
    }

    // Standard date parsing patterns
    if name.contains("Data da Emissão")
        || name.contains("Data da Entrada")
        || name.contains("Período de Apuração")
        || name.contains("Dia da Emissão")
    {
        return FormatKey::Date;
    }

    FormatKey::Default
}

/// Largura de exibição de um caractere, em múltiplos da largura do dígito "0" (aproximação da fonte Calibri).
fn largura_do_caractere(c: char) -> f64 {
    match c {
        ' ' => 0.45,
        '.' | ',' | ':' | ';' | '!' | '|' | '\'' | 'i' | 'j' | 'l' | 'I' => 0.5,
        '(' | ')' | '[' | ']' | '-' | '/' | 'f' | 'r' | 't' => 0.6,
        'w' => 1.1,
        'm' => 1.5,
        'M' | 'W' => 1.45,
        // Ideogramas e caracteres de largura total ocupam duas células.
        c if (c as u32) >= 0x2E80 => 2.0,
        c if c.is_uppercase() => 1.15,
        _ => 1.0,
    }
}

/// Largura de exibição do texto: a da sua linha mais larga (as demais quebram com a célula).
fn largura_do_texto(texto: &str) -> f64 {
    texto
        .lines()
        .map(|linha| linha.chars().map(largura_do_caractere).sum::<f64>())
        .fold(0.0, f64::max)
}

/// Quantidade de dígitos da parte inteira de um número.
fn digitos_da_parte_inteira(valor: f64) -> usize {
    let inteiro = valor.abs().trunc();
    if inteiro < 1.0 {
        1
    } else {
        inteiro.log10().floor() as usize + 1
    }
}

/// Largura de exibição de um número ponto flutuante conforme o formato de célula da coluna:
/// `#,##0.00` (valores), `0.0000` (alíquotas) ou, sem formato, a representação padrão.
fn largura_do_numero(valor: f64, chave: FormatKey) -> f64 {
    let sinal = if valor < 0.0 { 0.6 } else { 0.0 };
    let digitos = digitos_da_parte_inteira(valor);

    match chave {
        // Dígitos, separadores de milhar, vírgula decimal e duas casas decimais.
        FormatKey::Value => sinal + digitos as f64 + ((digitos - 1) / 3) as f64 * 0.5 + 0.5 + 2.0,
        // Dígitos, vírgula decimal e quatro casas decimais.
        FormatKey::Aliquota => sinal + digitos as f64 + 0.5 + 4.0,
        _ => largura_do_texto(&valor.to_string()),
    }
}

/// Largura de exibição de uma célula (valores nulos não ocupam espaço).
fn largura_da_celula(valor: &AnyValue, chave: FormatKey) -> f64 {
    match valor {
        AnyValue::Null => 0.0,
        AnyValue::String(s) => largura_do_texto(s),
        AnyValue::StringOwned(s) => largura_do_texto(s),
        AnyValue::Float64(v) => largura_do_numero(*v, chave),
        AnyValue::Float32(v) => largura_do_numero(f64::from(*v), chave),
        // dd/mm/aaaa
        AnyValue::Date(_) => 10.0,
        outro => largura_do_texto(&outro.to_string()),
    }
}

/// Escala de largura de uma fonte em relação à fonte padrão do Excel.
///
/// O Excel desenha cada dígito com um número inteiro de pixels. Na fonte 14, o dígito ocupa 9 pixels
/// (e não 8,9), e a diferença se acumula nas chaves de 44 dígitos.
fn escala_da_fonte(tamanho: f64) -> f64 {
    (PIXELS_DO_DIGITO_PADRAO * tamanho / FONTE_PADRAO).round() / PIXELS_DO_DIGITO_PADRAO
}

/// Largura da coluna (unidades do Excel) para os dados e o cabeçalho.
///
/// * Dados: a maior largura de exibição, na fonte dos dados (`FONT_SIZE`).
/// * Cabeçalho: quebra em até 4 linhas, mas nunca abaixo da sua palavra mais larga (`HEADER_FONT_SIZE`).
/// * Soma a `MARGEM` (bordas e botão de filtro), arredonda para cima (o Excel usa pixels inteiros)
///   e limita entre `WIDTH_MIN` e `WIDTH_MAX`.
fn largura_da_coluna(series: &Series, chave: FormatKey) -> f64 {
    let escala_dos_dados = escala_da_fonte(FONT_SIZE);
    let escala_do_cabecalho = escala_da_fonte(HEADER_FONT_SIZE);
    let limite_dos_dados = WIDTH_MAX / escala_dos_dados;

    let nome = series.name().as_str();
    let palavra_mais_larga = nome
        .split_whitespace()
        .map(largura_do_texto)
        .fold(0.0, f64::max);
    let cabecalho = palavra_mais_larga.max(largura_do_texto(nome) / 4.0) * escala_do_cabecalho;

    let mut dados = 0.0_f64;
    for valor in series.iter() {
        dados = dados.max(largura_da_celula(&valor, chave));
        if dados >= limite_dos_dados {
            break; // Já atingiu o limite: não é preciso medir o restante.
        }
    }

    ((dados * escala_dos_dados).max(cabecalho) + MARGEM)
        .ceil()
        .clamp(WIDTH_MIN, WIDTH_MAX)
}

/// Ajusta a largura de cada coluna ao seu conteúdo (cálculo em paralelo, uma coluna por tarefa).
fn auto_fit(df: &DataFrame, worksheet: &mut Worksheet, context: SheetContext) -> JoinResult<()> {
    let chaves: Vec<FormatKey> = df
        .get_column_names()
        .iter()
        .map(|nome| get_format_key(nome.as_str(), context))
        .collect();

    let larguras: Vec<f64> = df
        .columns()
        .par_iter()
        .zip(chaves.par_iter())
        .map(|(coluna, &chave)| largura_da_coluna(coluna.as_materialized_series(), chave))
        .collect();

    for (i, largura) in larguras.into_iter().enumerate() {
        worksheet.set_column_width(i as u16, largura)?;
    }
    Ok(())
}

/// Trunca dados extensos de texto e redefine os tipos de inteiro mapeados para o Excel.
fn format_to_excel(df: &DataFrame) -> PolarsResult<DataFrame> {
    let exprs: Vec<Expr> = df
        .get_column_names()
        .iter()
        .map(|name| {
            let name_str = name.as_str();
            let dtype = df
                .column(name_str)
                .expect("Target column should exist")
                .dtype();

            match dtype {
                DataType::Int64 => col(name_str).cast(DataType::Int32),
                DataType::UInt64 => col(name_str).cast(DataType::UInt32),
                // Safe truncation mapping for Excel character limitations
                DataType::String => col(name_str).str().slice(lit(0), lit(32767)),
                _ => col(name_str),
            }
        })
        .collect();

    df.clone().lazy().with_columns(exprs).collect()
}

/// Run tests with:
/// cargo test -- --show-output tests_auto_fit
#[cfg(test)]
mod tests_auto_fit {
    use super::*;

    fn aproximadamente(obtido: f64, esperado: f64) -> bool {
        (obtido - esperado).abs() < 1e-9
    }

    #[test]
    fn caracteres_estreitos_e_largos_ocupam_larguras_diferentes() {
        assert!(largura_do_texto("illi") < largura_do_texto("aaaa"));
        assert!(largura_do_texto("aaaa") < largura_do_texto("MMMM"));
    }

    #[test]
    fn texto_multilinha_usa_a_linha_mais_larga() {
        assert!(aproximadamente(largura_do_texto("ab\nabcdeg"), 6.0));
        assert!(aproximadamente(largura_do_texto(""), 0.0));
    }

    #[test]
    fn numeros_seguem_o_formato_da_celula() {
        // 7 dígitos + 2 separadores de milhar (0,5) + vírgula (0,5) + 2 decimais.
        assert!(aproximadamente(
            largura_do_numero(1_234_567.89, FormatKey::Value),
            10.5
        ));
        // Sinal (0,6) + 1 dígito + vírgula (0,5) + 2 decimais.
        assert!(aproximadamente(
            largura_do_numero(-0.5, FormatKey::Value),
            4.1
        ));
        // 1 dígito + vírgula (0,5) + 4 decimais.
        assert!(aproximadamente(
            largura_do_numero(1.65, FormatKey::Aliquota),
            5.5
        ));
    }

    #[test]
    fn coluna_de_texto_longo_e_mais_larga_que_a_de_texto_curto() {
        let rotulo = "Saldo de Crédito Passível de Desconto ou Ressarcimento (PIS/PASEP)";
        let curta = Series::new("Natureza".into(), ["Soma", "Saldo"]);
        let longa = Series::new("Natureza".into(), ["Soma", rotulo]);

        let largura_curta = largura_da_coluna(&curta, FormatKey::Default);
        let largura_longa = largura_da_coluna(&longa, FormatKey::Default);

        assert!(largura_longa > largura_curta);
        // O rótulo cabe por inteiro: largura de exibição (fonte dos dados) e margem.
        assert!(largura_longa >= largura_do_texto(rotulo) * FONT_SIZE / FONTE_PADRAO);
    }

    #[test]
    fn coluna_de_valores_cresce_com_a_ordem_de_grandeza() {
        let pequenos = Series::new("Valor".into(), [1.0, 2.0]);
        let grandes = Series::new("Valor".into(), [1.0, 123_456_789.0]);

        assert!(
            largura_da_coluna(&grandes, FormatKey::Value)
                > largura_da_coluna(&pequenos, FormatKey::Value)
        );
    }

    #[test]
    fn largura_respeita_os_limites_minimo_e_maximo() {
        let vazia = Series::new("Código".into(), [None::<&str>, None]);
        let enorme = Series::new("Texto".into(), vec!["x".repeat(1000)]);

        let largura_vazia = largura_da_coluna(&vazia, FormatKey::Default);
        assert!((WIDTH_MIN..WIDTH_MIN + 2.0).contains(&largura_vazia));
        assert!(aproximadamente(
            largura_da_coluna(&enorme, FormatKey::Default),
            WIDTH_MAX
        ));
    }

    #[test]
    /// Chave de acesso de 44 dígitos (fictícia): 44 x 9/7 + margem = 59,57, arredondado para 60.
    ///
    /// cargo test -- --show-output chave_de_44_digitos
    fn chave_de_44_digitos_ocupa_o_pixel_inteiro_de_cada_digito() {
        let chave = "12345678901234567890123456789012345678901234";
        let serie = Series::new("Chave".into(), [chave]);
        let largura = largura_da_coluna(&serie, FormatKey::Default);

        println!("chave: {chave}");
        println!("serie: {serie}");
        println!("largura: {largura}");

        assert!(aproximadamente(largura, 62.0));
    }

    #[test]
    fn cabecalho_nunca_fica_abaixo_da_palavra_mais_larga() {
        let palavra = "Palavra_Muito_Longa_Do_Cabecalho";
        let serie = Series::new(palavra.into(), [None::<&str>]);

        assert!(largura_da_coluna(&serie, FormatKey::Default) > palavra.len() as f64);
    }
}
