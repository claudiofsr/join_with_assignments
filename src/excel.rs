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

/// Larguras de exibição (fonte padrão) dos tipos temporais: `dd/mm/aaaa`, `hh:mm:ss` e
/// `aaaa-mm-dd hh:mm:ss`. Fonte única para a medição por célula e o caminho rápido por coluna.
const LARGURA_DATE: f64 = 10.0;
const LARGURA_TIME: f64 = 8.0;
const LARGURA_DATETIME: f64 = 19.0;
/// Número máximo de colunas admitidas pelo Excel (o índice u16 deve caber nesse limite).
const COLUNAS_MAX_EXCEL: usize = 16_384;

/// Mapa nome de coluna -> Side, construído uma única vez (antes: uma vez por aba).
static SIDE_MAP: LazyLock<std::collections::HashMap<&'static str, Side>> =
    LazyLock::new(MyColumn::get_side_map);

static REGEX_CNPJ_CPF: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?ix)^(?:CNPJ|CPF)").unwrap());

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
        .set_row_styles(row_styles)
        .set_format_registry(registry);

    writer.set_freeze_panes(1, 0);

    // O auto-fit em paralelo é seguro para todos os modos antes de persistir os dados no disco
    MEDIDOR.auto_fit(&df_to_excel, worksheet, &col_configs)?;
    writer.set_col_configs(col_configs);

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
    let side_map = &*SIDE_MAP;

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

/// Regras de classificação do cabeçalho, avaliadas em ordem: a primeira que casa vence.
///
/// Tabela única (Deep DRY) na ordem histórica: Center, Value, Aliquota e Date.
const REGRAS_DE_FORMATO: &[(&str, FormatKey)] = &[
    ("Código", FormatKey::Center),
    ("Registro", FormatKey::Center),
    ("Chave do Documento", FormatKey::Center),
    ("Chave da Nota Fiscal Eletrônica", FormatKey::Center),
    ("Ano do Período de Apuração", FormatKey::Center),
    ("Trimestre do Período de Apuração", FormatKey::Center),
    ("Valor", FormatKey::Value),
    ("ICMS", FormatKey::Value),
    ("ISS", FormatKey::Value),
    (
        "Crédito vinculado à Receita Bruta Não Cumulativa",
        FormatKey::Value,
    ),
    (
        "Crédito vinculado à Receita Bruta Cumulativa",
        FormatKey::Value,
    ),
    ("Crédito vinculado à Receita Bruta Total", FormatKey::Value),
    ("PIS: Alíquota ad valorem", FormatKey::Aliquota),
    ("COFINS: Alíquota ad valorem", FormatKey::Aliquota),
    ("Alíquota de PIS/PASEP", FormatKey::Aliquota),
    ("Alíquota de COFINS", FormatKey::Aliquota),
    ("Data da Emissão", FormatKey::Date),
    ("Data da Entrada", FormatKey::Date),
    ("Período de Apuração", FormatKey::Date),
    ("Dia da Emissão", FormatKey::Date),
];

/// Resolve a chave de formatação correspondente ao cabeçalho.
fn get_format_key(name: &str, context: SheetContext) -> FormatKey {
    if context.is_itens() && (name.contains("CST") || name.contains("Situação Tributária")) {
        return FormatKey::Default;
    }
    if REGEX_CNPJ_CPF.is_match(name) {
        return FormatKey::Center;
    }
    REGRAS_DE_FORMATO
        .iter()
        .find(|(padrao, _)| name.contains(padrao))
        .map_or(FormatKey::Default, |(_, chave)| *chave)
}

/// Medidor de larguras de coluna, em unidades do Excel (largura do dígito "0" da fonte padrão).
///
/// * Os métodos de medição são **puros**: dependem apenas dos argumentos e da configuração
///   imutável, resolvida uma única vez em [`Medidor::new`] (não por coluna).
/// * [`Medidor::auto_fit`] é a única fronteira com efeito colateral: escreve na planilha.
#[derive(Debug, Clone, Copy)]
struct Medidor {
    escala_dos_dados: f64,
    escala_do_cabecalho: f64,
    limite_dos_dados: f64,
}

/// Medidor único do processo: a configuração deriva apenas de constantes de compilação.
static MEDIDOR: LazyLock<Medidor> = LazyLock::new(Medidor::new);

impl Medidor {
    /// Espaçamento entre caracteres visíveis (tracking), em unidades do dígito "0".
    const TRACKING: f64 = 0.05;
    /// Linhas em que o cabeçalho pode quebrar (ver `set_row_height(0, 64)`).
    const LINHAS_DO_CABECALHO: f64 = 4.0;

    /// Resolve as escalas de fonte uma única vez por medidor.
    fn new() -> Self {
        let escala_dos_dados = Self::escala_da_fonte(FONT_SIZE);
        Self {
            escala_dos_dados,
            escala_do_cabecalho: Self::escala_da_fonte(HEADER_FONT_SIZE),
            limite_dos_dados: WIDTH_MAX / escala_dos_dados,
        }
    }

    /// Escala de uma fonte em relação à fonte padrão do Excel.
    ///
    /// O Excel desenha cada dígito com um número inteiro de pixels: na fonte 14 o dígito
    /// ocupa 9 pixels (e não 8,9), diferença que se acumula nas chaves de 44 dígitos.
    fn escala_da_fonte(tamanho: f64) -> f64 {
        (PIXELS_DO_DIGITO_PADRAO * tamanho / FONTE_PADRAO).round() / PIXELS_DO_DIGITO_PADRAO
    }

    /// Largura de um caractere, em múltiplos do dígito "0" (aproximação da fonte Calibri).
    fn caractere(&self, c: char) -> f64 {
        match c {
            ' ' => 0.45,
            '.' | ',' | ':' | ';' | '!' | '|' | '\'' | 'i' | 'j' | 'l' | 'I' => 0.5,
            '(' | ')' | '[' | ']' | '-' | '/' | 'f' | 'r' | 't' => 0.6,
            'w' => 1.1,
            'm' => 1.5,
            'M' | 'W' => 1.45,
            // Acentos combinantes (NFD) e caracteres de largura zero não ocupam espaço.
            c if ('\u{0300}'..='\u{036F}').contains(&c) => 0.0,
            '\u{200B}'..='\u{200D}' | '\u{FEFF}' => 0.0,
            // Ideogramas e caracteres de largura total ocupam duas células.
            c if (c as u32) >= 0x2E80 => 2.0,
            c if c.is_uppercase() => 1.15,
            _ => 1.0,
        }
    }

    /// Largura do texto: a da sua linha mais larga, com tracking entre glifos visíveis.
    ///
    /// Caracteres de largura zero anexam-se ao glifo anterior: não ocupam espaço nem
    /// recebem tracking. Chave de 44 dígitos: 44 + 43 × 0.05 = 46.15 ul.
    fn texto(&self, texto: &str) -> f64 {
        texto
            .lines()
            .map(|linha| {
                let mut largura = 0.0_f64;
                let mut anterior_visivel = false;
                for c in linha.chars() {
                    let glifo = self.caractere(c);
                    if glifo > 0.0 {
                        if anterior_visivel {
                            largura += Self::TRACKING;
                        }
                        largura += glifo;
                        anterior_visivel = true;
                    }
                }
                largura
            })
            .fold(0.0, f64::max)
    }

    /// Dígitos da parte inteira; não finitos devolvem 1 por segurança (ver [`Self::numero`]).
    fn digitos(&self, valor: f64) -> usize {
        let inteiro = valor.abs().trunc();
        if !inteiro.is_finite() || inteiro < 1.0 {
            1
        } else {
            inteiro.log10().floor() as usize + 1
        }
    }

    /// Largura do sinal de menos (zero quando o valor não é negativo).
    fn sinal(&self, negativo: bool) -> f64 {
        if negativo { self.caractere('-') } else { 0.0 }
    }

    /// Largura de um real conforme o formato da coluna (fonte única em `format.rs`).
    ///
    /// A parte inteira é contada sobre o valor já arredondado pelo formato (999,999 exibe
    /// "1.000,00"); NaN e infinitos são gravados como texto e medidos como tal, sem overflow.
    fn numero(&self, valor: f64, chave: FormatKey) -> f64 {
        if !valor.is_finite() {
            return self.texto(&valor.to_string());
        }
        let Some(formato) = chave.formato_numerico() else {
            return self.texto(&valor.to_string());
        };
        let digitos = self.digitos(valor.abs() + formato.meio_ulp);
        let virgula = self.caractere(',');
        let milhares = if formato.milhar {
            ((digitos - 1) / 3) as f64 * virgula
        } else {
            0.0
        };
        let parte_inteira = self.sinal(valor < 0.0) + digitos as f64 + milhares;
        parte_inteira + virgula + formato.casas as f64
    }

    /// Largura de um inteiro conforme o formato da coluna (sem alocação de String).
    fn inteiro(&self, valor: i128, chave: FormatKey) -> f64 {
        if chave.formato_numerico().is_some() {
            return self.numero(valor as f64, chave);
        }
        let inteiro = valor.unsigned_abs();
        let digitos = if inteiro == 0 {
            1
        } else {
            inteiro.ilog10() as usize + 1
        };
        self.sinal(valor < 0) + digitos as f64
    }

    /// Largura de uma célula (valores nulos não ocupam espaço).
    fn celula(&self, valor: &AnyValue, chave: FormatKey) -> f64 {
        match valor {
            AnyValue::Null => 0.0,
            AnyValue::String(s) => self.texto(s),
            AnyValue::StringOwned(s) => self.texto(s),
            AnyValue::Float64(v) => self.numero(*v, chave),
            AnyValue::Float32(v) => self.numero(f64::from(*v), chave),
            AnyValue::Int8(v) => self.inteiro(i128::from(*v), chave),
            AnyValue::Int16(v) => self.inteiro(i128::from(*v), chave),
            AnyValue::Int32(v) => self.inteiro(i128::from(*v), chave),
            AnyValue::Int64(v) => self.inteiro(i128::from(*v), chave),
            AnyValue::Int128(v) => self.inteiro(*v, chave),
            AnyValue::UInt8(v) => self.inteiro(i128::from(*v), chave),
            AnyValue::UInt16(v) => self.inteiro(i128::from(*v), chave),
            AnyValue::UInt32(v) => self.inteiro(i128::from(*v), chave),
            AnyValue::UInt64(v) => self.inteiro(i128::from(*v), chave),
            AnyValue::Boolean(v) => self.texto(if *v { "true" } else { "false" }),
            AnyValue::Date(_) => LARGURA_DATE,
            AnyValue::Datetime(..) => LARGURA_DATETIME,
            AnyValue::Time(_) => LARGURA_TIME,
            outro => self.texto(&outro.to_string()),
        }
    }

    /// Maior largura entre as células da coluna, com parada antecipada ao atingir o limite.
    ///
    /// Colunas temporais têm largura constante: resolvidas sem varrer as linhas.
    fn dados(&self, series: &Series, chave: FormatKey) -> f64 {
        let constante = match series.dtype() {
            DataType::Date => Some(LARGURA_DATE),
            DataType::Time => Some(LARGURA_TIME),
            DataType::Datetime(_, _) => Some(LARGURA_DATETIME),
            _ => None,
        };
        if let Some(largura) = constante {
            return if series.null_count() < series.len() {
                largura
            } else {
                0.0
            };
        }
        let mut dados = 0.0_f64;
        for valor in series.iter() {
            dados = dados.max(self.celula(&valor, chave));
            if dados >= self.limite_dos_dados {
                break; // Já atingiu o limite: não é preciso medir o restante.
            }
        }
        dados
    }

    /// Largura da coluna (unidades do Excel) para os dados e o cabeçalho.
    ///
    /// O cabeçalho quebra em até [`Self::LINHAS_DO_CABECALHO`] linhas, mas nunca abaixo da
    /// sua palavra mais larga; soma-se a `MARGEM` e limita-se entre `WIDTH_MIN`/`WIDTH_MAX`.
    fn coluna(&self, series: &Series, chave: FormatKey) -> f64 {
        let nome = series.name().as_str();
        let palavra_mais_larga = nome
            .split_whitespace()
            .map(|palavra| self.texto(palavra))
            .fold(0.0, f64::max);
        let maior_linha = self.texto(nome) / Self::LINHAS_DO_CABECALHO;
        let cabecalho = palavra_mais_larga.max(maior_linha) * self.escala_do_cabecalho;
        let dados = self.dados(series, chave);
        ((dados * self.escala_dos_dados).max(cabecalho) + MARGEM)
            .ceil()
            .clamp(WIDTH_MIN, WIDTH_MAX)
    }

    /// Ajusta a largura de cada coluna ao conteúdo exibido (em paralelo, uma coluna por tarefa).
    ///
    /// `chaves` reusa os formatos já resolvidos por [`populate_worksheet_data`] (Deep DRY).
    /// Única fronteira com efeito colateral do medidor.
    fn auto_fit(
        &self,
        df: &DataFrame,
        worksheet: &mut Worksheet,
        chaves: &[FormatKey],
    ) -> JoinResult<()> {
        // O Excel admite no máximo COLUNAS_MAX_EXCEL colunas; acima disso, o índice u16 truncaria.
        if df.width() > COLUNAS_MAX_EXCEL {
            return Err(JoinError::Other(format!(
                "auto_fit: {} colunas excedem o limite de {COLUNAS_MAX_EXCEL} do Excel.",
                df.width()
            )));
        }
        let larguras: Vec<f64> = df
            .columns()
            .par_iter()
            .enumerate()
            .map(|(i, coluna)| {
                let chave = chaves.get(i).copied().unwrap_or(FormatKey::Default);
                self.coluna(coluna.as_materialized_series(), chave)
            })
            .collect();
        for (i, largura) in larguras.into_iter().enumerate() {
            worksheet.set_column_width(i as u16, largura)?;
        }
        Ok(())
    }
}

/// Trunca dados extensos de texto e redefine os tipos de inteiro mapeados para o Excel.
///
/// Itera as colunas diretamente: sem busca por nome e sem `expect` (não há como falhar).
fn format_to_excel(df: &DataFrame) -> PolarsResult<DataFrame> {
    let exprs: Vec<Expr> = df
        .columns()
        .iter()
        .map(|coluna| {
            let nome = coluna.name().as_str();
            match coluna.dtype() {
                DataType::Int64 => col(nome).cast(DataType::Int32),
                DataType::UInt64 => col(nome).cast(DataType::UInt32),
                // Safe truncation mapping for Excel character limitations
                DataType::String => col(nome).str().slice(lit(0), lit(32767)),
                _ => col(nome),
            }
        })
        .collect();
    df.clone().lazy().with_columns(exprs).collect()
}
/// Run tests with:
/// cargo test -- --show-output tests_medidor
#[cfg(test)]
mod tests_medidor {
    use super::*;

    /// Chave de acesso fictícia de 44 dígitos (dados sigilosos nunca são versionados).
    const CHAVE_44: &str = "12345678901234567890123456789012345678901234";
    const ROTULO: &str = "Saldo de Crédito Passível de Desconto ou Ressarcimento (PIS/PASEP)";

    fn aprox(obtido: f64, esperado: f64) -> bool {
        (obtido - esperado).abs() < 1e-9
    }

    #[test]
    /// Tracking entre glifos visíveis; NFD, ZWSP e BOM não ocupam espaço nem recebem tracking.
    fn texto_medido_com_tracking_e_largura_zero() {
        for (texto, esperado) in [
            ("", 0.0),
            ("ab", 2.05),
            ("abcdeg", 6.25),     // 6 letras + 5 × 0.05
            ("ab\nabcdeg", 6.25), // a linha mais larga vence
            ("cafe", 3.75),
            ("cafe\u{0301}", 3.75), // acento combinante (NFD)
            ("a\u{200B}b", 2.05),   // ZWSP
            ("\u{FEFF}", 0.0),      // BOM
            (CHAVE_44, 46.15),      // 44 + 43 × 0.05
        ] {
            let obtido = MEDIDOR.texto(texto);
            assert!(aprox(obtido, esperado), "{texto:?}: {obtido}");
        }
        assert!(MEDIDOR.texto("illi") < MEDIDOR.texto("aaaa"));
        assert!(MEDIDOR.texto("aaaa") < MEDIDOR.texto("MMMM"));
    }

    #[test]
    /// Reais e inteiros seguem o formato da célula, inclusive o carry do arredondamento.
    /// Regressão: NaN/Inf eram medidos como número e causavam overflow no cálculo.
    fn numeros_e_inteiros_seguem_o_formato_da_celula() {
        for (valor, chave, esperado) in [
            (1_234_567.89, FormatKey::Value, 10.5),
            (-0.5, FormatKey::Value, 4.1),
            (999.999, FormatKey::Value, 7.0), // exibe "1.000,00"
            (1.65, FormatKey::Aliquota, 5.5),
            (9.99999, FormatKey::Aliquota, 6.5), // exibe "10.0000"
        ] {
            let obtido = MEDIDOR.numero(valor, chave);
            assert!(aprox(obtido, esperado), "{valor} {chave:?}: {obtido}");
        }
        // Inteiros herdam o formato da coluna, não o texto cru.
        let exibido = MEDIDOR.numero(1_234_567.0, FormatKey::Value);
        for celula in [AnyValue::Int64(1_234_567), AnyValue::UInt32(1_234_567)] {
            assert!(aprox(MEDIDOR.celula(&celula, FormatKey::Value), exibido));
        }
        for (celula, esperado) in [
            (AnyValue::Int64(-12_345), 5.6),
            (AnyValue::UInt64(0), 1.0),
            (AnyValue::Null, 0.0),
        ] {
            let obtido = MEDIDOR.celula(&celula, FormatKey::Default);
            assert!(aprox(obtido, esperado), "{celula:?}: {obtido}");
        }
        for valor in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            for chave in [FormatKey::Value, FormatKey::Aliquota, FormatKey::Default] {
                let largura = MEDIDOR.numero(valor, chave);
                assert!(largura.is_finite() && largura >= 0.0, "{valor} {chave:?}");
            }
        }
    }

    #[test]
    /// Conteúdo, cabeçalho e limites determinam a largura; os temporais superam as antigas
    /// larguras fixas do escritor (14 para data e 22 para data-hora).
    fn largura_da_coluna_respeita_conteudo_cabecalho_e_limites() -> JoinResult<()> {
        let vazia = Series::new("Código".into(), [None::<&str>, None]);
        let largura = MEDIDOR.coluna(&vazia, FormatKey::Default);
        assert!((WIDTH_MIN..WIDTH_MIN + 2.0).contains(&largura), "{largura}");

        let enorme = Series::new("Texto".into(), vec!["x".repeat(1000)]);
        assert!(aprox(
            MEDIDOR.coluna(&enorme, FormatKey::Default),
            WIDTH_MAX
        ));

        // 46.15 × 9/6.8 + margem = 65.
        let chave = Series::new("Chave".into(), [CHAVE_44]);
        assert!(aprox(MEDIDOR.coluna(&chave, FormatKey::Default), 65.0));

        let datas =
            Series::new("Data da Emissão".into(), [19_000i32, 19_001]).cast(&DataType::Date)?;
        let data_hora = Series::new("Data da Entrada".into(), [1_700_000_000_000i64])
            .cast(&DataType::Datetime(TimeUnit::Milliseconds, None))?;
        assert!(aprox(MEDIDOR.coluna(&datas, FormatKey::Date), 17.0));
        assert!(aprox(MEDIDOR.coluna(&data_hora, FormatKey::Date), 29.0));

        let curta = Series::new("Natureza".into(), ["Soma", "Saldo"]);
        let longa = Series::new("Natureza".into(), ["Soma", ROTULO]);
        let l_curta = MEDIDOR.coluna(&curta, FormatKey::Default);
        let l_longa = MEDIDOR.coluna(&longa, FormatKey::Default);
        assert!(l_longa > l_curta);
        assert!(l_longa >= MEDIDOR.texto(ROTULO) * FONT_SIZE / FONTE_PADRAO);

        let pequenos = Series::new("Valor".into(), [1.0, 2.0]);
        let grandes = Series::new("Valor".into(), [1.0, 123_456_789.0]);
        let l_pequenos = MEDIDOR.coluna(&pequenos, FormatKey::Value);
        let l_grandes = MEDIDOR.coluna(&grandes, FormatKey::Value);
        assert!(l_grandes > l_pequenos);

        // O cabeçalho nunca fica abaixo da sua palavra mais larga.
        let palavra = "Palavra_Muito_Longa_Do_Cabecalho";
        let serie = Series::new(palavra.into(), [None::<&str>]);
        assert!(MEDIDOR.coluna(&serie, FormatKey::Default) > palavra.len() as f64);
        Ok(())
    }

    #[test]
    /// O auto_fit é a única fonte de largura: o escritor não pode fixá-las, o pipeline
    /// preserva a largura da data nos três modos de memória e o limite do Excel é respeitado.
    fn auto_fit_e_a_unica_fonte_de_largura() -> JoinResult<()> {
        assert!(
            !include_str!("excel_writer.rs").contains("set_column_width"),
            "excel_writer.rs voltou a definir largura; ela é exclusiva de Medidor::auto_fit."
        );

        const ABA: &str = "EFD (original)";
        let serie = Series::new(
            "Data da Emissão do Documento Fiscal".into(),
            [19_000i32, 19_001],
        )
        .cast(&DataType::Date)?;
        assert!(MEDIDOR.coluna(&serie, FormatKey::Date) > 14.0);
        let df = DataFrame::new(2, vec![serie.into()])?;
        for modo in [
            ExcelMemoryMode::ConstantMemory,
            ExcelMemoryMode::LowMemory,
            ExcelMemoryMode::InMemory,
        ] {
            let mut workbook = Workbook::new();
            {
                let worksheet = match modo {
                    ExcelMemoryMode::ConstantMemory => {
                        workbook.add_worksheet_with_constant_memory()?
                    }
                    ExcelMemoryMode::LowMemory => workbook.add_worksheet_with_low_memory()?,
                    ExcelMemoryMode::InMemory => workbook.add_worksheet(),
                };
                worksheet.set_name(ABA)?;
                populate_worksheet_data(worksheet, &df, ABA)?;
            }
            workbook.save_to_buffer()?;
        }

        let colunas: Vec<Column> = (0..=COLUNAS_MAX_EXCEL)
            .map(|i| Column::new(format!("c{i}").into(), [0i32]))
            .collect();
        let excesso = DataFrame::new(1, colunas)?;
        let mut worksheet = Worksheet::new();
        assert!(MEDIDOR.auto_fit(&excesso, &mut worksheet, &[]).is_err());
        Ok(())
    }
}
