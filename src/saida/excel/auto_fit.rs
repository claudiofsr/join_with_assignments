//! # Ajuste automático de largura de colunas (auto_fit).
//!
//! Mede a largura real de exibição no Excel via métricas do `rust_xlsxwriter`
//! (`cell_autofit_width`). A geometria numérica deriva das máscaras de
//! `format.rs` (fonte única). Caminhos rápidos por tipo do Polars: min/max
//! vetorizado em numéricos, iteração direta em strings, O(1) em temporais.
//! Colunas medidas em paralelo com Rayon.

use polars::datatypes::PolarsNumericType;
use polars::prelude::*;
use rayon::prelude::*;
use rust_xlsxwriter::{Worksheet, XlsxError, cell_autofit_width};
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;

use crate::{JoinError, JoinResult};

/// Largura mínima e máxima de coluna, em unidades do dígito "0" da fonte padrão.
pub const WIDTH_MIN: f64 = 10.0;
pub const WIDTH_MAX: f64 = 180.0;
/// Número máximo de colunas admitidas pelo Excel.
const COLUNAS_MAX_EXCEL: usize = 16_384;
/// Folga somada à largura calculada (bordas da célula e botão de filtro).
const MARGEM: f64 = 4.0;
/// Linhas em que o cabeçalho pode quebrar.
const LINHAS_DO_CABECALHO: f64 = 4.0;
/// Tamanho da fonte padrão do Excel (Calibri 11): referência da unidade.
const FONTE_PADRAO: f64 = 11.0;
/// Largura real do dígito "0" na Calibri 11 (pixels).
const PIXELS_DO_DIGITO_PADRAO: f64 = 6.70;

/// Formato visual da coluna, para fins de largura de exibição.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ColumnFormat {
    Text,
    Number { casas: u32, milhar: bool },
    Date,
}

impl ColumnFormat {
    /// Deriva a geometria de uma máscara numérica do Excel.
    ///
    /// `"#,##0.00"` -> 2 casas com milhar; `"0.0000"` -> 4 casas sem milhar.
    /// `None` se não há parte decimal (ex.: `"dd/mm/yyyy"`).
    pub fn from_num_format(num_format: &str) -> Option<Self> {
        let (inteira, decimais) = num_format.split_once('.')?;
        let casas = decimais.chars().filter(|c| matches!(c, '0' | '#')).count() as u32;
        (casas > 0).then_some(Self::Number {
            casas,
            milhar: inteira.contains(','),
        })
    }

    const fn geometria(self) -> Option<(u32, bool)> {
        match self {
            Self::Number { casas, milhar } => Some((casas, milhar)),
            _ => None,
        }
    }
}

/// O Excel desenha cada dígito com um número inteiro de pixels: na fonte 14 o
/// dígito ocupa 9 pixels (e não 8,9), diferença que se acumula em 44 dígitos.
#[inline]
fn escala_da_fonte(tamanho: f64) -> f64 {
    (PIXELS_DO_DIGITO_PADRAO * tamanho / FONTE_PADRAO).round() / PIXELS_DO_DIGITO_PADRAO
}

/// Largura bruta de dados a partir da qual a coluna já satura em `WIDTH_MAX`.
#[inline]
fn teto_largura_dados(font_data: f64) -> f64 {
    (WIDTH_MAX - MARGEM) / escala_da_fonte(font_data) + 1.0
}

static PIXELS_POR_DIGITO_CALIBRI_11: LazyLock<f64> = LazyLock::new(|| {
    f64::from(cell_autofit_width("0").saturating_sub(cell_autofit_width(""))).max(1.0)
});

static LARGURAS_ASCII: LazyLock<[f64; 128]> = LazyLock::new(|| {
    let padding = cell_autofit_width("");
    std::array::from_fn(|i| {
        let c = char::from(i as u8);
        f64::from(cell_autofit_width(&c.to_string()).saturating_sub(padding))
            / *PIXELS_POR_DIGITO_CALIBRI_11
    })
});

static LARGURA_UNICODE: LazyLock<f64> = LazyLock::new(|| {
    f64::from(cell_autofit_width("é").saturating_sub(cell_autofit_width("")))
        / *PIXELS_POR_DIGITO_CALIBRI_11
});

#[inline]
fn largura_caractere(c: char) -> f64 {
    match c {
        // Acentos combinantes (NFD) e caracteres de largura zero não ocupam espaço.
        '\u{0300}'..='\u{036F}' | '\u{200B}'..='\u{200D}' | '\u{FEFF}' => 0.0,
        c if c.is_ascii() => LARGURAS_ASCII[c as usize],
        // Ideogramas e caracteres de largura total ocupam duas células.
        c if (c as u32) >= 0x2E80 => 2.0,
        _ => *LARGURA_UNICODE,
    }
}

/// Largura do texto: a da sua linha mais larga.
fn largura_texto(texto: &str) -> f64 {
    texto
        .lines()
        .map(|linha| linha.chars().map(largura_caractere).sum::<f64>())
        .fold(0.0, f64::max)
}

/// Dígitos da parte inteira, com correção de fronteira do log10; não finitos -> 1.
#[inline]
fn digitos_inteiros(valor: f64) -> usize {
    let inteiro = valor.abs().trunc();
    if !inteiro.is_finite() || inteiro < 1.0 {
        return 1;
    }
    let mut digitos = inteiro.log10().floor() as usize + 1;
    if inteiro < 10_f64.powi((digitos - 1) as i32) {
        digitos -= 1;
    } else if digitos < 309 && inteiro >= 10_f64.powi(digitos as i32) {
        digitos += 1;
    }
    digitos
}

/// Largura de um real conforme o formato da célula (o Excel arredonda antes de
/// exibir: 999,999 vira "1.000,00"). NaN e infinitos são medidos como texto.
fn largura_numero(valor: f64, fmt: ColumnFormat) -> f64 {
    if !valor.is_finite() {
        return largura_texto(&valor.to_string());
    }
    let Some((casas, milhar)) = fmt.geometria() else {
        return largura_texto(&valor.to_string());
    };
    let meio_ulp = 0.5 / 10_f64.powi(casas as i32);
    let digitos = digitos_inteiros(valor.abs() + meio_ulp);
    let w_d = largura_caractere('0');
    let w_v = largura_caractere(',');
    let sep = if milhar {
        ((digitos - 1) / 3) as f64 * largura_caractere('.')
    } else {
        0.0
    };
    let sinal = if valor < 0.0 {
        largura_caractere('-')
    } else {
        0.0
    };
    sinal + digitos as f64 * w_d + sep + w_v + casas as f64 * w_d
}

/// Largura de um inteiro conforme o formato da coluna (sem alocação de String).
fn largura_inteiro(valor: i128, fmt: ColumnFormat) -> f64 {
    if fmt.geometria().is_some() {
        return largura_numero(valor as f64, fmt);
    }
    let abs = valor.unsigned_abs();
    let digitos = if abs == 0 {
        1
    } else {
        abs.ilog10() as usize + 1
    };
    let sinal = if valor < 0 {
        largura_caractere('-')
    } else {
        0.0
    };
    sinal + digitos as f64 * largura_caractere('0')
}

/// Maior largura entre as células de strings, com poda pelo limite superior por
/// byte e parada no teto de saturação.
fn largura_strings(ca: &StringChunked, limite: f64) -> f64 {
    const MAX_POR_BYTE: f64 = 2.0;
    let mut dados = 0.0_f64;
    for s in ca.iter().flatten() {
        if (s.len() as f64) * MAX_POR_BYTE <= dados {
            continue;
        }
        dados = dados.max(largura_texto(s));
        if dados >= limite {
            break;
        }
    }
    dados
}

/// Booleanos são exibidos pelo Excel como TRUE/FALSE.
fn largura_bool(ca: &BooleanChunked) -> f64 {
    let mut tem_true = false;
    for opt in ca.iter() {
        match opt {
            Some(false) => return largura_texto("FALSE"),
            Some(true) => tem_true = true,
            None => {}
        }
    }
    if tem_true { largura_texto("TRUE") } else { 0.0 }
}

fn largura_inteiros<T>(ca: &ChunkedArray<T>, fmt: ColumnFormat) -> f64
where
    T: PolarsNumericType,
    i128: From<T::Native>,
    ChunkedArray<T>: ChunkAgg<T::Native>,
{
    match ca.min_max() {
        Some((min, max)) => {
            largura_inteiro(i128::from(min), fmt).max(largura_inteiro(i128::from(max), fmt))
        }
        None => 0.0,
    }
}

fn largura_floats<T>(ca: &ChunkedArray<T>, fmt: ColumnFormat) -> f64
where
    T: PolarsNumericType,
    f64: From<T::Native>,
    ChunkedArray<T>: ChunkAgg<T::Native>,
{
    if let Some((min, max)) = ca.min_max() {
        let (min, max) = (f64::from(min), f64::from(max));
        if min.is_finite() && max.is_finite() {
            return largura_numero(min, fmt).max(largura_numero(max, fmt));
        }
    }
    ca.iter()
        .flatten()
        .fold(0.0_f64, |acc, v| acc.max(largura_numero(f64::from(v), fmt)))
}

/// Fallback tipado para tipos menos comuns (Int8/Int16/UInt16, listas etc.).
fn largura_fallback(series: &Series, fmt: ColumnFormat, limite: f64) -> f64 {
    let mut dados = 0.0_f64;
    for valor in series.iter() {
        let largura = match valor {
            AnyValue::Null => 0.0,
            AnyValue::String(s) => largura_texto(s),
            AnyValue::StringOwned(s) => largura_texto(&s),
            AnyValue::Float64(v) => largura_numero(v, fmt),
            AnyValue::Float32(v) => largura_numero(f64::from(v), fmt),
            AnyValue::Int8(v) => largura_inteiro(i128::from(v), fmt),
            AnyValue::Int16(v) => largura_inteiro(i128::from(v), fmt),
            AnyValue::Int32(v) => largura_inteiro(i128::from(v), fmt),
            AnyValue::Int64(v) => largura_inteiro(i128::from(v), fmt),
            AnyValue::Int128(v) => largura_inteiro(v, fmt),
            AnyValue::UInt8(v) => largura_inteiro(i128::from(v), fmt),
            AnyValue::UInt16(v) => largura_inteiro(i128::from(v), fmt),
            AnyValue::UInt32(v) => largura_inteiro(i128::from(v), fmt),
            AnyValue::UInt64(v) => largura_inteiro(i128::from(v), fmt),
            AnyValue::Boolean(v) => largura_texto(if v { "TRUE" } else { "FALSE" }),
            AnyValue::Date(_) => largura_texto("00/00/0000"),
            AnyValue::Datetime(..) => largura_texto("0000-00-00 00:00:00"),
            AnyValue::Time(_) => largura_texto("00:00:00"),
            outro => largura_texto(&outro.to_string()),
        };
        dados = dados.max(largura);
        if dados >= limite {
            break;
        }
    }
    dados
}

/// Maior largura entre as células da coluna, usando caminho rápido por tipo.
fn largura_dados(series: &Series, fmt: ColumnFormat, limite: f64) -> PolarsResult<f64> {
    if series.null_count() == series.len() {
        return Ok(0.0);
    }
    let dados = match series.dtype() {
        DataType::Date => largura_texto("00/00/0000"),
        DataType::Time => largura_texto("00:00:00"),
        DataType::Datetime(_, _) => largura_texto("0000-00-00 00:00:00"),
        DataType::Boolean => largura_bool(series.bool()?),
        DataType::String => largura_strings(series.str()?, limite),
        DataType::Int32 => largura_inteiros(series.i32()?, fmt),
        DataType::Int64 => largura_inteiros(series.i64()?, fmt),
        DataType::UInt32 => largura_inteiros(series.u32()?, fmt),
        DataType::UInt64 => largura_inteiros(series.u64()?, fmt),
        DataType::Float32 => largura_floats(series.f32()?, fmt),
        DataType::Float64 => largura_floats(series.f64()?, fmt),
        _ => largura_fallback(series, fmt, limite),
    };
    Ok(dados)
}

/// Largura da coluna (unidades do Excel) para os dados e o cabeçalho.
///
/// O cabeçalho quebra em até `LINHAS_DO_CABECALHO` linhas, mas nunca abaixo da
/// sua palavra mais larga; soma-se `MARGEM` e limita-se entre os extremos.
fn largura_coluna(
    series: &Series,
    fmt: ColumnFormat,
    font_data: f64,
    font_header: f64,
) -> PolarsResult<f64> {
    let nome = series.name().as_str();
    let palavra = nome
        .split_whitespace()
        .map(largura_texto)
        .fold(0.0, f64::max);
    let linha = largura_texto(nome) / LINHAS_DO_CABECALHO;
    let cabecalho = palavra.max(linha) * escala_da_fonte(font_header);
    let dados = largura_dados(series, fmt, teto_largura_dados(font_data))?;
    Ok(
        ((dados * escala_da_fonte(font_data)).max(cabecalho) + MARGEM)
            .ceil()
            .clamp(WIDTH_MIN, WIDTH_MAX),
    )
}

/// Garante que a quantidade de colunas cabe no limite do Excel (< u16::MAX).
#[inline]
pub fn validar_num_colunas(n: usize) -> Result<u16, XlsxError> {
    if n > COLUNAS_MAX_EXCEL {
        return Err(XlsxError::ParameterError(format!(
            "auto_fit: {n} colunas excedem o limite de {COLUNAS_MAX_EXCEL} do Excel"
        )));
    }
    Ok(n as u16)
}

/// Ajusta a largura de cada coluna ao conteúdo exibido (uma coluna por tarefa).
///
/// `formatos` reusa as chaves já resolvidas por `populate_worksheet_data`.
/// Única fronteira com efeito colateral da medição: em modo Constant o XML de
/// colunas é persistido antes das linhas, por isso a medição antecede a escrita.
pub fn auto_fit(
    df: &DataFrame,
    worksheet: &mut Worksheet,
    formatos: &[ColumnFormat],
    font_data: f64,
    font_header: f64,
) -> JoinResult<()> {
    let n = usize::from(validar_num_colunas(df.width())?);
    if formatos.len() != n {
        return Err(JoinError::Other(
            "auto_fit: cada coluna deve ter exatamente um formato, na mesma ordem".into(),
        ));
    }
    let larguras = df
        .columns()
        .par_iter()
        .enumerate()
        .map(|(i, coluna)| {
            largura_coluna(
                coluna.as_materialized_series(),
                formatos[i],
                font_data,
                font_header,
            )
        })
        .collect::<PolarsResult<Vec<f64>>>()?;
    for (i, largura) in larguras.into_iter().enumerate() {
        worksheet.set_column_width(i as u16, largura)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/saida/auto_fit.rs"]
mod tests_auto_fit;
