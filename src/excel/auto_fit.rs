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
    Time,
    DateTime,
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
mod tests_auto_fit {
    use super::*;
    use crate::excel::FormatKey;

    /// Chave de acesso fictícia de 44 dígitos (dados sigilosos nunca versionados).
    const CHAVE_44: &str = "12345678901234567890123456789012345678901234";
    const MOEDA: ColumnFormat = ColumnFormat::Number {
        casas: 2,
        milhar: true,
    };
    const ALIQUOTA: ColumnFormat = ColumnFormat::Number {
        casas: 4,
        milhar: false,
    };

    fn aprox(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    #[test]
    fn digitos_inteiros_limites() {
        assert_eq!(digitos_inteiros(0.0), 1);
        assert_eq!(digitos_inteiros(9.999), 1);
        assert_eq!(digitos_inteiros(10.0), 2);
        assert_eq!(digitos_inteiros(999.999 + 0.005), 4);
        assert_eq!(digitos_inteiros(1e308), 309);
        assert_eq!(digitos_inteiros(f64::NAN), 1);
    }

    #[test]
    fn escala_fonte_pixels_inteiros() {
        assert!(aprox(escala_da_fonte(11.0), 7.0 / PIXELS_DO_DIGITO_PADRAO));
        assert!(aprox(escala_da_fonte(14.0), 9.0 / PIXELS_DO_DIGITO_PADRAO));
        assert!(aprox(escala_da_fonte(12.0), 7.0 / PIXELS_DO_DIGITO_PADRAO));
    }

    #[test]
    fn geometria_deriva_das_mascaras() {
        assert_eq!(ColumnFormat::from_num_format("#,##0.00"), Some(MOEDA));
        assert_eq!(ColumnFormat::from_num_format("0.0000"), Some(ALIQUOTA));
        assert_eq!(ColumnFormat::from_num_format("dd/mm/yyyy"), None);
        assert_eq!(FormatKey::Value.coluna_format(), MOEDA);
        assert_eq!(FormatKey::Aliquota.coluna_format(), ALIQUOTA);
        assert_eq!(FormatKey::Date.coluna_format(), ColumnFormat::Date);
        assert_eq!(FormatKey::Default.coluna_format(), ColumnFormat::Text);
        assert_eq!(FormatKey::Center.coluna_format(), ColumnFormat::Text);
    }

    #[test]
    fn largura_numero_bate_com_texto_formatado() {
        for (valor, fmt, exibido) in [
            (0.0, MOEDA, "0,00"),
            (1234.56, MOEDA, "1.234,56"),
            (-1234.56, MOEDA, "-1.234,56"),
            (999.999, MOEDA, "1.000,00"),
            (0.65, ALIQUOTA, "0,6500"),
            (9.99999, ALIQUOTA, "10,0000"),
        ] {
            assert!(
                aprox(largura_numero(valor, fmt), largura_texto(exibido)),
                "{valor} {fmt:?}"
            );
        }
    }

    #[test]
    fn largura_zero_dupla_e_multilinha() {
        assert_eq!(largura_texto(""), 0.0);
        assert_eq!(largura_caractere('\u{0301}'), 0.0);
        assert_eq!(largura_caractere('\u{200B}'), 0.0);
        assert_eq!(largura_caractere('\u{FEFF}'), 0.0);
        assert!(aprox(largura_texto("cafe\u{0301}"), largura_texto("cafe")));
        assert!(aprox(largura_caractere('日'), 2.0));
        assert!(aprox(largura_texto("AB\nCDE"), largura_texto("CDE")));
        assert!(largura_texto("aaaa") < largura_texto("MMMM"));
    }

    #[test]
    fn numeros_nao_finitos_sao_seguros() {
        for valor in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            for fmt in [MOEDA, ALIQUOTA, ColumnFormat::Text] {
                let l = largura_numero(valor, fmt);
                assert!(l.is_finite() && l >= 0.0, "{valor} {fmt:?}");
            }
        }
        let s = Series::new("f".into(), [f64::NAN, f64::INFINITY, f64::NEG_INFINITY]);
        let l = largura_dados(&s, MOEDA, teto_largura_dados(14.0)).unwrap();
        assert!(l.is_finite() && l > 0.0);
    }

    #[test]
    fn min_max_vetorizado_equivale_ao_formato() {
        let limite = teto_largura_dados(14.0);
        let exibido = largura_numero(1_234_567.0, MOEDA);
        let s_i64 = Series::new("v".into(), [Some(-5i64), None, Some(1_234_567i64)]);
        let s_u32 = Series::new("v".into(), [Some(0u32), Some(1_234_567u32)]);
        assert!(aprox(
            largura_dados(&s_i64, MOEDA, limite).unwrap(),
            exibido
        ));
        assert!(aprox(
            largura_dados(&s_u32, MOEDA, limite).unwrap(),
            exibido
        ));
        let s_i32 = Series::new("v".into(), [Some(-5i32), None, Some(1_234_567i32)]);
        assert!(aprox(
            largura_dados(&s_i32, MOEDA, limite).unwrap(),
            exibido
        ));
        let s_f32 = Series::new("v".into(), [0.0f32, 1_234_567.0f32]);
        assert!(aprox(
            largura_dados(&s_f32, MOEDA, limite).unwrap(),
            exibido
        ));
        let nulos = Series::new("n".into(), [None::<i64>, None]);
        assert_eq!(largura_dados(&nulos, MOEDA, limite).unwrap(), 0.0);
        let zero = Series::new("z".into(), [0u64]);
        assert!(aprox(
            largura_dados(&zero, ColumnFormat::Text, limite).unwrap(),
            largura_caractere('0')
        ));
        let bools = Series::new("b".into(), [Some(true), Some(false)]);
        assert!(aprox(
            largura_dados(&bools, ColumnFormat::Text, limite).unwrap(),
            largura_texto("FALSE")
        ));
    }

    #[test]
    fn cabecalho_piso_teto_e_chave() {
        let limite = teto_largura_dados(14.0);
        let vazia = Series::new("Código".into(), [None::<&str>, None]);
        let l = largura_coluna(&vazia, ColumnFormat::Text, 14.0, 12.0).unwrap();
        assert!((WIDTH_MIN..WIDTH_MIN + 2.0).contains(&l), "{l}");
        let enorme = Series::new("Texto".into(), ["x".repeat(1000), "ab".to_string()]);
        assert!(aprox(
            largura_coluna(&enorme, ColumnFormat::Text, 14.0, 12.0).unwrap(),
            WIDTH_MAX
        ));
        let chave = Series::new("Chave".into(), [CHAVE_44]);
        let esperado = ((largura_texto(CHAVE_44) * escala_da_fonte(14.0)) + MARGEM).ceil();
        assert!(aprox(
            largura_coluna(&chave, ColumnFormat::Text, 14.0, 12.0).unwrap(),
            esperado
        ));
        let palavra = "Palavra_Muito_Longa_Do_Cabecalho";
        let serie = Series::new(palavra.into(), [None::<&str>]);
        assert!(
            largura_coluna(&serie, ColumnFormat::Text, 14.0, 12.0).unwrap()
                > largura_texto(palavra)
        );
        let datas = Series::new("Data da Emissão".into(), [19_000i32])
            .cast(&DataType::Date)
            .unwrap();
        let l_data = largura_dados(&datas, ColumnFormat::Date, limite).unwrap();
        assert!(aprox(l_data, largura_texto("00/00/0000")));
    }

    #[test]
    fn auto_fit_valida_limites_e_e_a_unica_fonte_de_largura() {
        assert!(validar_num_colunas(COLUNAS_MAX_EXCEL).is_ok());
        assert!(validar_num_colunas(COLUNAS_MAX_EXCEL + 1).is_err());
        assert!(
            !include_str!("excel_writer.rs").contains("set_column_width"),
            "excel_writer.rs voltou a definir largura; ela é exclusiva de auto_fit."
        );
        let df = DataFrame::new(1, vec![Column::new("a".into(), [1i32])]).unwrap();
        let mut ws = Worksheet::new();
        assert!(auto_fit(&df, &mut ws, &[], 14.0, 12.0).is_err());
        assert!(auto_fit(&df, &mut ws, &[ColumnFormat::Text], 14.0, 12.0).is_ok());
    }
}
