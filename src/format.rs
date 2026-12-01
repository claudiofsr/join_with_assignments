//! # Excel Formatting Module
//!
//! Este módulo gerencia os formatos visuais, cores e o registro de estilo
//! das células geradas nas planilhas Excel.

use rust_xlsxwriter::{Color, Format, FormatAlign};
use std::collections::HashMap;
use std::sync::LazyLock;
pub const FONT_SIZE: f64 = 14.0;
pub const HEADER_FONT_SIZE: f64 = 12.0;

pub const COLOR_SOMA: Color = Color::RGB(0xBFBFBF);
pub const COLOR_DESCONTO: Color = Color::RGB(0xCCC0DA);
pub const COLOR_SALDO_RED: Color = Color::RGB(0xE6B8B7);
pub const COLOR_SALDO_GREEN: Color = Color::RGB(0xC4D79B);

/// Identificadores para os tipos de alinhamento e formatação de colunas.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FormatKey {
    Default,
    Center,
    Value,
    Aliquota,
    Date,
}

/// Regras de exibição de cada chave: alinhamento e string de formato do Excel.
///
/// Fonte única: a geometria de largura ([`FormatoNumerico`]) é derivada destas mesmas strings.
const REGRAS: [(FormatKey, FormatAlign, Option<&'static str>); 5] = [
    (FormatKey::Default, FormatAlign::Left, None),
    (FormatKey::Center, FormatAlign::Center, None),
    (FormatKey::Value, FormatAlign::Right, Some("#,##0.00")),
    (FormatKey::Aliquota, FormatAlign::Center, Some("0.0000")),
    (FormatKey::Date, FormatAlign::Center, Some("dd/mm/yyyy")),
];

/// Geometria de exibição de um formato numérico de célula.
///
/// Derivada da string de `num_format` em [`FormatKey::regras`]: as casas decimais e o
/// separador de milhar são lidos do formato aplicado à célula, de modo que a medição de
/// largura em `excel.rs` nunca pode divergir dele.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FormatoNumerico {
    /// Casas decimais exibidas após o separador decimal.
    pub casas: u32,
    /// Meio-ULP de arredondamento: `0.5 / 10^casas` (o Excel arredonda antes de exibir).
    pub meio_ulp: f64,
    /// A parte inteira usa separador de milhar.
    pub milhar: bool,
}

impl FormatoNumerico {
    /// Deriva a geometria de um formato numérico do Excel.
    ///
    /// `"#,##0.00"` → 2 casas com milhar; `"0.0000"` → 4 casas sem milhar.
    /// Retorna `None` se não há parte decimal (ex.: `"dd/mm/yyyy"`).
    pub fn from_num_format(num_format: &str) -> Option<Self> {
        let (inteira, decimais) = num_format.split_once('.')?;
        let casas = decimais.chars().filter(|c| matches!(c, '0' | '#')).count() as u32;
        if casas == 0 {
            return None;
        }
        Some(Self {
            casas,
            meio_ulp: 0.5 / 10f64.powi(casas as i32),
            milhar: inteira.contains(','),
        })
    }
}

/// Geometrias numéricas por chave, derivadas uma única vez das strings de [`FormatKey::regras`].
static FORMATOS_NUMERICOS: LazyLock<HashMap<FormatKey, FormatoNumerico>> = LazyLock::new(|| {
    FormatKey::regras()
        .iter()
        .filter_map(|&(chave, _, num_fmt)| {
            num_fmt
                .and_then(FormatoNumerico::from_num_format)
                .map(|fmt| (chave, fmt))
        })
        .collect()
});

impl FormatKey {
    /// Regras de exibição de todas as chaves (tabela estática, sem cópia por chamada).
    pub const fn regras() -> &'static [(FormatKey, FormatAlign, Option<&'static str>)] {
        &REGRAS
    }

    /// Geometria numérica da chave, derivada da respectiva string de formato.
    ///
    /// `None` para chaves sem formato numérico decimal (`Default`, `Center`, `Date`).
    #[inline]
    pub fn formato_numerico(self) -> Option<FormatoNumerico> {
        FORMATOS_NUMERICOS.get(&self).copied()
    }
}

/// Estilos lógicos aplicados às linhas de dados.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RowStyle {
    Normal,
    Soma,
    Desconto,
    Saldo,
}

impl RowStyle {
    /// Associa cada estado lógico de linha à sua respectiva cor de fundo.
    pub fn styles_with_colors(color_saldo: Color) -> [(RowStyle, Option<Color>); 4] {
        [
            (RowStyle::Normal, None),
            (RowStyle::Soma, Some(COLOR_SOMA)),
            (RowStyle::Desconto, Some(COLOR_DESCONTO)),
            (RowStyle::Saldo, Some(color_saldo)),
        ]
    }
}

/// Registro que gerencia e preestabelece as combinações de formatos de célula.
#[derive(Debug, Default, Clone)]
pub struct FormatRegistry {
    matrix: HashMap<(FormatKey, RowStyle), Format>,
}

impl FormatRegistry {
    /// Instancia um novo registro mapeando todas as permutações de chaves e realces de linha.
    pub fn new(color_saldo: Color) -> Self {
        let mut matrix = HashMap::new();
        let styles = RowStyle::styles_with_colors(color_saldo);

        for &(f_key, align, num_fmt) in FormatKey::regras() {
            for (r_style, color) in styles {
                let mut f = Format::new()
                    .set_align(align)
                    .set_align(FormatAlign::VerticalCenter)
                    .set_font_size(FONT_SIZE);

                if let Some(fmt) = num_fmt {
                    f = f.set_num_format(fmt);
                }
                if let Some(c) = color {
                    f = f.set_background_color(c);
                }

                matrix.insert((f_key, r_style), f);
            }
        }
        Self { matrix }
    }

    /// Retorna a referência do formato de célula correspondente.
    #[inline]
    pub fn get_format(&self, f_key: FormatKey, r_style: RowStyle) -> Option<&Format> {
        self.matrix.get(&(f_key, r_style))
    }

    /// Retorna a formatação padrão para a linha de cabeçalho.
    pub fn header() -> Format {
        Format::new()
            .set_text_wrap()
            .set_align(FormatAlign::Center)
            .set_align(FormatAlign::VerticalCenter)
            .set_font_size(HEADER_FONT_SIZE)
    }
}
/// Run tests with:
/// cargo test -- --show-output tests_formato_numerico
#[cfg(test)]
mod tests_formato_numerico {
    use super::*;

    #[test]
    fn formato_valor_deriva_duas_casas_com_milhar() {
        let f = FormatoNumerico::from_num_format("#,##0.00").unwrap();
        assert_eq!(f.casas, 2);
        assert!(f.milhar);
        // Regressão: bit-idêntico ao literal histórico usado na medição.
        assert_eq!(f.meio_ulp.to_bits(), 0.005f64.to_bits());
    }

    #[test]
    fn formato_aliquota_deriva_quatro_casas_sem_milhar() {
        let f = FormatoNumerico::from_num_format("0.0000").unwrap();
        assert_eq!(f.casas, 4);
        assert!(!f.milhar);
        assert_eq!(f.meio_ulp.to_bits(), 0.00005f64.to_bits());
    }

    #[test]
    fn formato_de_data_nao_tem_geometria_numerica() {
        assert_eq!(FormatoNumerico::from_num_format("dd/mm/yyyy"), None);
    }

    #[test]
    fn chaves_numericas_expoem_a_geometria_derivada() {
        let valor = FormatKey::Value.formato_numerico().unwrap();
        assert_eq!(valor.casas, 2);
        assert!(valor.milhar);
        let aliquota = FormatKey::Aliquota.formato_numerico().unwrap();
        assert_eq!(aliquota.casas, 4);
        assert!(!aliquota.milhar);
    }

    #[test]
    fn chaves_sem_formato_numerico_retornam_none() {
        for chave in [FormatKey::Default, FormatKey::Center, FormatKey::Date] {
            assert!(chave.formato_numerico().is_none(), "{chave:?}");
        }
    }
}
