//! # Formatação e estilos de célula do Excel.
//!
//! Fonte única das regras de exibição: alinhamento e máscara numérica por
//! coluna. A geometria de largura (`ColumnFormat`) deriva destas mesmas
//! máscaras, de modo que a medição em `auto_fit` nunca diverge da célula.

use rust_xlsxwriter::{Color, Format, FormatAlign};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::LazyLock;

use super::auto_fit::ColumnFormat;

pub const FONT_SIZE: f64 = 14.0;
pub const HEADER_FONT_SIZE: f64 = 12.0;
pub const COLOR_SOMA: Color = Color::RGB(0xBFBFBF);
pub const COLOR_DESCONTO: Color = Color::RGB(0xCCC0DA);
pub const COLOR_SALDO_RED: Color = Color::RGB(0xE6B8B7);
pub const COLOR_SALDO_GREEN: Color = Color::RGB(0xC4D79B);

/// Identificadores para os tipos de alinhamento e formatação de colunas.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FormatKey {
    Default,
    Center,
    Value,
    Aliquota,
    Date,
}

/// Regras de exibição de cada chave: alinhamento e máscara do Excel.
const REGRAS: [(FormatKey, FormatAlign, Option<&'static str>); 5] = [
    (FormatKey::Default, FormatAlign::Left, None),
    (FormatKey::Center, FormatAlign::Center, None),
    (FormatKey::Value, FormatAlign::Right, Some("#,##0.00")),
    (FormatKey::Aliquota, FormatAlign::Center, Some("0.0000")),
    (FormatKey::Date, FormatAlign::Center, Some("dd/mm/yyyy")),
];

/// Geometrias por chave, derivadas uma única vez das máscaras de [`REGRAS`].
static FORMATOS: LazyLock<HashMap<FormatKey, ColumnFormat>> = LazyLock::new(|| {
    FormatKey::regras()
        .iter()
        .map(|&(chave, _, num_fmt)| {
            let formato = match (chave, num_fmt) {
                (FormatKey::Date, _) => ColumnFormat::Date,
                (_, Some(mascara)) => {
                    ColumnFormat::from_num_format(mascara).unwrap_or(ColumnFormat::Text)
                }
                _ => ColumnFormat::Text,
            };
            (chave, formato)
        })
        .collect()
});

impl FormatKey {
    /// Regras de exibição de todas as chaves (tabela estática).
    pub const fn regras() -> &'static [(FormatKey, FormatAlign, Option<&'static str>)] {
        &REGRAS
    }

    /// Geometria de largura da chave, derivada da respectiva máscara.
    #[inline]
    pub fn coluna_format(self) -> ColumnFormat {
        FORMATOS[&self]
    }
}

/// Estilos lógicos aplicados às linhas de dados.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RowStyle {
    Normal,
    Soma,
    Desconto,
    Saldo,
}

impl RowStyle {
    /// Associa cada estado lógico de linha à sua cor de fundo.
    pub fn styles_with_colors(color_saldo: Color) -> [(RowStyle, Option<Color>); 4] {
        [
            (RowStyle::Normal, None),
            (RowStyle::Soma, Some(COLOR_SOMA)),
            (RowStyle::Desconto, Some(COLOR_DESCONTO)),
            (RowStyle::Saldo, Some(color_saldo)),
        ]
    }
}

/// Registro que preestabelece as combinações de formatos de célula.
#[derive(Debug, Default, Clone)]
pub struct FormatRegistry {
    matrix: HashMap<(FormatKey, RowStyle), Format>,
}

impl FormatRegistry {
    /// Mapeia todas as permutações de chaves e realces de linha.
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

    #[inline]
    pub fn get_format(&self, f_key: FormatKey, r_style: RowStyle) -> Option<&Format> {
        self.matrix.get(&(f_key, r_style))
    }

    /// Formatação padrão da linha de cabeçalho.
    pub fn header() -> Format {
        Format::new()
            .set_text_wrap()
            .set_align(FormatAlign::Center)
            .set_align(FormatAlign::VerticalCenter)
            .set_font_size(HEADER_FONT_SIZE)
    }
}

#[cfg(test)]
mod tests_format {
    use super::*;

    #[test]
    fn mascaras_numericas_derivam_geometria() {
        assert_eq!(
            FormatKey::Value.coluna_format(),
            ColumnFormat::Number {
                casas: 2,
                milhar: true
            }
        );
        assert_eq!(
            FormatKey::Aliquota.coluna_format(),
            ColumnFormat::Number {
                casas: 4,
                milhar: false
            }
        );
    }

    #[test]
    fn registro_cobre_todas_as_combinacoes() {
        let registry = FormatRegistry::new(COLOR_SALDO_GREEN);
        for &(chave, _, _) in FormatKey::regras() {
            for (estilo, _) in RowStyle::styles_with_colors(COLOR_SALDO_GREEN) {
                assert!(
                    registry.get_format(chave, estilo).is_some(),
                    "{chave:?} {estilo:?}"
                );
            }
        }
    }
}
