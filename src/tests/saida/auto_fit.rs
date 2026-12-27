use super::*;
use crate::FormatKey;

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
        largura_coluna(&serie, ColumnFormat::Text, 14.0, 12.0).unwrap() > largura_texto(palavra)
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
        !include_str!("../../saida/excel/excel_writer.rs").contains("set_column_width"),
        "excel_writer.rs voltou a definir largura; ela é exclusiva de auto_fit."
    );
    let df = DataFrame::new(1, vec![Column::new("a".into(), [1i32])]).unwrap();
    let mut ws = Worksheet::new();
    assert!(auto_fit(&df, &mut ws, &[], 14.0, 12.0).is_err());
    assert!(auto_fit(&df, &mut ws, &[ColumnFormat::Text], 14.0, 12.0).is_ok());
}
