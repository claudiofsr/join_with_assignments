use super::*;
use polars::df;

#[test]
/// `cargo test -- --show-output test_get_cnpj_base_expr_v1`
fn test_get_cnpj_base_expr_v1() -> PolarsResult<()> {
    // Exemplo com CNPJ fictício

    let text_1 = "12345678000923";

    let text_2 = "<N/D> [Info do CT-e: 12.ABC.678/0009-23] [Info do CT-e: <N/D>] [Info do CT-e: 12.ABC.679/0009-66] [Info do CT-e: 12.ABC.678/0009-23]";

    let text_3 = "<N/D> [Info do CT-e: 12.345CDE/0009-23] [Info do CT-e: <N/D>] [Info do CT-e: 12345.CDE/1234-88] [Info do CT-e: 12345CDE901234] 12345CDE9012345";

    let text_4 = "12.345.678/12345-123 02345678123412 foo 012.345.678/1234-23";

    let text_5 = "123456781234123 foo 012.345.678/1234-23 bar 12.FGH.678/1234-23 zz";

    let df: DataFrame = df!(
        "text_col"  => &[
            Some(text_1),
            Some(text_2),
            Some(text_3),
            None,
            Some(text_4),
            Some(text_5),
        ],
    )?;

    println!("df: {df}");

    let cleaned_df = df
        .lazy()
        .with_column(get_cnpj_base_expr("text_col"))
        .collect()?;

    let expected_df: DataFrame = df!(
        "text_col"  => &[
        Some("12.345.678"),
        Some("12.ABC.678"),
        Some("12.345.CDE"),
        None,
        Some("02.345.678"),
        Some("12.FGH.678"),
        ],
    )?;

    println!("expected_df: {expected_df}");

    assert_eq!(cleaned_df, expected_df);

    Ok(())
}

#[test]
fn test_get_cnpj_base_expr_v2() -> PolarsResult<()> {
    let df = df!(
        "cnpj_col" => &[
            Some("12.345.FGH/0009-23"), // CNPJ com pontos
            Some("12345678000199"),     // CNPJ sem pontos
            Some("abc 12.345.678/0001-00 def"), // CNPJ no meio do texto
            Some("foo 12.345.678/0001-00 bar 12345678/0002-00 baz"), // mesma base, filial diferente
            Some("12.345.678/0001-00 and 98.765.432/0001-00"), // várias bases distintas
            Some("<N/D> [Info do CT-e: 12.345.678/0009-23] [Info do CT-e: 12345678] [Info do CT-e: 12345678/000923]"), // várias ocorrências da mesma base
            Some("no cnpj here"),   // No CNPJ
            Some("1234567"),        // curto demais
            Some("123456789"),      // longo demais (não casa com o padrão)
            None, // entrada nula
            Some("123.456.789-01"), // base malformada: não deve casar
            Some("12.abc.678"),     // somente a base
            Some("12345678"),       // somente a base, sem pontos
            Some("12.345.678/0009-23"),
            Some("<N/D> [Info do CT-e: 12.ABC.678/0009-23] [Info do CT-e: <N/D>] [Info do CT-e: 12.ABC.679/0009-66] [Info do CT-e: 12.ABC.678/0009-23]"),
            Some("<N/D> [Info do CT-e: 12.345.CDE/0009-23] [Info do CT-e: <N/D>] [Info do CT-e: 12345CDE/1234-88] [Info do CT-e: 12345CDE901234] 12345CDE9012345"),
            Some("02345678/12345-12 123456781234123 0234567A/4444-12 foo 012.345.678/1234-23"),
            Some("02345678/12345-12 123456781234123 foo 012.345.678/1234-23"),
            Some("12345678123412 foo 012.345.678/1234-23"),
    ])?;

    println!("df: {df}");

    let expected_df = df!(
        "cnpj_col" => &[
            Some("12.345.FGH"), // CNPJ com pontos
            Some("12.345.678"), // CNPJ sem pontos
            Some("12.345.678"), // CNPJ no meio do texto
            Some("12.345.678"), // mesma base, filial diferente
            Some("12.345.678"), // várias bases distintas
            Some("12.345.678"), // várias ocorrências da mesma base
            None, // No CNPJ
            None, // curto demais
            None, // longo demais
            None, // entrada nula
            None, // base malformada
            None, // somente a base
            None, // somente a base, sem pontos
            Some("12.345.678"),
            Some("12.ABC.678"),
            Some("12.345.CDE"),
            Some("02.345.67A"),
            None,
            Some("12.345.678"),
        ]
    )?;

    println!("expected_df: {expected_df}");

    let result_df = df
        .lazy()
        .select(&[get_cnpj_base_expr("cnpj_col")])
        .collect()?;

    println!("result_df: {result_df}");

    assert_eq!(result_df, expected_df);
    Ok(())
}

#[test]
fn test_get_cnpj_base_expr_empty_dataframe() -> PolarsResult<()> {
    let df = df!("cnpj_col" => &Vec::<String>::new())?;
    let expected_df = df!("cnpj_col" => &Vec::<String>::new())?;

    let result_df = df
        .lazy()
        .select(&[get_cnpj_base_expr("cnpj_col")])
        .collect()?;

    assert_eq!(result_df, expected_df);
    Ok(())
}

#[test]
fn test_get_cnpj_base_expr_integer_input() -> PolarsResult<()> {
    let df = df!(
        "cnpj_col_i64" => &[
            Some(12345678000123i64),
            Some(99887766000210i64),
            None,
            Some(123i64),
        ]
    )?;

    let expected_df = df!(
        "cnpj_col_i64" => &[
            Some("12.345.678"),
            Some("99.887.766"),
            None,
            None, // 123 é curto demais para uma base de CNPJ
        ]
    )?;

    let result_df = df
        .lazy()
        .select(&[get_cnpj_base_expr("cnpj_col_i64")])
        .collect()?;

    assert_eq!(result_df, expected_df);
    Ok(())
}
