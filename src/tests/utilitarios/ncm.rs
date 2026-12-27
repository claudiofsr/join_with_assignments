use super::*;

#[test]
fn test_formatar_ncm_expr() -> PolarsResult<()> {
    let df = df!(
        "ncm_col" => &[
            Some("12345678"),
            Some("1234.56.78"),
            Some("1234567"),
            Some("abc"),
            Some("def.12345678.ghi"), // NCM no meio do texto
            Some("1234"),             // curto demais
            Some("123456789"),        // longo demais após a limpeza
            Some(""), // texto vazio
            None,     // valor nulo
            Some("12.34.56.78"), // malformado, mas com dígitos
            Some("123.45.67"),   // 7 dígitos: completa com zero
            Some("12345678 and some text"), // NCM no início
            Some("text and 12345678"), // NCM no fim
            Some("1 2 3 4 5 6 7 8"),   // Spaces
            Some("1-2-3-4-5-6-7-8"),   // Dashes
            Some("NCM 0912.3456"),
            Some("Invalid: 23.45.67"), // devolve a entrada original
            Some("Multiple: 1234.5678 and 90.12.3456"),
            Some("<N/D>"), // devolve a entrada original
        ]
    )?;

    println!("df: {df}");

    let expected_df = df!(
        "ncm_col" => &[
            Some("1234.56.78"),
            Some("1234.56.78"),
            Some("0123.45.67"),
            Some("abc"),
            Some("1234.56.78"), // NCM no meio do texto
            Some("1234"),       // continua curto
            Some("123456789"),  // continua longo após a limpeza
            Some(""),
            None,
            Some("12.34.56.78"), // devolve a entrada original
            Some("0123.45.67"),  // completa com zero e formata (123.45.67 -> 1234567 -> 01234567)
            Some("1234.56.78"),  // extrai e formata corretamente
            Some("1234.56.78"),  // extrai e formata corretamente
            Some("1 2 3 4 5 6 7 8"),   // espaços: devolve a entrada original
            Some("1-2-3-4-5-6-7-8"),   // traços: devolve a entrada original
            Some("0912.34.56"),
            Some("Invalid: 23.45.67"), // devolve a entrada original
            Some("1234.56.78"),        // somente o primeiro NCM é extraído
            Some("<N/D>"),             // devolve a entrada original
        ]
    )?;

    println!("expected_df: {expected_df}");

    let result_df = df
        .lazy()
        .select(&[formatar_ncm_expr("ncm_col")])
        .collect()?;

    println!("result_df: {result_df}");

    assert_eq!(result_df, expected_df);
    Ok(())
}

#[test]
fn test_formatar_ncm_expr_integer_input() -> PolarsResult<()> {
    let df = df!(
        "ncm_col_i64" => &[
            Some(12345678i64),
            Some(1234567i64),
            Some(98765432i64),
            None,
            Some(123i64), // curto demais
        ]
    )?;

    println!("df: {df}");

    let expected_df = df!(
        "ncm_col_str" => &[
            Some("1234.56.78"),
            Some("0123.45.67"),
            Some("9876.54.32"),
            None,
            Some("123"), // Remains as is after cast to string and cleaning
        ]
    )?;

    println!("expected_df: {expected_df}");

    let result_df = df
        .lazy()
        .select(&[formatar_ncm_expr("ncm_col_i64")])
        .collect()?;

    println!("result_df: {result_df}");

    assert_eq!(result_df, expected_df);
    Ok(())
}

#[test]
fn test_formatar_ncm_expr_empty_dataframe() -> PolarsResult<()> {
    let df = df!("ncm_col" => &Vec::<String>::new())?;
    let expected_df = df!("ncm_col" => &Vec::<String>::new())?;

    let result_df = df
        .lazy()
        .select(&[formatar_ncm_expr("ncm_col")])
        .collect()?;

    assert_eq!(result_df, expected_df);
    Ok(())
}

#[test]
fn test_formatar_ncm_expr_mixed_valid_invalid_formats() -> PolarsResult<()> {
    let df = df!(
        "ncm_col" => &[
            Some("abc12345678def"),  // NCM no meio do texto
            Some("987.65.43"),       // 7 dígitos, já com pontos
            Some("invalid_ncm"),     // totalmente inválido
            Some("00000000"),        // só zeros
            Some("0"),               // um único zero
            Some("1.2.3.4.5.6.7.8"), // pontos demais
        ]
    )?;

    let expected_df = df!(
        "ncm_col" => &[
            Some("1234.56.78"),  // extrai e formata os 8 dígitos
            Some("0987.65.43"),  // limpa (9876543), completa (09876543) e formata (0987.65.43)
            Some("invalid_ncm"), // não muda
            Some("0000.00.00"),  // formata corretamente
            Some("0"),                // não muda
            Some("1.2.3.4.5.6.7.8"),  // não muda
        ]
    )?;

    let result_df = df
        .lazy()
        .select(&[formatar_ncm_expr("ncm_col")])
        .collect()?;

    assert_eq!(result_df, expected_df);
    Ok(())
}
