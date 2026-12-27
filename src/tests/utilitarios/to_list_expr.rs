use super::*;

#[test]
fn test_is_in_default_nulls_equal_false() -> PolarsResult<()> {
    // 1. Cria o DataFrame usado no teste,
    //    com a coluna "numbers": [1, 2, None]
    let df_original = df!("numbers" => &[Some(1i32), Some(2), None])?;
    println!("DataFrame Original:\n{df_original}");

    // 2. Cria a expressão da lista [1, 3]
    let series: Series = Series::new("null_vals".into(), &[1i32, 3]); // Series de i32
    println!("series: {series}");

    let new_col = series.implode()?.into_series();
    let df = df_original
        .lazy()
        .with_columns([new_col.lit().first().alias("filter")])
        .collect()?;
    println!("df: {df}");

    let list_expr: Expr = series.to_list_expr()?;

    // 3. Aplica a expressão is_in:
    //    verifica se os valores de "numbers" estão na lista literal
    let expr: Expr = col("numbers").is_in(list_expr, false); // nulls_equal=False (default)

    // 4. Executa a expressão no DataFrame
    let modified_df = df
        .lazy()
        .with_columns([expr.alias("is_in_result")])
        .collect()?;

    // 5. Define o resultado esperado
    let expected_result = Series::new("is_in_result".into(), &[Some(true), Some(false), None]);
    // 1 está em [1, 3]; 2 não; None não é igual a 1 nem a 3 com nulls_equal=False

    // 6. Confere
    println!("Test default nulls_equal=false:\n{modified_df}");
    assert_eq!(modified_df["is_in_result"], expected_result.into());

    Ok(())
}

#[test]
fn test_is_in_nulls_equal_true() -> PolarsResult<()> {
    // 1. Cria o DataFrame usado no teste,
    //    com a coluna "numbers": [1, 2, None]
    let df_original = df!("numbers" => &[Some(1i32), Some(2), None])?;
    println!("DataFrame Original:\n{df_original}");

    // 2. Cria a expressão da lista [1, 3]
    let series: Series = Series::new("null_vals".into(), &[1i32, 3]); // Series de i32
    println!("series: {series}");

    let new_col = series.implode()?.into_series();
    let df = df_original
        .lazy()
        .with_columns([new_col.lit().first().alias("filter")])
        .collect()?;
    println!("df: {df}");

    let list_expr: Expr = series.to_list_expr()?;

    // 3. Aplica a expressão is_in:
    //    verifica se os valores de "numbers" estão na lista literal
    let expr: Expr = col("numbers").is_in(list_expr, true); // nulls_equal=True

    // 4. Executa a expressão no DataFrame
    let modified_df = df
        .lazy()
        .with_columns([expr.alias("is_in_result")])
        .collect()?;

    // 5. Define o resultado esperado
    let expected_result = Series::new(
        "is_in_result".into(),
        &[Some(true), Some(false), Some(false)],
    );
    // 1 está em [1, 3]; 2 não; None não é igual a 1 nem a 3 com nulls_equal=False

    // 6. Confere
    println!("Test default nulls_equal=false:\n{modified_df}");
    assert_eq!(modified_df["is_in_result"], expected_result.into());

    Ok(())
}

#[test]
fn test_is_in_nulls_equal_true_with_null_in_list() -> PolarsResult<()> {
    // 1. Cria o DataFrame usado no teste,
    //    com a coluna "numbers": [1, 2, None]
    let df_original = df!("numbers" => &[Some(1i32), Some(2), None])?;
    println!("DataFrame Original:\n{df_original}");

    // 2. Cria a expressão da lista [1, None]
    //    (é preciso uma Series de Option<i32>)
    let series: Series = Series::new("null_vals".into(), &[Some(1i32), None]); // Series de Option<i32> (tipo i32 com nulos)
    println!("series: {series}");

    let new_col = series.implode()?.into_series();
    let df = df_original
        .lazy()
        .with_columns([new_col.lit().first().alias("filter")])
        .collect()?;
    println!("df: {df}");

    let list_expr: Expr = series.to_list_expr()?;

    // 3. Aplica a expressão is_in
    let expr: Expr = col("numbers").is_in(list_expr, true); // nulls_equal=True

    // 4. Executa a expressão no DataFrame
    let modified_df = df
        .lazy()
        .with_columns([expr.alias("is_in_result")])
        .collect()?;

    // 5. Define o resultado esperado
    // 1 está em [1, None]; 2 não; None casa com None porque nulls_equal=True.
    let expected_result = Series::new(
        "is_in_result".into(),
        &[Some(true), Some(false), Some(true)],
    );

    // 6. Confere
    println!("Test nulls_equal=true with list [1, None]:\n{modified_df}");
    assert_eq!(modified_df["is_in_result"], expected_result.into());

    Ok(())
}
