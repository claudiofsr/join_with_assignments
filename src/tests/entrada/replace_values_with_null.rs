use super::*;
use crate::configure_the_environment;
use polars::functions::concat_df_horizontal;

#[test]
fn test_remove_leading_and_trailing_chars() -> JoinResult<()> {
    configure_the_environment();

    let df_input = df! {
        "foo" => &["", " ", "hello ", " <N/D> ", " *DIVERSOS* \n ", " world", " \n\r *DIVERSOS* \n ", "<N/D>"],
    }?;

    println!("df_input: {df_input}");

    // Series com os textos tratados como marcadores de nulo.
    let series = Series::new("null_vals".into(), NULL_VALUES);
    let literal_series: Expr = series.to_list_expr()?;

    let condition = all() // seleciona o valor da coluna atual
        .as_expr()
        .cast(DataType::String) // converte para String
        .str()
        .strip_chars(lit(NULL)) // remove os espaços das bordas
        .is_in(literal_series, true); // verifica se o texto está na lista
    println!("condition: {condition}");

    let replacement_expr: Expr = build_null_expression(true)?;
    println!("replacement_expr: {replacement_expr}");

    let mut df_temp = df_input
        .clone()
        .lazy()
        .with_columns([condition.alias("other name"), replacement_expr]) // aplica a expressão
        .collect()?;
    df_temp.set_column_names(&["foo_stripped", "is_in condition"])?;

    // Concatena os DataFrames na horizontal.
    // let df_output = df_input.hstack(df_temp.get_columns())?;
    let df_output = concat_df_horizontal(&[df_input, df_temp], true, true, true)?;

    println!("df_output: {df_output}");

    let vec_from_series: Vec<&str> = df_output["foo_stripped"]
        .str()?
        .iter() // iterador de Option<&str>
        .map(|opt_str| opt_str.unwrap_or("null"))
        .collect();

    println!("vec_from_series: {vec_from_series:?}");

    let vec_from_series: Vec<Option<&str>> = df_output
        .column("foo_stripped")?
        .str()?
        .iter() // iterador de Option<&str>
        .collect();

    println!("vec_from_series: {vec_from_series:?}");

    let df_expected = df! {
        "foo" => &["", " ", "hello ", " <N/D> ", " *DIVERSOS* \n ", " world", " \n\r *DIVERSOS* \n ", "<N/D>"],
        "foo_stripped" => &[None, None, Some("hello "), None, None, Some(" world"), None, None],
        "is_in condition" => &[true, true, false, true, true, false, true, true],
    }?;

    assert_eq!(
        df_output, df_expected,
        "DataFrame mismatch after schema modify and null handling"
    );

    assert_eq!(
        df_output.schema(),
        df_expected.schema(),
        "DataFrame mismatch schema"
    );

    Ok(())
}
