use super::*;
use chrono::NaiveDate;

#[test]
/// `cargo test -- --show-output format_list_dates`
fn test_format_list_dates() -> PolarsResult<()> {
    let datas1 = vec![
        NaiveDate::from_ymd_opt(2023, 1, 1).unwrap(),
        NaiveDate::from_ymd_opt(2023, 5, 10).unwrap(),
    ];
    let datas2 = vec![NaiveDate::from_ymd_opt(2024, 9, 15).unwrap()];

    // Primeiro, as Series internas.
    let series_datas1 = Series::new("row1".into(), datas1);
    let series_datas2 = Series::new("row2".into(), datas2);

    let df = df! { "Períodos de Apuração" => &[
        Some(series_datas1),
        Some(series_datas2),
        None
    ]}?;

    println!("DataFrame Original:\n{}", df);

    // Usa a expressão diretamente no primeiro caso;
    // o Polars propaga os nulos nas operações de texto.
    let df_formatado = df
        .clone() // clone para preservar o DataFrame original
        .lazy()
        .with_column(format_list_dates("Períodos de Apuração").alias("Períodos Formatados"))
        .collect()?;

    println!("\nDataFrame Formatado com concat_str:\n{}", df_formatado);

    let datas = vec![Some("[01/01/2023, 10/05/2023]"), Some("[15/09/2024]"), None];
    let coluna_formatada = Column::new("fmt".into(), datas);

    assert_eq!(df_formatado["Períodos Formatados"], coluna_formatada);

    Ok(())
}
